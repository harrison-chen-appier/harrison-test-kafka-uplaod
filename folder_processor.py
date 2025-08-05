import argparse
import os
import time
import logging
from pathlib import Path
from typing import List, Generator
from concurrent.futures import ThreadPoolExecutor, as_completed
import multiprocessing

from kafka.errors import KafkaError, KafkaTimeoutError
from dotenv import load_dotenv

# Import the existing functions from ingest_kafka.py
from ingest_kafka import (
    process_line_batch,
    transform_euu_data,
    is_valid_update,
    get_partition_key
)
from batch_kafka_sender import create_batch_sender
import orjson
import os

# Load environment variables
load_dotenv(override=True)

# Configure logging
logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(levelname)s - %(message)s'
)
logger = logging.getLogger(__name__)



def read_file_lines(file_path: Path, batch_size: int = 1000) -> Generator[List[bytes], None, None]:
    """Read file lines in batches to optimize memory usage."""
    batch = []

    try:
        with open(file_path, 'rb') as file:
            for line in file:
                batch.append(line)

                if len(batch) >= batch_size:
                    yield batch
                    batch = []

            # Yield remaining lines
            if batch:
                yield batch

    except Exception as e:
        logger.error(f"Error reading file {file_path}: {e}")
        yield []

def process_single_file_with_batch_sender(
    file_path: Path,
    dest_project_name: str,
    dest_project_id: int,
    batch_sender,
    kafka_topic: str,
    kafka_batch_size: int,
    is_dry_run: bool,
    batch_size: int = 1000,
    rate_limit: int = None
) -> tuple:
    """Process a single file using efficient batch sender and return statistics."""
    file_row_count = 0
    file_messages_sent = 0
    file_ce_count = 0
    kafka_batch = []

    logger.info(f"Processing file: {file_path}")

    try:
        for line_batch in read_file_lines(file_path, batch_size):
            batch_row_count, batch_messages_sent, batch_ce_count = process_line_batch(
                line_batch=line_batch,
                dest_project_name=dest_project_name,
                dest_project_id=dest_project_id,
                producer=None,  # Not used with batch sender
                kafka_topic=kafka_topic,
                kafka_batch=kafka_batch,
                kafka_batch_size=kafka_batch_size,
                is_dry_run=is_dry_run,
                total_row_count=file_row_count,
                use_batch_sender=True,  # New parameter to indicate we're using batch sender
                rate_limit=rate_limit
            )

            file_row_count += batch_row_count
            file_ce_count += batch_ce_count

            # Debug: Show batch size
            if kafka_batch:
                print(f"Batch size after processing: {len(kafka_batch)}")

            # Send batch using efficient batch sender
            if not is_dry_run and kafka_batch and batch_sender:
                print(f"Sending batch of {len(kafka_batch)} messages from file")
                batch_sent = batch_sender.send_batch_efficient(kafka_batch)
                file_messages_sent += batch_sent
                kafka_batch.clear()



        # Send any remaining messages in the batch
        if not is_dry_run and kafka_batch and batch_sender:
            print(f"Sending remaining batch of {len(kafka_batch)} messages from file")
            remaining_sent = batch_sender.send_batch_efficient(kafka_batch)
            file_messages_sent += remaining_sent
        elif kafka_batch:
            print(f"Remaining batch size (dry run or no sender): {len(kafka_batch)}")

        logger.info(f"Completed file {file_path}: {file_row_count} rows, {file_messages_sent} messages sent, {file_ce_count} CE events")

    except Exception as e:
        logger.error(f"Error processing file {file_path}: {e}")

    # Sleep for 3 seconds after handling each file
    logger.info(f"Sleeping for 3 seconds after completing file {file_path}")
    time.sleep(3)

    return file_row_count, file_messages_sent, file_ce_count



def process_folder(
    folder_path: str,
    dest_project_name: str,
    dest_project_id: int,
    kafka_bootstrap_servers: str,
    kafka_topic: str,
    kafka_batch_size: int = 1000,
    processing_batch_size: int = 1000,
    is_dry_run: bool = False,
    max_workers: int = None,
    rate_limit: int = None
) -> None:
    """Process all files in the given folder path."""

    folder = Path(folder_path)
    if not folder.exists():
        logger.error(f"Folder path does not exist: {folder_path}")
        return

    # Get all JSON files in the folder
    json_files = list(folder.glob("*.json"))
    if not json_files:
        logger.warning(f"No JSON files found in {folder_path}")
        return

    logger.info(f"Found {len(json_files)} JSON files to process")

    # Initialize Kafka batch sender if not in dry run mode
    batch_sender = None
    if not is_dry_run:
        try:
            batch_sender = create_batch_sender(kafka_bootstrap_servers, kafka_topic)
            logger.info(f"Successfully initialized Kafka batch sender for topic: {kafka_topic}")
        except Exception as e:
            logger.error(f"Failed to initialize Kafka batch sender: {e}")
            return

    # Set default max_workers if not specified
    if max_workers is None:
        max_workers = min(multiprocessing.cpu_count(), len(json_files))

    total_row_count = 0
    total_messages_sent = 0
    total_ce_count = 0

    start_time = time.time()

    try:
        # Process files in parallel
        with ThreadPoolExecutor(max_workers=max_workers) as executor:
            # Submit all file processing tasks
            future_to_file = {
                executor.submit(
                    process_single_file_with_batch_sender,
                    file_path,
                    dest_project_name,
                    dest_project_id,
                    batch_sender,
                    kafka_topic,
                    kafka_batch_size,
                    is_dry_run,
                    processing_batch_size,
                    rate_limit
                ): file_path for file_path in json_files
            }

            # Collect results as they complete
            for future in as_completed(future_to_file):
                file_path = future_to_file[future]
                try:
                    file_row_count, file_messages_sent, file_ce_count = future.result()
                    total_row_count += file_row_count
                    total_messages_sent += file_messages_sent
                    total_ce_count += file_ce_count
                except Exception as e:
                    logger.error(f"Error processing {file_path}: {e}")

    finally:
        # Clean up Kafka batch sender
        if batch_sender:
            batch_sender.close()

    end_time = time.time()
    processing_time = end_time - start_time

    logger.info("=" * 60)
    logger.info("PROCESSING SUMMARY")
    logger.info("=" * 60)
    logger.info(f"Total files processed: {len(json_files)}")
    logger.info(f"Total rows processed: {total_row_count:,}")
    logger.info(f"Total messages sent to Kafka: {total_messages_sent:,}")
    logger.info(f"Total CE events: {total_ce_count:,}")
    logger.info(f"Processing time: {processing_time:.2f} seconds")
    logger.info(f"Average processing rate: {total_row_count/processing_time:.2f} rows/second")
    logger.info("=" * 60)

def main():
    parser = argparse.ArgumentParser(description="Process all JSON files in a folder and send to Kafka")
    parser.add_argument("folder_path", help="Path to the folder containing JSON files")
    parser.add_argument("--dest-project-name", required=True, help="Destination project name")
    parser.add_argument("--dest-project-id", type=int, required=True, help="Destination project ID")
    parser.add_argument("--kafka-bootstrap-servers", default=os.getenv('KAFKA_BOOTSTRAP_SERVERS'), help="Kafka bootstrap servers")
    parser.add_argument("--kafka-topic", default=os.getenv('KAFKA_TOPIC'), help="Kafka topic name")
    parser.add_argument("--kafka-batch-size", type=int, default=int(os.getenv('KAFKA_BATCH_SIZE', '1000')), help="Kafka batch size")
    parser.add_argument("--processing-batch-size", type=int, default=int(os.getenv('LINE_BATCH_SIZE', '1000')), help="Number of lines to process in each batch")
    parser.add_argument("--dry-run", action="store_true", default=os.getenv('DRY_RUN', 'false').lower() == 'true', help="Run in dry-run mode (no Kafka messages sent)")
    parser.add_argument("--max-workers", type=int, default=int(os.getenv('MAX_WORKERS', '0')), help="Maximum number of parallel workers (0 = auto)")
    parser.add_argument("--rate-limit", type=int, default=None, help="Rate limit in rows per second (e.g., 1000 for 1000 rows/sec)")

    args = parser.parse_args()

    # Validate required arguments
    if not args.kafka_topic:
        logger.error("KAFKA_TOPIC is required. Set it in .env file or use --kafka-topic")
        return

    # Set max_workers to None if it's 0 (auto-detect)
    if args.max_workers == 0:
        args.max_workers = None

    logger.info(f"Starting folder processing with parameters:")
    logger.info(f"  Folder path: {args.folder_path}")
    logger.info(f"  Destination project: {args.dest_project_name} (ID: {args.dest_project_id})")
    logger.info(f"  Kafka topic: {args.kafka_topic}")
    logger.info(f"  Kafka bootstrap servers: {args.kafka_bootstrap_servers}")
    logger.info(f"  Kafka batch size: {args.kafka_batch_size}")
    logger.info(f"  Processing batch size: {args.processing_batch_size}")
    logger.info(f"  Dry run: {args.dry_run}")
    logger.info(f"  Max workers: {args.max_workers}")
    if args.rate_limit:
        logger.info(f"  Rate limit: {args.rate_limit} rows/second")

    process_folder(
        folder_path=args.folder_path,
        dest_project_name=args.dest_project_name,
        dest_project_id=args.dest_project_id,
        kafka_bootstrap_servers=args.kafka_bootstrap_servers,
        kafka_topic=args.kafka_topic,
        kafka_batch_size=args.kafka_batch_size,
        processing_batch_size=args.processing_batch_size,
        is_dry_run=args.dry_run,
        max_workers=args.max_workers,
        rate_limit=args.rate_limit
    )

if __name__ == "__main__":
    main()