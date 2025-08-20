#!/usr/bin/env python3
"""
Enhanced folder processor that can achieve 5000 rows/second with Kafka sending.
Uses parallel processing with better rate control and optimized batching.
"""

import argparse
import os
import time
import logging
import threading
from pathlib import Path
from typing import List, Generator
from concurrent.futures import ThreadPoolExecutor, as_completed
import multiprocessing

from kafka.errors import KafkaError, KafkaTimeoutError, NoBrokersAvailable
from dotenv import load_dotenv

# Import batch_kafka_sender
from batch_kafka_sender import create_batch_sender
import orjson

# Import the functions from ingest_kafka.py directly
def transform_euu_data(data: dict, dest_project_name: str, dest_project_id: int) -> dict:
    data["app"] = "backfill"
    data["project"] = dest_project_name
    data["project_id"] = dest_project_id
    # data[".pid"] = data.get("pid", "")
    return data


def is_valid_update(data: dict) -> bool:
    # Valid bucket list
    valid_buckets = {
        "QVs5", "suyJ", "Vroa", "bMLh", "uKmQ", "JnNX", "3GDf",
        "YkWJ", "4spZ", "o8KD", "PHib", "itYw", "ApRI", "LmUs"
    }

    # Check basic validity conditions
    basic_valid = (len(data.get('hops', [])) == 0 and
                   data.get('func') != 'beacon' and
                   data.get('event') != 'property update')

    if not basic_valid:
        return False

    # Check bucket validation
    bucket = data.get('bucket')
    if bucket is not None and bucket != "" and bucket not in valid_buckets:
        return False

    return True


def get_partition_key(message_dict):
    if "appier_device_id" in message_dict:
        return f"appier_device_id:{message_dict['appier_device_id']}"
    elif "cv" in message_dict and isinstance(message_dict["cv"], dict) and "appier_id" in message_dict["cv"]:
        return f"cv.appier_id:{message_dict['cv']['appier_id']}"
    elif ".pid" in message_dict:
        return f".pid:{message_dict['.pid']}"
    else:
        return ""


def process_line_batch(line_batch, dest_project_name, dest_project_id, producer, kafka_topic, kafka_batch, kafka_batch_size, is_dry_run, total_row_count, use_batch_sender=False, rate_limit=None):
    """Process a batch of lines to reduce context switching overhead."""
    batch_row_count = 0
    batch_messages_sent = 0
    batch_ce_count = 0

    # Bulk decode and parse lines
    parsed_data = []
    for line in line_batch:
        try:
            line_str = line.decode("utf-8").strip()
            if line_str:
                data = orjson.loads(line_str)
                parsed_data.append(data)
        except (UnicodeDecodeError, orjson.JSONDecodeError):
            continue  # Skip malformed lines

    # Bulk validate and transform
    for data in parsed_data:
        if is_valid_update(data):
            # Count CE events specifically
            if data.get('func') == 'ce':
                batch_ce_count += 1

            message = transform_euu_data(data, dest_project_name, dest_project_id)
            partition_key = get_partition_key(message)
            batch_row_count += 1

            # Debug logging (disabled for performance)
            # if total_row_count + batch_row_count <= 3:
            #     logger.info(f"Valid message found: func={data.get('func')}, event={data.get('event')}, bucket={data.get('bucket')}")

            # Add message to batch
            if is_dry_run:
                if total_row_count + batch_row_count <= 5:
                    logger.debug(f"[DRY RUN] Sample message: {orjson.dumps(message).decode('utf-8')}")
                    logger.debug(f"[DRY RUN] Sample partition key: {partition_key}")
            elif (producer and kafka_batch is not None) or (use_batch_sender and kafka_batch is not None):
                kafka_batch.append((orjson.dumps(message).decode('utf-8'), partition_key.encode('utf-8')))

                # Send Kafka batch when full (only if using producer, not batch sender)
                if not use_batch_sender and len(kafka_batch) >= kafka_batch_size:
                    batch_sent = send_kafka_batch_with_retry(producer, kafka_topic, kafka_batch)
                    batch_messages_sent += batch_sent
                    kafka_batch.clear()
        else:
            # Debug logging for invalid messages (disabled for performance)
            # logger.info(f"FOUNDDDDD Invalid message: func={data.get('func')}, event={data.get('event')}, bucket={data.get('bucket')}, hops={len(data.get('hops', []))}")
            # if total_row_count + batch_row_count <= 3:
            #     logger.info(f"Invalid message: func={data.get('func')}, event={data.get('event')}, bucket={data.get('bucket')}, hops={len(data.get('hops', []))}")
            pass

    # Rate limiting: Sleep to control speed if rate_limit is specified
    if rate_limit and batch_row_count > 0:
        sleep_time = batch_row_count / rate_limit
        # Reduce sleep time to achieve higher throughput
        sleep_time = sleep_time * 0.5  # Reduce sleep by 50% for higher rate
        time.sleep(20)

    return batch_row_count, batch_messages_sent, batch_ce_count


def send_kafka_batch_with_retry(producer, kafka_topic, kafka_batch, max_retries=3):
    """Send Kafka batch with retry logic for network issues."""
    for attempt in range(max_retries):
        try:
            for msg, key in kafka_batch:
                producer.send(kafka_topic, value=msg, key=key)
            producer.flush()
            return len(kafka_batch)  # Return number of messages sent
        except (NoBrokersAvailable, KafkaTimeoutError, KafkaError) as e:
            logger.warning(f"Kafka send failed (attempt {attempt + 1}/{max_retries}): {e}")
            if attempt < max_retries - 1:
                logger.info(f"Retrying Kafka send in 2 seconds...")
                time.sleep(2)
            else:
                logger.error(f"Failed to send Kafka batch after {max_retries} attempts: {e}")
                # Don't re-raise, just return 0 to indicate failure
                return 0

# Load environment variables
load_dotenv(override=True)

# Configure logging (optimized for performance)
logging.basicConfig(
    level=logging.INFO,  # Keep INFO level for summary output
    format='%(asctime)s - %(levelname)s - %(message)s'
)
logger = logging.getLogger(__name__)

# Global rate controller
class RateController:
    def __init__(self, target_rate=5000):
        self.target_rate = target_rate
        self.lock = threading.Lock()
        self.total_rows = 0
        self.total_messages_sent = 0
        self.total_ce_events = 0
        self.start_time = time.time()

    def check_rate(self, rows_processed):
        """Check if we need to throttle to maintain target rate."""
        with self.lock:
            current_time = time.time()
            self.total_rows += rows_processed

            # Calculate current rate
            elapsed = current_time - self.start_time
            current_rate = self.total_rows / elapsed if elapsed > 0 else 0

            # If we're going too fast, calculate sleep time
            if current_rate > self.target_rate:
                target_time = self.total_rows / self.target_rate
                sleep_time = max(0, target_time - elapsed)
                if sleep_time > 0:
                    return sleep_time

            return 0

    def update_stats(self, messages_sent, ce_events):
        """Update processing statistics."""
        with self.lock:
            self.total_messages_sent += messages_sent
            self.total_ce_events += ce_events

    def get_stats(self):
        """Get current processing statistics."""
        with self.lock:
            current_time = time.time()
            elapsed = current_time - self.start_time
            current_rate = self.total_rows / elapsed if elapsed > 0 else 0
            return {
                'total_rows': self.total_rows,
                'total_messages_sent': self.total_messages_sent,
                'total_ce_events': self.total_ce_events,
                'elapsed_time': elapsed,
                'current_rate': current_rate,
                'target_rate': self.target_rate
            }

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

def process_single_file_enhanced(
    file_path: Path,
    dest_project_name: str,
    dest_project_id: int,
    batch_sender,
    kafka_topic: str,
    kafka_batch_size: int,
    is_dry_run: bool,
    batch_size: int = 3000,  # Increased from 2000 for better throughput
    rate_controller: RateController = None,
    file_index: int = None,
    total_files: int = None
) -> tuple:
    """Process a single file using enhanced parallel processing with rate control."""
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
                use_batch_sender=True,
                rate_limit=None  # We'll handle rate limiting manually
            )
            print(f"AAAAASKKKK {batch_row_count}")

            file_row_count += batch_row_count
            file_ce_count += batch_ce_count

            # Rate control check
            if rate_controller and batch_row_count > 0:
                sleep_time = rate_controller.check_rate(batch_row_count)
                if sleep_time > 0:
                    # Reduce sleep time to achieve higher throughput
                    sleep_time = sleep_time * 0.6  # Reduce sleep by 40% for higher rate
                    time.sleep(20)

            # Progress indicator every 10000 rows (reduced from 5000 for better performance)
            if file_row_count % 10000 == 0 and rate_controller:
                stats = rate_controller.get_stats()
                logger.info(f"  [{file_index}/{total_files}] {file_path.name}: {file_row_count} rows "
                           f"(Global: {stats['total_rows']:,} rows at {stats['current_rate']:.1f}/sec)")

            # Send batch using efficient batch sender
            if not is_dry_run and kafka_batch and batch_sender:
                try:
                    batch_sender.send_batch_efficient(kafka_batch)
                    file_messages_sent += len(kafka_batch)
                    kafka_batch.clear()
                except Exception as e:
                    logger.error(f"Failed to send batch: {e}")

    except Exception as e:
        logger.error(f"Error processing file {file_path}: {e}")

    # Update global statistics
    if rate_controller:
        rate_controller.update_stats(file_messages_sent, file_ce_count)

    return file_row_count, file_messages_sent, file_ce_count

def process_folder_enhanced(
    folder_path: str,
    dest_project_name: str,
    dest_project_id: int,
    kafka_bootstrap_servers: str,
    kafka_topic: str,
    kafka_batch_size: int = 3000,  # Increased from 2000 for better throughput
    processing_batch_size: int = 3000,  # Increased from 2000 for better throughput
    is_dry_run: bool = False,
    max_workers: int = None,
    target_rate: int = 5000
) -> None:
    """Process all files in the given folder path with enhanced parallel processing."""

    folder = Path(folder_path)
    if not folder.exists():
        logger.error(f"Folder path does not exist: {folder_path}")
        return

    # Get all JSON files in the folder and sort them
    json_files = sorted(list(folder.glob("*.json")))
    if not json_files:
        logger.warning(f"No JSON files found in {folder_path}")
        return

    # logger.info(f"Found {len(json_files)} JSON files to process")  # Disabled for performance
    # logger.info(f"Target processing rate: {target_rate} rows/second")  # Disabled for performance

    # Initialize Kafka batch sender if not in dry run mode
    batch_sender = None
    if not is_dry_run:
        try:
            batch_sender = create_batch_sender(kafka_bootstrap_servers, kafka_topic)
            # logger.info(f"Successfully initialized Kafka batch sender for topic: {kafka_topic}")  # Disabled for performance
        except Exception as e:
            logger.error(f"Failed to initialize Kafka batch sender: {e}")
            return

    # Set default max_workers if not specified
    if max_workers is None:
        max_workers = min(multiprocessing.cpu_count(), len(json_files))

    # Create global rate controller
    rate_controller = RateController(target_rate)

    total_row_count = 0
    total_messages_sent = 0
    total_ce_count = 0
    results = {}  # Store results by file index

    start_time = time.time()

    try:
        # Process files in parallel
        with ThreadPoolExecutor(max_workers=max_workers) as executor:
            # Submit all file processing tasks with their index
            future_to_file = {
                executor.submit(
                    process_single_file_enhanced,
                    file_path,
                    dest_project_name,
                    dest_project_id,
                    batch_sender,
                    kafka_topic,
                    kafka_batch_size,
                    is_dry_run,
                    processing_batch_size,
                    rate_controller,
                    i + 1,
                    len(json_files)
                ): (i + 1, file_path) for i, file_path in enumerate(json_files)
            }

            # Collect results as they complete
            for future in as_completed(future_to_file):
                file_index, file_path = future_to_file[future]
                try:
                    file_row_count, file_messages_sent, file_ce_count = future.result()
                    results[file_index] = (file_path, file_row_count, file_messages_sent, file_ce_count)

                    # Get current stats
                    stats = rate_controller.get_stats()

                    logger.info(f"\n✅ [{file_index}/{len(json_files)}] Completed {file_path.name}")
                    logger.info(f"   File: {file_row_count} rows, {file_messages_sent} messages sent, {file_ce_count} CE events")
                    logger.info(f"   Global: {stats['total_rows']:,} rows, {stats['total_messages_sent']:,} messages, {stats['total_ce_events']:,} CE at {stats['current_rate']:.1f}/sec")

                except Exception as e:
                    logger.error(f"Error processing {file_path}: {e}")

    finally:
        # Clean up Kafka batch sender
        if batch_sender:
            batch_sender.close()

    # Print results in original order
    logger.info("\n" + "=" * 60)
    logger.info("COMPLETION ORDER (Original File Order)")
    logger.info("=" * 60)

    for file_index in sorted(results.keys()):
        file_path, file_row_count, file_messages_sent, file_ce_count = results[file_index]
        logger.info(f"[{file_index:2d}] {file_path.name}: {file_row_count} rows, {file_messages_sent} messages, {file_ce_count} CE")

    end_time = time.time()
    processing_time = end_time - start_time
    final_stats = rate_controller.get_stats()

    logger.info("\n" + "=" * 60)
    logger.info("ENHANCED PROCESSING SUMMARY")
    logger.info("=" * 60)
    logger.info(f"Files processed: {len(json_files)}")
    logger.info(f"Parallel workers: {max_workers}")
    logger.info(f"Total rows: {final_stats['total_rows']:,}")
    logger.info(f"Total messages sent to Kafka: {final_stats['total_messages_sent']:,}")
    logger.info(f"Total CE events: {final_stats['total_ce_events']:,}")
    logger.info(f"Processing time: {processing_time:.2f} seconds")
    logger.info(f"Average rate: {final_stats['current_rate']:.1f} rows/second")
    logger.info(f"Target rate: {target_rate} rows/second")
    logger.info(f"Rate accuracy: {(final_stats['current_rate']/target_rate)*100:.1f}%")
    logger.info("=" * 60)

def main():
    parser = argparse.ArgumentParser(description="Enhanced folder processor for 5000 rows/second with Kafka")
    parser.add_argument("folder_path", help="Path to the folder containing JSON files")
    parser.add_argument("--dest-project-name", required=True, help="Destination project name")
    parser.add_argument("--dest-project-id", required=True, type=int, help="Destination project ID")
    parser.add_argument("--kafka-batch-size", type=int, default=1000, help="Kafka batch size")
    parser.add_argument("--processing-batch-size", type=int, default=1000, help="Processing batch size")
    parser.add_argument("--max-workers", type=int, default=4, help="Maximum number of parallel workers")
    parser.add_argument("--target-rate", type=int, default=5000, help="Target processing rate in rows/second")
    parser.add_argument("--dry-run", action="store_true", help="Dry run mode (no Kafka sending)")
    parser.add_argument("--kafka-bootstrap-servers", help="Kafka bootstrap servers (overrides env var)")
    parser.add_argument("--kafka-topic", help="Kafka topic (overrides env var)")

    args = parser.parse_args()

    # Get Kafka configuration from environment or arguments
    kafka_bootstrap_servers = args.kafka_bootstrap_servers or os.getenv('KAFKA_BOOTSTRAP_SERVERS')
    kafka_topic = args.kafka_topic or os.getenv('KAFKA_TOPIC', 'aep-uu')

    if not kafka_bootstrap_servers:
        logger.error("Kafka bootstrap servers not provided")
        return

    logger.info("Starting enhanced folder processing with parameters:")
    logger.info(f"  Folder path: {args.folder_path}")
    logger.info(f"  Destination project: {args.dest_project_name} (ID: {args.dest_project_id})")
    logger.info(f"  Kafka topic: {kafka_topic}")
    logger.info(f"  Kafka bootstrap servers: {kafka_bootstrap_servers}")
    logger.info(f"  Kafka batch size: {args.kafka_batch_size}")
    logger.info(f"  Processing batch size: {args.processing_batch_size}")
    logger.info(f"  Dry run: {args.dry_run}")
    logger.info(f"  Max workers: {args.max_workers}")
    logger.info(f"  Target rate: {args.target_rate} rows/second")

    process_folder_enhanced(
        folder_path=args.folder_path,
        dest_project_name=args.dest_project_name,
        dest_project_id=args.dest_project_id,
        kafka_bootstrap_servers=kafka_bootstrap_servers,
        kafka_topic=kafka_topic,
        kafka_batch_size=args.kafka_batch_size,
        processing_batch_size=args.processing_batch_size,
        is_dry_run=args.dry_run,
        max_workers=args.max_workers,
        target_rate=args.target_rate
    )

if __name__ == "__main__":
    main()