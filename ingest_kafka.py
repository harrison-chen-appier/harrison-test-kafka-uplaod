import argparse
import gzip
import orjson
import os
import time
from datetime import datetime, timedelta
from typing import List
from multiprocessing import Pool
import multiprocessing
from concurrent.futures import ThreadPoolExecutor

from google.cloud import storage
from kafka import KafkaProducer
from kafka.errors import KafkaError, NoBrokersAvailable, KafkaTimeoutError
from dotenv import load_dotenv  # Add this import
import logging

# Configure logging
logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(levelname)s - %(message)s'
)
logger = logging.getLogger(__name__)

def send_kafka_batch_with_retry(producer, kafka_topic, kafka_batch):
    """Send a batch of messages to Kafka with retry logic using proper batching."""
    max_retries = 3
    retry_count = 0

    while retry_count < max_retries:
        try:
            # Send all messages in the batch - Kafka producer will batch them automatically
            futures = []
            for message, key in kafka_batch:
                future = producer.send(kafka_topic, value=message, key=key)
                futures.append(future)

            # Wait for all messages to be sent and get results
            sent_count = 0
            for future in futures:
                try:
                    # This will block until the message is sent or fails
                    record_metadata = future.get(timeout=30)  # 30 second timeout
                    sent_count += 1
                except Exception as e:
                    logger.error(f"Failed to send individual message: {e}")
                    # Continue with other messages

            # Flush to ensure all messages are sent
            producer.flush()
            logger.info(f"Successfully sent {sent_count}/{len(kafka_batch)} messages in batch")
            return sent_count

        except (KafkaError, KafkaTimeoutError) as e:
            retry_count += 1
            logger.error(f"Failed to send Kafka batch (attempt {retry_count}/{max_retries}): {e}")
            if retry_count < max_retries:
                time.sleep(2 ** retry_count)  # Exponential backoff
            else:
                logger.error(f"Failed to send Kafka batch after {max_retries} attempts")
                return 0
        except Exception as e:
            logger.error(f"Unexpected error sending Kafka batch: {e}")
            return 0

def transform_euu_data(data: dict, dest_project_name: str, dest_project_id: int) -> dict:
    data["app"] = "backfill"
    data["project"] = dest_project_name
    data["project_id"] = dest_project_id
    data[".pid"] = data.get("pid", "")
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

            # Debug logging
            if total_row_count + batch_row_count <= 3:
                logger.info(f"Valid message found: func={data.get('func')}, event={data.get('event')}, bucket={data.get('bucket')}")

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
            # Debug logging for invalid messages
            logger.info(f"FOUNDDDDD Invalid message: func={data.get('func')}, event={data.get('event')}, bucket={data.get('bucket')}, hops={len(data.get('hops', []))}")
            if total_row_count + batch_row_count <= 3:
                logger.info(f"Invalid message: func={data.get('func')}, event={data.get('event')}, bucket={data.get('bucket')}, hops={len(data.get('hops', []))}")

    # Rate limiting: Sleep to control speed if rate_limit is specified
    if rate_limit and batch_row_count > 0:
        sleep_time = batch_row_count / rate_limit
        time.sleep(sleep_time)

    return batch_row_count, batch_messages_sent, batch_ce_count