#!/usr/bin/env python3
"""
Enhanced parallel speed controller that processes multiple files simultaneously
while maintaining the original file order and using actual data transformation functions.
"""

import os
import time
import json
import glob
import threading
import orjson
from pathlib import Path
from datetime import datetime
from concurrent.futures import ThreadPoolExecutor, as_completed
from dotenv import load_dotenv

# Load environment variables
load_dotenv()

# Global rate control
class RateController:
    def __init__(self, target_rate=5000):
        self.target_rate = target_rate
        self.lock = threading.Lock()
        self.total_rows = 0
        self.total_valid_messages = 0
        self.total_ce_events = 0
        self.start_time = time.time()
        self.last_check = self.start_time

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

    def update_stats(self, valid_messages, ce_events):
        """Update processing statistics."""
        with self.lock:
            self.total_valid_messages += valid_messages
            self.total_ce_events += ce_events

    def get_stats(self):
        """Get current processing statistics."""
        with self.lock:
            current_time = time.time()
            elapsed = current_time - self.start_time
            current_rate = self.total_rows / elapsed if elapsed > 0 else 0
            return {
                'total_rows': self.total_rows,
                'total_valid_messages': self.total_valid_messages,
                'total_ce_events': self.total_ce_events,
                'elapsed_time': elapsed,
                'current_rate': current_rate,
                'target_rate': self.target_rate
            }

# Data processing functions from ingest_kafka.py
def transform_euu_data(data: dict, dest_project_name: str, dest_project_id: int) -> dict:
    """Transform EUU data with project information."""
    data["app"] = "backfill"
    data["project"] = dest_project_name
    data["project_id"] = dest_project_id
    data[".pid"] = data.get("pid", "")
    return data

def is_valid_update(data: dict) -> bool:
    """Check if the data is a valid update."""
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
    """Get partition key for Kafka message."""
    if "appier_device_id" in message_dict:
        return f"appier_device_id:{message_dict['appier_device_id']}"
    elif "cv" in message_dict and isinstance(message_dict["cv"], dict) and "appier_id" in message_dict["cv"]:
        return f"cv.appier_id:{message_dict['cv']['appier_id']}"
    elif ".pid" in message_dict:
        return f".pid:{message_dict['.pid']}"
    else:
        return ""

def process_line_batch(line_batch, dest_project_name, dest_project_id, rate_controller, batch_size=100):
    """Process a batch of lines with actual data transformation."""
    batch_row_count = 0
    batch_valid_messages = 0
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
            batch_valid_messages += 1

            # Debug logging for first few messages
            if batch_row_count <= 3:
                print(f"  Valid message: func={data.get('func')}, event={data.get('event')}, bucket={data.get('bucket')}")

    # Update global statistics
    if batch_valid_messages > 0 or batch_ce_count > 0:
        rate_controller.update_stats(batch_valid_messages, batch_ce_count)

    return batch_row_count, batch_valid_messages, batch_ce_count

def process_file_enhanced_parallel(file_path, rate_controller, file_index, total_files, dest_project_name, dest_project_id):
    """
    Process a single file with enhanced parallel speed control and actual data processing.

    Args:
        file_path: Path to the JSON file
        rate_controller: Global rate controller
        file_index: Original file index (1-based)
        total_files: Total number of files
        dest_project_name: Destination project name
        dest_project_id: Destination project ID

    Returns:
        tuple: (file_index, file_path, rows_processed, valid_messages, ce_events, processing_time)
    """
    print(f"[{file_index}/{total_files}] Processing {file_path.name}...")

    start_time = time.time()
    rows_processed = 0
    valid_messages = 0
    ce_events = 0
    batch_size = 100

    try:
        with open(file_path, 'rb') as f:  # Read as bytes for orjson
            line_batch = []

            for line in f:
                line_batch.append(line)

                # Process batch when it reaches batch_size
                if len(line_batch) >= batch_size:
                    batch_rows, batch_valid, batch_ce = process_line_batch(
                        line_batch, dest_project_name, dest_project_id, rate_controller, batch_size
                    )
                    rows_processed += batch_rows
                    valid_messages += batch_valid
                    ce_events += batch_ce

                    # Check rate control
                    if rows_processed > 0:
                        sleep_time = rate_controller.check_rate(batch_rows)
                        if sleep_time > 0:
                            time.sleep(sleep_time)

                    # Progress indicator every 1000 rows
                    if rows_processed % 1000 == 0:
                        stats = rate_controller.get_stats()
                        print(f"  [{file_index}/{total_files}] {file_path.name}: {rows_processed} rows "
                              f"(Global: {stats['total_rows']:,} rows at {stats['current_rate']:.1f}/sec)")

                    line_batch = []

            # Process remaining lines
            if line_batch:
                batch_rows, batch_valid, batch_ce = process_line_batch(
                    line_batch, dest_project_name, dest_project_id, rate_controller, batch_size
                )
                rows_processed += batch_rows
                valid_messages += batch_valid
                ce_events += batch_ce

    except Exception as e:
        print(f"Error processing {file_path}: {e}")

    processing_time = time.time() - start_time
    return file_index, str(file_path), rows_processed, valid_messages, ce_events, processing_time

def process_folder_enhanced_parallel(folder_path, target_rate=5000, max_workers=4, dest_project_name=None, dest_project_id=None):
    """
    Process all JSON files in a folder with enhanced parallel speed control.

    Args:
        folder_path: Path to folder containing JSON files
        target_rate: Target processing rate in rows/second
        max_workers: Maximum number of parallel workers
        dest_project_name: Destination project name
        dest_project_id: Destination project ID
    """
    folder = Path(folder_path)
    if not folder.exists():
        print(f"❌ Folder {folder_path} does not exist")
        return

    # Get all JSON files and sort them
    json_files = sorted(list(folder.glob("*.json")))
    if not json_files:
        print(f"❌ No JSON files found in {folder_path}")
        return

    # Get project info from environment if not provided
    if not dest_project_name:
        dest_project_name = os.getenv('DEST_PROJECT_NAME')
    if not dest_project_id:
        dest_project_id = os.getenv('DEST_PROJECT_ID')

    if not dest_project_name or not dest_project_id:
        print("❌ Please set DEST_PROJECT_NAME and DEST_PROJECT_ID in your .env file")
        return

    print(f"Found {len(json_files)} JSON files to process")
    print(f"Target processing rate: {target_rate} rows/second")
    print(f"Parallel workers: {max_workers}")
    print(f"Destination project: {dest_project_name} (ID: {dest_project_id})")
    print("=" * 60)

    # Create global rate controller
    rate_controller = RateController(target_rate)

    # Process files in parallel
    start_time = time.time()
    completed_files = 0
    results = {}  # Store results by file_index

    with ThreadPoolExecutor(max_workers=max_workers) as executor:
        # Submit all files for processing with their original index
        future_to_file = {
            executor.submit(process_file_enhanced_parallel, file_path, rate_controller, i+1, len(json_files), dest_project_name, dest_project_id): file_path
            for i, file_path in enumerate(json_files)
        }

        # Process completed files and store results
        for future in as_completed(future_to_file):
            file_index, file_path, rows_processed, valid_messages, ce_events, processing_time = future.result()
            results[file_index] = (file_path, rows_processed, valid_messages, ce_events, processing_time)

            # Get current stats
            stats = rate_controller.get_stats()

            print(f"\n✅ [{file_index}/{len(json_files)}] Completed {Path(file_path).name}")
            print(f"   File: {rows_processed} rows, {valid_messages} valid messages, {ce_events} CE events in {processing_time:.2f}s")
            print(f"   Global: {stats['total_rows']:,} rows, {stats['total_valid_messages']:,} valid, {stats['total_ce_events']:,} CE at {stats['current_rate']:.1f}/sec")

    # Print results in original order
    print("\n" + "=" * 60)
    print("COMPLETION ORDER (Original File Order)")
    print("=" * 60)

    for file_index in sorted(results.keys()):
        file_path, rows_processed, valid_messages, ce_events, processing_time = results[file_index]
        print(f"[{file_index:2d}] {Path(file_path).name}: {rows_processed} rows, {valid_messages} valid, {ce_events} CE in {processing_time:.2f}s")

    # Final summary
    total_elapsed = time.time() - start_time
    final_stats = rate_controller.get_stats()

    print("\n" + "=" * 60)
    print("ENHANCED PARALLEL SPEED-CONTROLLED PROCESSING SUMMARY")
    print("=" * 60)
    print(f"Files processed: {len(json_files)}")
    print(f"Parallel workers: {max_workers}")
    print(f"Total rows: {final_stats['total_rows']:,}")
    print(f"Total valid messages: {final_stats['total_valid_messages']:,}")
    print(f"Total CE events: {final_stats['total_ce_events']:,}")
    print(f"Total time: {total_elapsed:.2f} seconds")
    print(f"Average rate: {final_stats['current_rate']:.1f} rows/second")
    print(f"Target rate: {target_rate} rows/second")
    print(f"Rate accuracy: {(final_stats['current_rate']/target_rate)*100:.1f}%")
    print("=" * 60)

def main():
    """Main function."""
    import argparse

    parser = argparse.ArgumentParser(description="Enhanced parallel speed-controlled data processor")
    parser.add_argument("folder_path", help="Path to folder containing JSON files")
    parser.add_argument("--rate", type=int, default=5000, help="Target processing rate in rows/second")
    parser.add_argument("--workers", type=int, default=4, help="Number of parallel workers")
    parser.add_argument("--project-name", help="Destination project name (overrides env var)")
    parser.add_argument("--project-id", type=int, help="Destination project ID (overrides env var)")

    args = parser.parse_args()

    print("=" * 60)
    print("ENHANCED PARALLEL SPEED-CONTROLLED DATA PROCESSOR")
    print("=" * 60)
    print(f"Folder: {args.folder_path}")
    print(f"Target rate: {args.rate} rows/second")
    print(f"Parallel workers: {args.workers}")
    print("=" * 60)

    process_folder_enhanced_parallel(
        args.folder_path,
        args.rate,
        args.workers,
        args.project_name,
        args.project_id
    )

if __name__ == "__main__":
    main()