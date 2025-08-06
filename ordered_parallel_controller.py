#!/usr/bin/env python3
"""
Ordered parallel speed controller that processes multiple files simultaneously
while maintaining the original file order in output and completion tracking.
"""

import os
import time
import json
import glob
import threading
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

    def get_stats(self):
        """Get current processing statistics."""
        with self.lock:
            current_time = time.time()
            elapsed = current_time - self.start_time
            current_rate = self.total_rows / elapsed if elapsed > 0 else 0
            return {
                'total_rows': self.total_rows,
                'elapsed_time': elapsed,
                'current_rate': current_rate,
                'target_rate': self.target_rate
            }

def process_file_ordered_parallel(file_path, rate_controller, file_index, total_files):
    """
    Process a single file with ordered parallel speed control.

    Args:
        file_path: Path to the JSON file
        rate_controller: Global rate controller
        file_index: Original file index (1-based)
        total_files: Total number of files

    Returns:
        tuple: (file_index, file_path, rows_processed, processing_time)
    """
    print(f"[{file_index}/{total_files}] Processing {file_path.name}...")

    start_time = time.time()
    rows_processed = 0
    batch_size = 100

    try:
        with open(file_path, 'r') as f:
            for line_num, line in enumerate(f, 1):
                if line.strip():
                    try:
                        data = json.loads(line.strip())
                        rows_processed += 1

                        # Check rate control every batch_size rows
                        if rows_processed % batch_size == 0:
                            sleep_time = rate_controller.check_rate(batch_size)
                            if sleep_time > 0:
                                time.sleep(sleep_time)

                        # Progress indicator every 1000 rows
                        if rows_processed % 1000 == 0:
                            stats = rate_controller.get_stats()
                            print(f"  [{file_index}/{total_files}] {file_path.name}: {rows_processed} rows "
                                  f"(Global: {stats['total_rows']:,} rows at {stats['current_rate']:.1f}/sec)")

                    except json.JSONDecodeError:
                        continue

    except Exception as e:
        print(f"Error processing {file_path}: {e}")

    processing_time = time.time() - start_time
    return file_index, str(file_path), rows_processed, processing_time

def process_folder_ordered_parallel(folder_path, target_rate=5000, max_workers=4):
    """
    Process all JSON files in a folder with ordered parallel speed control.

    Args:
        folder_path: Path to folder containing JSON files
        target_rate: Target processing rate in rows/second
        max_workers: Maximum number of parallel workers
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

    print(f"Found {len(json_files)} JSON files to process")
    print(f"Target processing rate: {target_rate} rows/second")
    print(f"Parallel workers: {max_workers}")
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
            executor.submit(process_file_ordered_parallel, file_path, rate_controller, i+1, len(json_files)): file_path
            for i, file_path in enumerate(json_files)
        }

        # Process completed files and store results
        for future in as_completed(future_to_file):
            file_index, file_path, rows_processed, processing_time = future.result()
            results[file_index] = (file_path, rows_processed, processing_time)

            # Get current stats
            stats = rate_controller.get_stats()

            print(f"\n✅ [{file_index}/{len(json_files)}] Completed {Path(file_path).name}")
            print(f"   File: {rows_processed} rows in {processing_time:.2f}s")
            print(f"   Global: {stats['total_rows']:,} rows at {stats['current_rate']:.1f}/sec")

    # Print results in original order
    print("\n" + "=" * 60)
    print("COMPLETION ORDER (Original File Order)")
    print("=" * 60)

    for file_index in sorted(results.keys()):
        file_path, rows_processed, processing_time = results[file_index]
        print(f"[{file_index:2d}] {Path(file_path).name}: {rows_processed} rows in {processing_time:.2f}s")

    # Final summary
    total_elapsed = time.time() - start_time
    final_stats = rate_controller.get_stats()

    print("\n" + "=" * 60)
    print("ORDERED PARALLEL SPEED-CONTROLLED PROCESSING SUMMARY")
    print("=" * 60)
    print(f"Files processed: {len(json_files)}")
    print(f"Parallel workers: {max_workers}")
    print(f"Total rows: {final_stats['total_rows']:,}")
    print(f"Total time: {total_elapsed:.2f} seconds")
    print(f"Average rate: {final_stats['current_rate']:.1f} rows/second")
    print(f"Target rate: {target_rate} rows/second")
    print(f"Rate accuracy: {(final_stats['current_rate']/target_rate)*100:.1f}%")
    print("=" * 60)

def main():
    """Main function."""
    import argparse

    parser = argparse.ArgumentParser(description="Ordered parallel speed-controlled data processor")
    parser.add_argument("folder_path", help="Path to folder containing JSON files")
    parser.add_argument("--rate", type=int, default=5000, help="Target processing rate in rows/second")
    parser.add_argument("--workers", type=int, default=4, help="Number of parallel workers")

    args = parser.parse_args()

    print("=" * 60)
    print("ORDERED PARALLEL SPEED-CONTROLLED DATA PROCESSOR")
    print("=" * 60)
    print(f"Folder: {args.folder_path}")
    print(f"Target rate: {args.rate} rows/second")
    print(f"Parallel workers: {args.workers}")
    print("=" * 60)

    process_folder_ordered_parallel(args.folder_path, args.rate, args.workers)

if __name__ == "__main__":
    main()