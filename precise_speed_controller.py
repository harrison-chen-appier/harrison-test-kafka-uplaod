#!/usr/bin/env python3
"""
Precise speed controller that can achieve exactly 5000 rows/second.
Uses batch timing for more accurate rate control.
"""

import os
import time
import json
import glob
from pathlib import Path
from datetime import datetime
from dotenv import load_dotenv

# Load environment variables
load_dotenv()

def process_file_with_precise_speed_control(file_path, target_rate=5000, batch_size=100):
    """
    Process a single file with precise speed control using batch timing.

    Args:
        file_path: Path to the JSON file
        target_rate: Target processing rate in rows/second
        batch_size: Number of rows to process before timing check

    Returns:
        tuple: (rows_processed, processing_time)
    """
    print(f"Processing {file_path} at {target_rate} rows/second...")

    start_time = time.time()
    rows_processed = 0
    batch_start_time = start_time

    try:
        with open(file_path, 'r') as f:
            for line_num, line in enumerate(f, 1):
                if line.strip():
                    # Process the line (simulate processing)
                    try:
                        data = json.loads(line.strip())
                        rows_processed += 1

                        # Check timing every batch_size rows
                        if rows_processed % batch_size == 0:
                            current_time = time.time()
                            elapsed = current_time - batch_start_time
                            current_rate = batch_size / elapsed if elapsed > 0 else 0

                            # Calculate how much to sleep to achieve target rate
                            target_time = batch_size / target_rate
                            sleep_time = max(0, target_time - elapsed)

                            if sleep_time > 0:
                                time.sleep(sleep_time)

                            # Progress indicator
                            if rows_processed % 1000 == 0:
                                total_elapsed = time.time() - start_time
                                total_rate = rows_processed / total_elapsed if total_elapsed > 0 else 0
                                print(f"  Processed {rows_processed} rows at {total_rate:.1f} rows/sec")

                            # Reset batch timer
                            batch_start_time = time.time()

                    except json.JSONDecodeError:
                        continue  # Skip invalid JSON lines

    except Exception as e:
        print(f"Error processing {file_path}: {e}")

    processing_time = time.time() - start_time
    return rows_processed, processing_time

def process_folder_with_precise_speed_control(folder_path, target_rate=5000):
    """
    Process all JSON files in a folder with precise speed control.

    Args:
        folder_path: Path to folder containing JSON files
        target_rate: Target processing rate in rows/second
    """
    folder = Path(folder_path)
    if not folder.exists():
        print(f"❌ Folder {folder_path} does not exist")
        return

    # Get all JSON files
    json_files = list(folder.glob("*.json"))
    if not json_files:
        print(f"❌ No JSON files found in {folder_path}")
        return

    print(f"Found {len(json_files)} JSON files to process")
    print(f"Target processing rate: {target_rate} rows/second")
    print("=" * 60)

    total_rows = 0
    total_time = 0
    start_time = time.time()

    for i, file_path in enumerate(json_files, 1):
        print(f"\n[{i}/{len(json_files)}] Processing {file_path.name}...")

        file_rows, file_time = process_file_with_precise_speed_control(file_path, target_rate)
        total_rows += file_rows
        total_time += file_time

        # Calculate current rate
        elapsed_total = time.time() - start_time
        current_rate = total_rows / elapsed_total if elapsed_total > 0 else 0

        print(f"  File completed: {file_rows} rows in {file_time:.2f}s")
        print(f"  Cumulative rate: {current_rate:.1f} rows/second")

    # Final summary
    total_elapsed = time.time() - start_time
    final_rate = total_rows / total_elapsed if total_elapsed > 0 else 0

    print("\n" + "=" * 60)
    print("PRECISE SPEED-CONTROLLED PROCESSING SUMMARY")
    print("=" * 60)
    print(f"Files processed: {len(json_files)}")
    print(f"Total rows: {total_rows:,}")
    print(f"Total time: {total_elapsed:.2f} seconds")
    print(f"Average rate: {final_rate:.1f} rows/second")
    print(f"Target rate: {target_rate} rows/second")
    print(f"Rate accuracy: {(final_rate/target_rate)*100:.1f}%")
    print("=" * 60)

def main():
    """Main function."""
    import argparse

    parser = argparse.ArgumentParser(description="Precise speed-controlled data processor")
    parser.add_argument("folder_path", help="Path to folder containing JSON files")
    parser.add_argument("--rate", type=int, default=5000, help="Target processing rate in rows/second")

    args = parser.parse_args()

    print("=" * 60)
    print("PRECISE SPEED-CONTROLLED DATA PROCESSOR")
    print("=" * 60)
    print(f"Folder: {args.folder_path}")
    print(f"Target rate: {args.rate} rows/second")
    print("=" * 60)

    process_folder_with_precise_speed_control(args.folder_path, args.rate)

if __name__ == "__main__":
    main()