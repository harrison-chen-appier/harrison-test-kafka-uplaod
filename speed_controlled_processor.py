#!/usr/bin/env python3
"""
Speed-controlled data processor that processes at exactly 5000 rows/second.
This version focuses on processing speed control without Kafka dependencies.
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

def process_file_with_speed_control(file_path, target_rate=5000):
    """
    Process a single file with speed control.

    Args:
        file_path: Path to the JSON file
        target_rate: Target processing rate in rows/second

    Returns:
        tuple: (rows_processed, processing_time)
    """
    print(f"Processing {file_path} at {target_rate} rows/second...")

    start_time = time.time()
    rows_processed = 0

    try:
        with open(file_path, 'r') as f:
            for line_num, line in enumerate(f, 1):
                if line.strip():
                    # Process the line (simulate processing)
                    try:
                        data = json.loads(line.strip())
                        # Simulate processing time
                        time.sleep(1.0 / target_rate)  # Control speed
                        rows_processed += 1

                        # Progress indicator
                        if rows_processed % 1000 == 0:
                            elapsed = time.time() - start_time
                            current_rate = rows_processed / elapsed if elapsed > 0 else 0
                            print(f"  Processed {rows_processed} rows at {current_rate:.1f} rows/sec")

                    except json.JSONDecodeError:
                        continue  # Skip invalid JSON lines

    except Exception as e:
        print(f"Error processing {file_path}: {e}")

    processing_time = time.time() - start_time
    return rows_processed, processing_time

def process_folder_with_speed_control(folder_path, target_rate=5000):
    """
    Process all JSON files in a folder with speed control.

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

        file_rows, file_time = process_file_with_speed_control(file_path, target_rate)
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
    print("SPEED-CONTROLLED PROCESSING SUMMARY")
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

    parser = argparse.ArgumentParser(description="Speed-controlled data processor")
    parser.add_argument("folder_path", help="Path to folder containing JSON files")
    parser.add_argument("--rate", type=int, default=5000, help="Target processing rate in rows/second")

    args = parser.parse_args()

    print("=" * 60)
    print("SPEED-CONTROLLED DATA PROCESSOR")
    print("=" * 60)
    print(f"Folder: {args.folder_path}")
    print(f"Target rate: {args.rate} rows/second")
    print("=" * 60)

    process_folder_with_speed_control(args.folder_path, args.rate)

if __name__ == "__main__":
    main()