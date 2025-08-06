#!/usr/bin/env python3
"""
Script to restart Kafka processing with better parameters to avoid getting stuck.
"""

import os
import subprocess
import sys
from dotenv import load_dotenv

# Load environment variables
load_dotenv()

def get_better_parameters():
    """Get better parameters for Kafka processing to avoid getting stuck."""
    return {
        'kafka_batch_size': 500,  # Smaller batch size
        'processing_batch_size': 5000,  # Smaller processing batch
        'max_workers': 2,  # Fewer workers to reduce load
        'rate_limit': 1000,  # Rate limit to prevent overwhelming Kafka
    }

def main():
    """Main function to restart processing with better parameters."""
    if len(sys.argv) < 2:
        print("Usage: python restart_with_better_params.py <folder_path>")
        print("Example: python restart_with_better_params.py trial_5000")
        return

    folder_path = sys.argv[1]

    # Get better parameters
    params = get_better_parameters()

    # Get required environment variables
    dest_project_name = os.getenv('DEST_PROJECT_NAME')
    dest_project_id = os.getenv('DEST_PROJECT_ID')

    if not dest_project_name or not dest_project_id:
        print("❌ Please set DEST_PROJECT_NAME and DEST_PROJECT_ID in your .env file")
        return

    # Build the command
    cmd = [
        'python', 'folder_processor.py',
        folder_path,
        '--dest-project-name', dest_project_name,
        '--dest-project-id', dest_project_id,
        '--kafka-batch-size', str(params['kafka_batch_size']),
        '--processing-batch-size', str(params['processing_batch_size']),
        '--max-workers', str(params['max_workers']),
        '--rate-limit', str(params['rate_limit'])
    ]

    print("=" * 60)
    print("RESTARTING KAFKA PROCESSING WITH BETTER PARAMETERS")
    print("=" * 60)
    print(f"Folder: {folder_path}")
    print(f"Destination project: {dest_project_name} (ID: {dest_project_id})")
    print(f"Kafka batch size: {params['kafka_batch_size']}")
    print(f"Processing batch size: {params['processing_batch_size']}")
    print(f"Max workers: {params['max_workers']}")
    print(f"Rate limit: {params['rate_limit']} rows/second")
    print("=" * 60)

    # Check if folder exists
    if not os.path.exists(folder_path):
        print(f"❌ Folder {folder_path} does not exist")
        return

    # Count files
    import glob
    json_files = glob.glob(os.path.join(folder_path, "*.json"))
    print(f"Found {len(json_files)} JSON files to process")

    # Ask for confirmation
    response = input("\nDo you want to proceed? (y/N): ")
    if response.lower() != 'y':
        print("Cancelled.")
        return

    print("\nStarting processing...")
    print("Command:", ' '.join(cmd))
    print("-" * 60)

    try:
        # Run the command
        result = subprocess.run(cmd, check=True)
        print("\n✅ Processing completed successfully!")
    except subprocess.CalledProcessError as e:
        print(f"\n❌ Processing failed with exit code {e.returncode}")
    except KeyboardInterrupt:
        print("\n⚠️  Processing interrupted by user")
    except Exception as e:
        print(f"\n❌ Unexpected error: {e}")

if __name__ == "__main__":
    main()