#!/usr/bin/env python3
"""
High-performance Kafka processing script optimized for 5000+ rows/second.
"""

import os
import subprocess
import sys
from dotenv import load_dotenv

# Load environment variables
load_dotenv()

def get_high_performance_parameters():
    """Get parameters optimized for 5000+ rows/second throughput."""
    return {
        'kafka_batch_size': 2000,  # Larger batch size for higher throughput
        'processing_batch_size': 10000,  # Larger processing batch
        'max_workers': 4,  # More workers for parallel processing
        'rate_limit': None,  # No rate limiting for maximum speed
    }

def main():
    """Main function to restart processing with high-performance parameters."""
    if len(sys.argv) < 2:
        print("Usage: python restart_high_performance.py <folder_path>")
        print("Example: python restart_high_performance.py trial_5000")
        return

    folder_path = sys.argv[1]

    # Get high-performance parameters
    params = get_high_performance_parameters()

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
        '--max-workers', str(params['max_workers'])
    ]

    # Add rate limit only if specified
    if params['rate_limit']:
        cmd.extend(['--rate-limit', str(params['rate_limit'])])

    print("=" * 60)
    print("HIGH-PERFORMANCE KAFKA PROCESSING (5000+ rows/sec)")
    print("=" * 60)
    print(f"Folder: {folder_path}")
    print(f"Destination project: {dest_project_name} (ID: {dest_project_id})")
    print(f"Kafka batch size: {params['kafka_batch_size']}")
    print(f"Processing batch size: {params['processing_batch_size']}")
    print(f"Max workers: {params['max_workers']}")
    print(f"Rate limit: {'None (unlimited)' if params['rate_limit'] is None else params['rate_limit']}")
    print("=" * 60)

    # Check if folder exists
    if not os.path.exists(folder_path):
        print(f"❌ Folder {folder_path} does not exist")
        return

    # Count files
    import glob
    json_files = glob.glob(os.path.join(folder_path, "*.json"))
    print(f"Found {len(json_files)} JSON files to process")

    # Performance optimization tips
    print("\n🚀 Performance Optimizations Applied:")
    print("• Larger batch sizes (2000 messages per batch)")
    print("• More parallel workers (4 workers)")
    print("• No rate limiting for maximum speed")
    print("• Optimized Kafka producer settings")
    print("• Removed processing delays")
    print("• LZ4 compression for speed")
    print("• Reduced timeouts and faster reconnections")

    # Ask for confirmation
    response = input("\nDo you want to proceed with high-performance processing? (y/N): ")
    if response.lower() != 'y':
        print("Cancelled.")
        return

    print("\nStarting high-performance processing...")
    print("Command:", ' '.join(cmd))
    print("-" * 60)

    try:
        # Run the command
        result = subprocess.run(cmd, check=True)
        print("\n✅ High-performance processing completed successfully!")
        print("Expected throughput: 5000+ rows/second")
    except subprocess.CalledProcessError as e:
        print(f"\n❌ Processing failed with exit code {e.returncode}")
    except KeyboardInterrupt:
        print("\n⚠️  Processing interrupted by user")
    except Exception as e:
        print(f"\n❌ Unexpected error: {e}")

if __name__ == "__main__":
    main()