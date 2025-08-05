# Google Cloud Storage Upload Guide

## Overview

The `gen_data.py` script now supports direct upload to Google Cloud Storage (GCS) while generating data files. This allows you to generate large datasets and upload them directly to GCS without storing them locally.

## Prerequisites

1. **Google Cloud SDK**: Install and configure the Google Cloud SDK
2. **Authentication**: Set up authentication using one of these methods:
   - Service account key file
   - Application Default Credentials (ADC)
   - gcloud auth application-default login

3. **Dependencies**: Install the required Python packages:
   ```bash
   pip install google-cloud-storage
   ```

## Usage

### Basic Usage (Local Files Only)
```bash
python gen_data.py --line_per_file 1000 --total_loops 10
```

### With GCS Upload
```bash
python gen_data.py --line_per_file 1000 --total_loops 10 --gcs-bucket my-data-bucket
```

### With GCS Prefix (Organized Storage)
```bash
python gen_data.py --line_per_file 1000 --total_loops 10 \
  --gcs-bucket my-data-bucket \
  --gcs-prefix "data/2024/08/"
```

### Keep Local Files After Upload
```bash
python gen_data.py --line_per_file 1000 --total_loops 10 \
  --gcs-bucket my-data-bucket \
  --keep-local
```

## Arguments

- `--gcs-bucket`: GCS bucket name (required for upload)
- `--gcs-prefix`: Optional prefix for blob names (e.g., "data/2024/")
- `--keep-local`: Keep local files after successful GCS upload

## File Naming

Files are uploaded to GCS with the following naming pattern:
- **Local**: `generated_files/file_00001.json`
- **GCS**: `gs://bucket-name/prefix/file_00001.json`

## Example Output

```
Generating 10 loops with 1000 lines per file
Starting appier_id: 200000001
Total files to generate: 80
GCS Upload: gs://my-data-bucket/data/2024/
Keep local files: False
============================================================
Generated file generated_files/file_00001.json (round 1/8) with 1000 lines
  Appier_id range: 200000001 - 201000000
  Special_key: test_1000
Uploaded generated_files/file_00001.json to gs://my-data-bucket/data/2024/file_00001.json
Removed local file generated_files/file_00001.json after successful GCS upload
```

## Error Handling

- If GCS upload fails, the local file is preserved
- Upload errors are logged but don't stop the generation process
- Check your GCS credentials and bucket permissions if uploads fail

## Performance Considerations

- **Large datasets**: For 3600 files × 28MB each = ~100GB, consider:
  - Using `--keep-local` for backup
  - Processing in smaller batches
  - Monitoring GCS costs and quotas

- **Network**: GCS upload speed depends on your internet connection
- **Authentication**: Ensure your credentials have proper GCS permissions

## Troubleshooting

1. **Authentication Error**: Run `gcloud auth application-default login`
2. **Permission Error**: Check bucket permissions and IAM roles
3. **Network Error**: Check internet connection and firewall settings
4. **Storage Error**: Verify bucket exists and has sufficient space