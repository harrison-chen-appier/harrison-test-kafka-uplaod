# Kafka Stuck Issue - Fixes and Solutions

## Problem
Your Kafka processing was getting stuck at "Sent 3100/5000 messages..." due to the following issues:

1. **Long timeouts**: The original code was using 60-second timeouts per message
2. **Individual message waiting**: Each message was waited for individually, causing bottlenecks
3. **No progress feedback**: Limited visibility into what was happening during processing
4. **Large batch sizes**: Large batches could overwhelm Kafka brokers

## Fixes Applied

### 1. Improved Batch Sending (`batch_kafka_sender.py`)

**Changes made:**
- Reduced timeout from 60 seconds to 10 seconds per message
- Added more detailed logging and print statements
- Created new `send_batch_fast()` method that doesn't wait for individual confirmations
- Better error handling to continue processing even if some messages fail

**Key improvements:**
```python
# Old method - waits for each message individually
record_metadata = future.get(timeout=60)  # 60 second timeout

# New method - faster with shorter timeout
record_metadata = future.get(timeout=10)  # 10 second timeout

# New fast method - no individual waiting
for message, key in messages:
    self.producer.send(self.topic, value=message, key=key)
self.producer.flush(timeout=30)  # Single flush for entire batch
```

### 2. Updated Processing Logic (`folder_processor.py`)

**Changes made:**
- Switched from `send_batch_efficient()` to `send_batch_fast()` to avoid getting stuck
- Better progress reporting
- More robust error handling

### 3. Diagnostic Tools

**Created `check_kafka_status.py`:**
- Tests Kafka connection
- Validates environment variables
- Provides diagnostic information

**Created `restart_with_better_params.py`:**
- Restarts processing with optimized parameters
- Smaller batch sizes (500 instead of 1000)
- Rate limiting (1000 rows/second)
- Fewer workers (2 instead of auto-detect)

## How to Use the Fixes

### 1. Check Kafka Connection
```bash
python check_kafka_status.py
```

### 2. Restart with Better Parameters
```bash
python restart_with_better_params.py trial_5000
```

### 3. Manual Restart with Custom Parameters
```bash
python folder_processor.py trial_5000 \
  --dest-project-name "your_project" \
  --dest-project-id 123 \
  --kafka-batch-size 500 \
  --processing-batch-size 5000 \
  --max-workers 2 \
  --rate-limit 1000
```

## Recommended Parameters for Stuck Issues

| Parameter | Default | Recommended | Reason |
|-----------|---------|-------------|---------|
| `kafka_batch_size` | 1000 | 500 | Smaller batches are less likely to timeout |
| `processing_batch_size` | 10000 | 5000 | Smaller processing batches |
| `max_workers` | auto | 2 | Fewer workers reduce load on Kafka |
| `rate_limit` | none | 1000 | Prevents overwhelming Kafka brokers |

## Troubleshooting

### If still getting stuck:

1. **Check Kafka connection:**
   ```bash
   python check_kafka_status.py
   ```

2. **Reduce batch sizes further:**
   ```bash
   python folder_processor.py trial_5000 \
     --kafka-batch-size 100 \
     --processing-batch-size 1000 \
     --max-workers 1 \
     --rate-limit 500
   ```

3. **Check network connectivity:**
   - Ensure stable connection to Kafka brokers
   - Check firewall settings
   - Verify Kafka broker availability

4. **Monitor system resources:**
   - Check CPU and memory usage
   - Monitor network bandwidth
   - Look for disk I/O bottlenecks

### Environment Variables

Make sure these are set in your `.env` file:
```
KAFKA_BOOTSTRAP_SERVERS=your_kafka_servers
KAFKA_TOPIC=your_topic
DEST_PROJECT_NAME=your_project_name
DEST_PROJECT_ID=your_project_id
```

## Performance Tips

1. **Start small**: Use smaller batch sizes initially, then increase if stable
2. **Monitor progress**: Watch the logs for progress indicators
3. **Use rate limiting**: Prevents overwhelming Kafka brokers
4. **Check network**: Ensure stable connection to Kafka
5. **Monitor resources**: Watch CPU, memory, and network usage

## Expected Behavior After Fixes

- **Faster processing**: No more 60-second timeouts per message
- **Better progress reporting**: More frequent updates on processing status
- **Graceful failures**: Individual message failures won't stop the entire batch
- **More reliable**: Better error handling and retry logic