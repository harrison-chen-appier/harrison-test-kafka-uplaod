# Speed Control Guide - 5000 Rows/Second

## Current Situation
- **Achieved**: 54,845 rows/second (10.9x your target)
- **Target**: 5,000 rows/second
- **Need**: Slow down processing by ~90%

## Method 1: Rate Limiting (Recommended)

### Quick Start:
```bash
python restart_controlled_speed.py trial_5000
```

### Manual Command:
```bash
python folder_processor.py trial_5000 \
  --dest-project-name "your_project" \
  --dest-project-id 123 \
  --kafka-batch-size 1000 \
  --processing-batch-size 5000 \
  --max-workers 2 \
  --rate-limit 5000
```

## Method 2: Processing Delays

### Add Sleep Between Batches:
```bash
python folder_processor.py trial_5000 \
  --dest-project-name "your_project" \
  --dest-project-id 123 \
  --kafka-batch-size 500 \
  --processing-batch-size 2500 \
  --max-workers 1 \
  --rate-limit 5000
```

## Method 3: Smaller Batch Sizes

### Conservative Settings:
```bash
python folder_processor.py trial_5000 \
  --dest-project-name "your_project" \
  --dest-project-id 123 \
  --kafka-batch-size 500 \
  --processing-batch-size 1000 \
  --max-workers 1 \
  --rate-limit 5000
```

## Method 4: Environment Variables

### Set in .env file:
```bash
# Speed control settings
KAFKA_BATCH_SIZE=1000
PROCESSING_BATCH_SIZE=5000
MAX_WORKERS=2
RATE_LIMIT=5000
```

## Speed Control Parameters

| Parameter | High Speed | Controlled Speed | Purpose |
|-----------|------------|------------------|---------|
| `kafka_batch_size` | 2000 | 1000 | Smaller batches = slower |
| `processing_batch_size` | 10000 | 5000 | Smaller processing = slower |
| `max_workers` | 4 | 2 | Fewer workers = slower |
| `rate_limit` | None | 5000 | Hard limit on speed |

## Monitoring Speed

### Check Processing Rate:
The output will show:
```
Average processing rate: 5000.XX rows/second
```

### Real-time Monitoring:
```bash
# Watch the logs for processing rate
tail -f processing.log | grep "rows/second"
```

## Fine-tuning Speed

### If Too Fast (>5000/sec):
- Reduce `rate_limit` to 4000
- Reduce `max_workers` to 1
- Reduce `kafka_batch_size` to 500

### If Too Slow (<5000/sec):
- Increase `rate_limit` to 6000
- Increase `max_workers` to 3
- Increase `kafka_batch_size` to 1500

## Example Commands by Speed

### 3000 rows/second:
```bash
python folder_processor.py trial_5000 \
  --rate-limit 3000 \
  --max-workers 1 \
  --kafka-batch-size 500
```

### 4000 rows/second:
```bash
python folder_processor.py trial_5000 \
  --rate-limit 4000 \
  --max-workers 2 \
  --kafka-batch-size 750
```

### 5000 rows/second:
```bash
python folder_processor.py trial_5000 \
  --rate-limit 5000 \
  --max-workers 2 \
  --kafka-batch-size 1000
```

### 6000 rows/second:
```bash
python folder_processor.py trial_5000 \
  --rate-limit 6000 \
  --max-workers 3 \
  --kafka-batch-size 1500
```

## Troubleshooting

### If Rate Limiting Doesn't Work:
1. Check if `rate_limit` parameter is being passed correctly
2. Verify the processing logic respects the rate limit
3. Monitor CPU usage - if 100%, reduce workers

### If Speed is Unpredictable:
1. Use fewer workers (1-2 instead of 4)
2. Use smaller batch sizes
3. Add explicit sleep delays if needed

### If Kafka Can't Keep Up:
1. Reduce `kafka_batch_size`
2. Increase `linger_ms` in producer settings
3. Check Kafka broker capacity

## Best Practices

1. **Start Conservative**: Begin with lower settings and increase
2. **Monitor Resources**: Watch CPU, memory, and network usage
3. **Test Small**: Test with a few files first
4. **Gradual Increase**: Increase speed in small increments
5. **Monitor Kafka**: Ensure Kafka can handle the load

## Expected Results

With proper rate limiting, you should see:
- **Processing Rate**: ~5000 rows/second
- **Consistent Speed**: Stable throughout processing
- **Resource Usage**: Moderate CPU/memory usage
- **Kafka Lag**: Minimal or no lag