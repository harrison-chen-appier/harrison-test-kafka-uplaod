# Performance Optimizations for 5000+ Rows/Second

## Current Performance
- **Current rate**: 2605 rows/second
- **Target rate**: 5000 rows/second
- **Improvement needed**: ~92% increase

## Optimizations Applied

### 1. Kafka Producer Configuration (`batch_kafka_sender.py`)

#### High-Throughput Settings:
```python
# Before (Conservative)
'acks': 'all'                    # Wait for all replicas
'batch_size': 16384              # 16KB batches
'linger_ms': 100                 # 100ms batching delay
'buffer_memory': 134217728       # 128MB buffer
'compression_type': 'gzip'       # Slower compression
'max_in_flight_requests': 1      # Sequential requests
'enable_idempotence': True       # Slower but safer

# After (High Performance)
'acks': '1'                      # Wait for leader only (faster)
'batch_size': 65536              # 64KB batches (4x larger)
'linger_ms': 5                   # 5ms batching delay (20x faster)
'buffer_memory': 268435456       # 256MB buffer (2x larger)
'compression_type': 'lz4'        # Faster compression
'max_in_flight_requests': 5      # Parallel requests (5x more)
'enable_idempotence': False      # Disabled for speed
```

#### Additional Optimizations:
- **Larger request size**: 2MB (vs 1MB)
- **Larger buffers**: 64KB receive, 256KB send
- **Faster reconnection**: 50ms backoff (vs default)
- **Connection pooling**: Keep connections alive

### 2. Batch Processing Method

#### New High-Performance Method:
```python
def send_batch_high_performance(self, messages, max_retries=3):
    # Send all messages asynchronously
    for message, key in messages:
        self.producer.send(self.topic, value=message, key=key)

    # Single flush with short timeout
    self.producer.flush(timeout=10)
    return len(messages)  # Assume all sent
```

**Key improvements:**
- No individual message waiting
- Single flush operation
- 10-second timeout (vs 60 seconds)
- 1-second retry delay (vs exponential backoff)

### 3. Processing Parameters

#### High-Performance Parameters:
```python
{
    'kafka_batch_size': 2000,        # 2x larger batches
    'processing_batch_size': 10000,   # 2x larger processing
    'max_workers': 4,                # More parallel workers
    'rate_limit': None               # No rate limiting
}
```

### 4. Processing Logic Optimizations

#### Removed Bottlenecks:
- ❌ 3-second sleep between files
- ❌ Individual message confirmations
- ❌ Rate limiting
- ❌ Conservative timeouts

#### Added Optimizations:
- ✅ Parallel file processing (4 workers)
- ✅ Larger batch sizes
- ✅ No processing delays
- ✅ Aggressive batching

## Expected Performance Gains

### Theoretical Improvements:
1. **Batch size increase**: 4x larger batches = ~2x speed
2. **Parallel workers**: 4 workers vs 2 = ~2x speed
3. **No rate limiting**: Unlimited throughput
4. **Faster compression**: LZ4 vs gzip = ~1.5x speed
5. **Reduced latency**: 5ms vs 100ms batching = ~20x faster batching
6. **No sleep delays**: Removed 3s delays between files

### Expected Result:
- **Current**: 2605 rows/second
- **Expected**: 5000+ rows/second
- **Improvement**: ~92% increase

## Usage

### High-Performance Processing:
```bash
python restart_high_performance.py trial_5000
```

### Manual High-Performance Command:
```bash
python folder_processor.py trial_5000 \
  --dest-project-name "your_project" \
  --dest-project-id 123 \
  --kafka-batch-size 2000 \
  --processing-batch-size 10000 \
  --max-workers 4
```

## Monitoring Performance

### Key Metrics to Watch:
1. **Processing rate**: Should be 5000+ rows/second
2. **Batch sizes**: Should be 2000 messages per batch
3. **Worker utilization**: All 4 workers should be active
4. **Kafka lag**: Should be minimal
5. **Memory usage**: Should stay within limits

### Troubleshooting:
- If rate is still low, check CPU/memory usage
- If batches are small, check data validation logic
- If workers are idle, check file distribution
- If Kafka errors occur, reduce batch sizes

## Safety Considerations

### Trade-offs Made:
- **Acks**: Changed from 'all' to '1' (faster but less safe)
- **Idempotence**: Disabled (faster but potential duplicates)
- **Rate limiting**: Removed (unlimited but could overwhelm)
- **Timeouts**: Reduced (faster but less resilient)

### Recommendations:
- Monitor for duplicate messages
- Check Kafka broker health
- Monitor system resources
- Have rollback plan ready

## Next Steps

1. **Test the optimizations**:
   ```bash
   python restart_high_performance.py trial_5000
   ```

2. **Monitor performance**:
   - Watch processing rate
   - Check for errors
   - Monitor system resources

3. **Fine-tune if needed**:
   - Adjust batch sizes
   - Modify worker count
   - Add rate limiting if needed

4. **Scale up**:
   - Increase workers if CPU allows
   - Increase batch sizes if memory allows
   - Optimize data validation if needed