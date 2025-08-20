"""
Efficient Kafka batch sending utilities.

This module provides optimized batch sending to Kafka that takes advantage
of Kafka's built-in batching capabilities for maximum throughput.
"""

import time
import logging
import os
from typing import List, Tuple, Optional
from kafka import KafkaProducer
from kafka.errors import KafkaError, NoBrokersAvailable, KafkaTimeoutError
from kafka.producer.future import Future

logger = logging.getLogger(__name__)

class BatchKafkaSender:
    """Efficient batch sender for Kafka with optimized batching."""

    def __init__(self, bootstrap_servers: str, topic: str):
        """Initialize the batch sender with optimized producer settings."""
        self.topic = topic
        self.producer = self._create_optimized_producer(bootstrap_servers)
        # print(f"created producer for topic: {topic}")  # Disabled for performance
        # print(f"using bootstrap servers: {bootstrap_servers}")  # Disabled for performance

    def _create_optimized_producer(self, bootstrap_servers: str) -> KafkaProducer:
        """Create a Kafka producer optimized for batch sending using .env settings."""
        # Get security settings from .env
        security_protocol = os.getenv('KAFKA_SECURITY_PROTOCOL')
        sasl_mechanism = os.getenv('KAFKA_SASL_MECHANISM')
        sasl_username = os.getenv('KAFKA_SASL_USERNAME')
        sasl_password = os.getenv('KAFKA_SASL_PASSWORD')

        # Get SSL certificate settings
        ssl_cafile = os.getenv('KAFKA_AEP_STG_SSL_CAFILE')
        ssl_certfile = os.getenv('KAFKA_AEP_STG_SSL_CERTFILE')
        ssl_keyfile = os.getenv('KAFKA_AEP_STG_SSL_KEYFILE')

        # Build producer config
        producer_config = {
            'bootstrap_servers': bootstrap_servers,
            'value_serializer': lambda v: v.encode('utf-8'),
            'key_serializer': lambda k: k,
            'acks': os.getenv('KAFKA_ACKS', 'all'),
            'retries': int(os.getenv('KAFKA_RETRIES', '3')),
            'batch_size': int(os.getenv('KAFKA_BATCH_SIZE_BYTES', '131072')),  # Increased to 128KB
            'linger_ms': int(os.getenv('KAFKA_LINGER_MS', '1')),  # Reduced to 1ms for faster batching
            'buffer_memory': int(os.getenv('KAFKA_BUFFER_MEMORY', '268435456')),  # Increased to 256MB
            'compression_type': os.getenv('KAFKA_COMPRESSION_TYPE', 'gzip'),
            'max_in_flight_requests_per_connection': int(os.getenv('KAFKA_MAX_IN_FLIGHT_REQUESTS', '1')),  # Must be 1 for idempotent producer
            'request_timeout_ms': int(os.getenv('KAFKA_REQUEST_TIMEOUT_MS', '60000')),
            'delivery_timeout_ms': int(os.getenv('KAFKA_DELIVERY_TIMEOUT_MS', '300000')),
            'enable_idempotence': os.getenv('KAFKA_ENABLE_IDEMPOTENCE', 'true').lower() == 'true',
            'max_request_size': int(os.getenv('KAFKA_MAX_REQUEST_SIZE', '1048576')),
            'receive_buffer_bytes': int(os.getenv('KAFKA_RECEIVE_BUFFER_BYTES', '32768')),
            'send_buffer_bytes': int(os.getenv('KAFKA_SEND_BUFFER_BYTES', '131072'))
        }

                # Add security settings if configured
        if security_protocol:
            producer_config['security_protocol'] = security_protocol
            if sasl_mechanism:
                producer_config['sasl_mechanism'] = sasl_mechanism
            if sasl_username:
                producer_config['sasl_plain_username'] = sasl_username
            if sasl_password:
                producer_config['sasl_plain_password'] = sasl_password

            # For SASL_SSL, we need to set these explicitly
            if security_protocol == 'SASL_SSL':
                producer_config['sasl_plain_username'] = sasl_username
                producer_config['sasl_plain_password'] = sasl_password

            # Add SSL certificate configuration if available
            if ssl_cafile and os.path.exists(ssl_cafile):
                producer_config['ssl_cafile'] = ssl_cafile
            if ssl_certfile and os.path.exists(ssl_certfile):
                producer_config['ssl_certfile'] = ssl_certfile
            if ssl_keyfile and os.path.exists(ssl_keyfile):
                producer_config['ssl_keyfile'] = ssl_keyfile

        return KafkaProducer(**producer_config)

    def send_batch_efficient(self, messages: List[Tuple[str, bytes]], max_retries: int = 3) -> int:
        """
        Send a batch of messages efficiently using Kafka's batching.

        Args:
            messages: List of (message, key) tuples
            max_retries: Maximum number of retry attempts

        Returns:
            Number of successfully sent messages
        """
        if not messages:
            # print("No messages to send")  # Disabled for performance
            # logger.info("No messages to send")  # Disabled for performance
            return 0

        # print(f"Sending batch of {len(messages)} messages to Kafka")  # Disabled for performance
        # logger.info(f"Sending batch of {len(messages)} messages to Kafka")  # Disabled for performance

        for attempt in range(max_retries):
            try:
                # Send all messages asynchronously
                futures = []
                for message, key in messages:
                    future = self.producer.send(self.topic, value=message, key=key)
                    futures.append(future)

                # Wait for all messages to be sent
                sent_count = 0
                failed_count = 0

                for i, future in enumerate(futures):
                    try:
                        # Wait for this message to be sent
                        record_metadata = future.get(timeout=60)  # 60 second timeout per message
                        sent_count += 1

                        if sent_count % 100 == 0:  # Log progress every 100 messages
                            logger.info(f"Sent {sent_count}/{len(messages)} messages...")

                    except Exception as e:
                        failed_count += 1
                        logger.error(f"Failed to send message {i}: {e}")
                        # Continue with other messages

                # Flush to ensure all messages are sent
                print(f"REAAAAAAAAAAAADY flushing producer")
                self.producer.flush()

                logger.info(f"Batch complete: {sent_count} sent, {failed_count} failed out of {len(messages)} total")
                return sent_count

            except (KafkaError, KafkaTimeoutError) as e:
                logger.error(f"Kafka batch send failed (attempt {attempt + 1}/{max_retries}): {e}")
                if attempt < max_retries - 1:
                    wait_time = 2 ** attempt  # Exponential backoff
                    logger.info(f"Retrying in {wait_time} seconds...")
                    time.sleep(wait_time)
                else:
                    logger.error(f"Failed to send batch after {max_retries} attempts")
                    return 0

            except Exception as e:
                logger.error(f"Unexpected error sending batch: {e}")
                return 0

    def send_batch_with_partitioning(self, messages: List[Tuple[str, bytes]],
                                   partition_key: Optional[str] = None) -> int:
        """
        Send a batch of messages with optional partition key for better distribution.

        Args:
            messages: List of (message, key) tuples
            partition_key: Optional partition key for all messages

        Returns:
            Number of successfully sent messages
        """
        if not messages:
            return 0

        try:
            futures = []
            for message, key in messages:
                # Use partition_key if provided, otherwise use the individual key
                final_key = partition_key.encode('utf-8') if partition_key else key
                future = self.producer.send(self.topic, value=message, key=final_key)
                futures.append(future)

            # Wait for all messages
            sent_count = 0
            for future in futures:
                try:
                    record_metadata = future.get(timeout=60)
                    sent_count += 1
                except Exception as e:
                    logger.error(f"Failed to send message: {e}")

            self.producer.flush()
            return sent_count

        except Exception as e:
            logger.error(f"Error in batch send with partitioning: {e}")
            return 0

    def close(self):
        """Close the producer and free resources."""
        if self.producer:
            self.producer.close(timeout=10)  # 10 second timeout instead of default

def create_batch_sender(bootstrap_servers: str, topic: str) -> BatchKafkaSender:
    """Factory function to create a BatchKafkaSender."""
    return BatchKafkaSender(bootstrap_servers, topic)

# Example usage:
if __name__ == "__main__":
    # Example of how to use the batch sender
    sender = create_batch_sender("localhost:9092", "test-topic")

    # Create some test messages
    test_messages = [
        (f"message_{i}", f"key_{i}".encode('utf-8'))
        for i in range(1000)
    ]

    # Send the batch
    sent_count = sender.send_batch_efficient(test_messages)
    print(f"Sent {sent_count} messages")

    sender.close()