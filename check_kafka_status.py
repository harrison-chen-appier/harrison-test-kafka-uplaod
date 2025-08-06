#!/usr/bin/env python3
"""
Script to check Kafka connection status and diagnose stuck issues.
"""

import os
import time
from kafka import KafkaProducer
from kafka.errors import KafkaError, NoBrokersAvailable
from dotenv import load_dotenv

# Load environment variables
load_dotenv()

def check_kafka_connection():
    """Check if Kafka connection is working."""
    bootstrap_servers = os.getenv('KAFKA_BOOTSTRAP_SERVERS')
    topic = os.getenv('KAFKA_TOPIC')

    print(f"Checking Kafka connection...")
    print(f"Bootstrap servers: {bootstrap_servers}")
    print(f"Topic: {topic}")

    try:
        # Get security settings from .env
        security_protocol = os.getenv('KAFKA_SECURITY_PROTOCOL')
        sasl_mechanism = os.getenv('KAFKA_SASL_MECHANISM')
        sasl_username = os.getenv('KAFKA_SASL_USERNAME')
        sasl_password = os.getenv('KAFKA_SASL_PASSWORD')

        print(f"Security protocol: {security_protocol}")
        print(f"SASL mechanism: {sasl_mechanism}")
        print(f"SASL username: {sasl_username}")
        print(f"SASL password: {'*' * len(sasl_password) if sasl_password else 'None'}")

        # Build producer config with working settings
        producer_config = {
            'bootstrap_servers': bootstrap_servers,
            'value_serializer': lambda v: v.encode('utf-8'),
            'key_serializer': lambda k: k.encode('utf-8') if k else None,
            'request_timeout_ms': 10000,  # 10 second timeout
            'api_version_auto_timeout_ms': 10000,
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

        print("Creating Kafka producer...")
        print(f"Producer config keys: {list(producer_config.keys())}")

        try:
            producer = KafkaProducer(**producer_config)
            print("✅ Kafka producer created successfully")
        except Exception as e:
            print(f"❌ Failed to create Kafka producer: {e}")
            print(f"   Error type: {type(e).__name__}")
            return False

        # Test sending a simple message
        print("Testing message send...")
        try:
            future = producer.send(topic, value="test_message", key="test_key")
            print("✅ Message sent to producer (async)")
        except Exception as e:
            print(f"❌ Failed to send message to producer: {e}")
            print(f"   Error type: {type(e).__name__}")
            return False

        # Wait for the message to be sent with timeout
        try:
            record_metadata = future.get(timeout=30)
            print(f"✅ Successfully sent test message to topic: {record_metadata.topic}")
            print(f"   Partition: {record_metadata.partition}")
            print(f"   Offset: {record_metadata.offset}")
            return True
        except Exception as e:
            print(f"❌ Failed to get message confirmation: {e}")
            print(f"   Error type: {type(e).__name__}")
            return False

    except NoBrokersAvailable as e:
        print(f"❌ No Kafka brokers available: {e}")
        print(f"   Error details: {str(e)}")
        return False
    except Exception as e:
        print(f"❌ Kafka connection failed: {e}")
        print(f"   Error type: {type(e).__name__}")
        print(f"   Error details: {str(e)}")
        return False
    finally:
        if 'producer' in locals():
            try:
                producer.close()
                print("✅ Producer closed successfully")
            except Exception as e:
                print(f"⚠️  Warning: Failed to close producer: {e}")

def check_environment():
    """Check if all required environment variables are set."""
    required_vars = [
        'KAFKA_BOOTSTRAP_SERVERS',
        'KAFKA_TOPIC'
    ]

    print("Checking environment variables...")
    missing_vars = []

    for var in required_vars:
        value = os.getenv(var)
        if value:
            print(f"✅ {var}: {value}")
        else:
            print(f"❌ {var}: Not set")
            missing_vars.append(var)

    if missing_vars:
        print(f"\nMissing required environment variables: {missing_vars}")
        return False
    else:
        print("\n✅ All required environment variables are set")
        return True

def main():
    """Main function to check Kafka status."""
    print("=" * 50)
    print("KAFKA CONNECTION DIAGNOSTIC")
    print("=" * 50)

    # Check environment variables
    env_ok = check_environment()
    if not env_ok:
        print("\nPlease set the missing environment variables and try again.")
        return

    print("\n" + "=" * 50)

    # Check Kafka connection
    connection_ok = check_kafka_connection()

    print("\n" + "=" * 50)
    if connection_ok:
        print("✅ Kafka connection is working properly")
        print("If your process is still stuck, it might be due to:")
        print("1. Network issues between your machine and Kafka")
        print("2. High load on Kafka brokers")
        print("3. Memory/CPU constraints")
        print("4. Large batch sizes causing timeouts")
    else:
        print("❌ Kafka connection is not working")
        print("Please check:")
        print("1. Kafka broker availability")
        print("2. Network connectivity")
        print("3. Authentication credentials")
        print("4. Topic existence and permissions")

if __name__ == "__main__":
    main()