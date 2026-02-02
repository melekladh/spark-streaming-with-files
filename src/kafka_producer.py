"""
Part 2: Kafka Producer
Reads sensor data from CSV and sends records to Kafka topic.
"""

from kafka import KafkaProducer
import json
import time
import csv
import os
from datetime import datetime


def create_producer(bootstrap_servers='localhost:9092'):
    """Create and return a Kafka producer."""
    producer = KafkaProducer(
        bootstrap_servers=bootstrap_servers,
        value_serializer=lambda v: json.dumps(v).encode('utf-8'),
        retries=3
    )
    return producer


def read_and_send_data(producer, csv_file, topic='sensor-topic', delay=1):
    """
    Read data from CSV file and send to Kafka topic.
    
    Args:
        producer: KafkaProducer instance
        csv_file: Path to the CSV file
        topic: Kafka topic name
        delay: Delay between sending records (seconds)
    """
    
    if not os.path.exists(csv_file):
        print(f"Error: File {csv_file} not found!")
        return
    
    print(f"Reading from: {csv_file}")
    print(f"Sending to topic: {topic}")
    
    record_count = 0
    
    try:
        with open(csv_file, 'r') as f:
            csv_reader = csv.DictReader(f)
            
            for row in csv_reader:
                # Prepare record
                record = {
                    'sensor_id': row.get('sensor_id', ''),
                    'timestamp': row.get('timestamp', datetime.now().isoformat()),
                    'temperature': float(row.get('temperature', 0.0))
                }
                
                # Send to Kafka
                future = producer.send(topic, value=record)
                
                # Wait for confirmation
                record_metadata = future.get(timeout=10)
                
                record_count += 1
                print(f"[{record_count}] Sent: {record}")
                
                # Add delay between records for realistic streaming
                time.sleep(delay)
        
        print(f"\nSuccessfully sent {record_count} records to Kafka topic '{topic}'")
        
    except Exception as e:
        print(f"Error sending data to Kafka: {e}")
    
    finally:
        producer.flush()
        producer.close()


def main():
    """Main function to run Kafka producer."""
    
    # Get the sensor data file path
    csv_file = os.path.join(os.path.dirname(__file__), "..", "data", "sensor_data.csv")
    
    print("=" * 60)
    print("Kafka Producer - Sensor Data")
    print("=" * 60)
    
    # Create producer
    producer = create_producer()
    
    # Send data
    read_and_send_data(producer, csv_file, topic='sensor-topic', delay=1)
    
    print("\nProducer completed!")


if __name__ == "__main__":
    main()
