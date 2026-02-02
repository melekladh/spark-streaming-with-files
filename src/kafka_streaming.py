"""
Part 2: Spark Structured Streaming with Kafka
Consumes sensor data from Kafka and computes windowed average temperature.
"""

from pyspark.sql import SparkSession
from pyspark.sql.types import StructType, StructField, StringType, DoubleType
from pyspark.sql.functions import (
    from_json, col, avg, window, 
    col as column, to_timestamp
)
import os


def create_spark_session():
    """Create and return a Spark session with Kafka support."""
    spark = SparkSession.builder \
        .appName("KafkaStreamingSensor") \
        .master("local[*]") \
        .config("spark.jars.packages", 
                "org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.0") \
        .getOrCreate()
    
    spark.sparkContext.setLogLevel("WARNING")
    
    return spark


def define_schema():
    """Define the schema for sensor data."""
    schema = StructType([
        StructField("sensor_id", StringType(), True),
        StructField("timestamp", StringType(), True),
        StructField("temperature", DoubleType(), True)
    ])
    return schema


def main():
    """Main function to run Kafka streaming."""
    
    # Create spark session
    spark = create_spark_session()
    
    # Define schema
    schema = define_schema()
    
    print("=" * 60)
    print("Kafka Streaming Consumer - Sensor Data")
    print("=" * 60)
    print("Connecting to Kafka broker at localhost:9092...")
    
    # Read from Kafka
    kafka_df = spark.readStream \
        .format("kafka") \
        .option("kafka.bootstrap.servers", "localhost:9092") \
        .option("subscribe", "sensor-topic") \
        .option("startingOffsets", "latest") \
        .load()
    
    print("Connected to Kafka!")
    
    # Parse JSON values
    parsed_df = kafka_df.select(
        from_json(column("value").cast("string"), schema).alias("data")
    ).select("data.*")
    
    # Convert timestamp to timestamp type
    parsed_df = parsed_df.withColumn(
        "timestamp_ts", to_timestamp("timestamp", "yyyy-MM-dd'T'HH:mm:ss")
    )
    
    # Compute windowed average temperature (5-minute windows)
    windowed_avg = parsed_df.groupBy(
        window("timestamp_ts", "5 minutes", "1 minute"),
        "sensor_id"
    ).agg(
        avg("temperature").alias("avg_temperature")
    ).select(
        col("window.start").alias("window_start"),
        col("window.end").alias("window_end"),
        "sensor_id",
        "avg_temperature"
    )
    
    # Display results
    query = windowed_avg.writeStream \
        .outputMode("update") \
        .format("console") \
        .option("truncate", False) \
        .option("numRows", 20) \
        .start()
    
    print("\nStreaming started. Listening for messages from Kafka...")
    print("Run kafka_producer.py in another terminal to send data.")
    
    # Wait for termination
    query.awaitTermination()


if __name__ == "__main__":
    main()
