"""
Part 1: Spark Structured Streaming from Files
Monitors a folder for CSV files and computes average temperature.
"""

from pyspark.sql import SparkSession
from pyspark.sql.types import StructType, StructField, StringType, DoubleType
from pyspark.sql.functions import avg
import os
import sys


def create_spark_session():
    """Create and return a Spark session."""
    spark = SparkSession.builder \
        .appName("FileStreamingSensor") \
        .master("local[*]") \
        .getOrCreate()
    
    # Set log level to WARN to reduce verbosity
    spark.sparkContext.setLogLevel("WARN")
    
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
    """Main function to run file streaming."""
    
    # Get the data directory path
    data_dir = os.path.join(os.path.dirname(__file__), "..", "data", "sensor_logs")
    
    # Create spark session
    spark = create_spark_session()
    
    # Define schema
    schema = define_schema()
    
    print(f"Starting File Streaming from: {data_dir}")
    print("Watching for new CSV files...")
    
    # Read files as stream
    stream_df = spark.readStream \
        .schema(schema) \
        .option("header", "true") \
        .option("maxFilesPerTrigger", 1) \
        .csv(data_dir)
    
    # Compute average temperature
    avg_temp = stream_df.groupBy().agg(
        avg("temperature").alias("avg_temperature")
    )
    
    # Display results in console with update mode
    query = avg_temp.writeStream \
        .outputMode("complete") \
        .format("console") \
        .option("truncate", False) \
        .option("numRows", 20) \
        .option("checkpointLocation", "/tmp/spark_checkpoints/file_streaming") \
        .start()
    
    print("\nStreaming started. Waiting for data...")
    print("Add CSV files to the data/sensor_logs/ directory to trigger processing.")
    
    # Wait for termination
    query.awaitTermination()


if __name__ == "__main__":
    main()
