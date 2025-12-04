"""
Spark Structured Streaming pipeline to process real-time events from Kafka.
Implements data transformations, enrichment, and partitioned storage.
"""
import os
from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    col, from_json, window, count, avg, sum as spark_sum,
    hour, date_format, to_timestamp, current_timestamp
)
from pyspark.sql.types import StructType, StringType, IntegerType, TimestampType
import schemas

# Configuration
KAFKA_BOOTSTRAP_SERVERS = 'localhost:9092'
KAFKA_TOPIC = 'user-events'
OUTPUT_PATH = 'data/processed/user_events'
CHECKPOINT_PATH = 'data/checkpoints'

def create_spark_session():
    """Create and configure Spark session."""
    # Include Kafka connector package for Structured Streaming
    spark = SparkSession.builder \
        .appName("StreamingAnalyticsPlatform") \
        .config("spark.sql.adaptive.enabled", "true") \
        .config("spark.sql.adaptive.coalescePartitions.enabled", "true") \
        .config("spark.sql.streaming.checkpointLocation", CHECKPOINT_PATH) \
        .config("spark.jars.packages", "org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.3") \
        .getOrCreate()
    
    spark.sparkContext.setLogLevel("WARN")
    return spark

def process_streaming_data(spark):
    """Main streaming processing function."""
    print("Starting Spark Streaming pipeline...")
    print(f"Reading from Kafka topic: {KAFKA_TOPIC}")
    
    # Read from Kafka
    kafka_df = spark \
        .readStream \
        .format("kafka") \
        .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP_SERVERS) \
        .option("subscribe", KAFKA_TOPIC) \
        .option("startingOffsets", "latest") \
        .load()
    
    # Parse JSON from Kafka value
    event_schema = schemas.EVENT_SCHEMA
    parsed_df = kafka_df.select(
        from_json(col("value").cast("string"), event_schema).alias("data"),
        col("timestamp").alias("kafka_timestamp")
    ).select("data.*", "kafka_timestamp")
    
    # Data transformations and enrichment
    processed_df = parsed_df \
        .withColumn("timestamp", to_timestamp(col("timestamp"))) \
        .withColumn("date", date_format(col("timestamp"), "yyyy-MM-dd")) \
        .withColumn("hour", hour(col("timestamp"))) \
        .filter(col("timestamp").isNotNull())  # Filter out invalid timestamps
    
    # Write to Parquet with partitioning
    query = processed_df \
        .writeStream \
        .outputMode("append") \
        .format("parquet") \
        .option("path", OUTPUT_PATH) \
        .option("checkpointLocation", CHECKPOINT_PATH) \
        .partitionBy("date", "content_category") \
        .trigger(processingTime='10 seconds') \
        .start()
    
    print(f"Streaming started. Writing to: {OUTPUT_PATH}")
    print("Partitioned by: date, content_category")
    print("Press Ctrl+C to stop\n")
    
    return query

def create_aggregations_stream(spark):
    """Create real-time aggregations for analytics."""
    print("Setting up real-time aggregations...")
    
    # Read from Kafka
    kafka_df = spark \
        .readStream \
        .format("kafka") \
        .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP_SERVERS) \
        .option("subscribe", KAFKA_TOPIC) \
        .option("startingOffsets", "latest") \
        .load()
    
    event_schema = schemas.EVENT_SCHEMA
    parsed_df = kafka_df.select(
        from_json(col("value").cast("string"), event_schema).alias("data")
    ).select("data.*")
    
    # Windowed aggregations
    windowed_agg = parsed_df \
        .withColumn("timestamp", to_timestamp(col("timestamp"))) \
        .withWatermark("timestamp", "1 minute") \
        .groupBy(
            window(col("timestamp"), "5 minutes"),
            col("content_category")
        ) \
        .agg(
            count("*").alias("event_count"),
            avg("duration").alias("avg_duration")
        ) \
        .select(
            col("window.start").alias("window_start"),
            col("window.end").alias("window_end"),
            col("content_category"),
            col("event_count"),
            col("avg_duration")
        )
    
    # Write aggregations to console (for demo) or another sink
    agg_query = windowed_agg \
        .writeStream \
        .outputMode("update") \
        .format("console") \
        .option("truncate", "false") \
        .trigger(processingTime='1 minute') \
        .start()
    
    return agg_query

def main():
    """Main execution function."""
    spark = create_spark_session()
    
    try:
        # Start main processing stream
        main_query = process_streaming_data(spark)
        
        # Start aggregations stream (optional)
        # agg_query = create_aggregations_stream(spark)
        
        # Wait for termination
        main_query.awaitTermination()
        # agg_query.awaitTermination()
        
    except KeyboardInterrupt:
        print("\n\nStopping streaming pipeline...")
    except Exception as e:
        print(f"Error in streaming pipeline: {e}")
        raise
    finally:
        spark.stop()
        print("Spark session stopped.")

if __name__ == '__main__':
    main()

