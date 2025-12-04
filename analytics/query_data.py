"""
Analytics queries to answer business questions from processed data.
Demonstrates data modeling and business-focused analytics.
"""
import os
from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    col, count, avg, sum as spark_sum, desc, hour,
    when, countDistinct
)

# Configuration
PROCESSED_DATA_PATH = 'data/processed/user_events'

def create_spark_session():
    """Create Spark session for analytics."""
    spark = SparkSession.builder \
        .appName("StreamingAnalytics") \
        .config("spark.sql.adaptive.enabled", "true") \
        .getOrCreate()
    
    spark.sparkContext.setLogLevel("WARN")
    return spark

def load_processed_data(spark):
    """Load processed Parquet data."""
    print(f"Loading data from: {PROCESSED_DATA_PATH}")
    df = spark.read.parquet(PROCESSED_DATA_PATH)
    print(f"Loaded {df.count()} events\n")
    return df

def question_1_trending_categories(df):
    """Q1: What are the trending content categories?"""
    print("=" * 60)
    print("Q1: What are the trending content categories?")
    print("=" * 60)
    
    trending = df \
        .groupBy("content_category") \
        .agg(
            count("*").alias("total_events"),
            countDistinct("user_id").alias("unique_users"),
            countDistinct("content_id").alias("unique_content")
        ) \
        .orderBy(desc("total_events"))
    
    trending.show(truncate=False)
    print()

def question_2_top_users(df):
    """Q2: Which users are most engaged (top viewers)?"""
    print("=" * 60)
    print("Q2: Which users are most engaged (top viewers)?")
    print("=" * 60)
    
    top_users = df \
        .filter(col("event_type") == "view_end") \
        .groupBy("user_id") \
        .agg(
            count("*").alias("total_views"),
            spark_sum("duration").alias("total_watch_time_seconds"),
            countDistinct("content_id").alias("unique_content_watched")
        ) \
        .withColumn("total_watch_time_hours", 
                   col("total_watch_time_seconds") / 3600) \
        .orderBy(desc("total_views")) \
        .limit(10)
    
    top_users.show(truncate=False)
    print()

def question_3_peak_viewing_time(df):
    """Q3: What is the peak viewing time by hour?"""
    print("=" * 60)
    print("Q3: What is the peak viewing time by hour?")
    print("=" * 60)
    
    peak_time = df \
        .filter(col("event_type") == "view_start") \
        .groupBy("hour") \
        .agg(
            count("*").alias("view_starts"),
            countDistinct("user_id").alias("active_users")
        ) \
        .orderBy("hour")
    
    peak_time.show(truncate=False)
    print()

def question_4_avg_duration_by_category(df):
    """Q4: What is the average watch duration by content category?"""
    print("=" * 60)
    print("Q4: What is the average watch duration by content category?")
    print("=" * 60)
    
    avg_duration = df \
        .filter(col("event_type") == "view_end") \
        .filter(col("duration").isNotNull()) \
        .groupBy("content_category") \
        .agg(
            avg("duration").alias("avg_duration_seconds"),
            count("*").alias("total_completions")
        ) \
        .withColumn("avg_duration_minutes", 
                   col("avg_duration_seconds") / 60) \
        .orderBy(desc("avg_duration_seconds"))
    
    avg_duration.show(truncate=False)
    print()

def question_5_engagement_metrics(df):
    """Q5: Overall engagement metrics"""
    print("=" * 60)
    print("Q5: Overall Engagement Metrics")
    print("=" * 60)
    
    metrics = df.agg(
        count("*").alias("total_events"),
        countDistinct("user_id").alias("total_users"),
        countDistinct("content_id").alias("total_content"),
        countDistinct("date").alias("days_analyzed")
    )
    
    view_metrics = df \
        .filter(col("event_type") == "view_end") \
        .agg(
            avg("duration").alias("avg_watch_duration_seconds"),
            spark_sum("duration").alias("total_watch_time_seconds")
        )
    
    print("Overall Metrics:")
    metrics.show(truncate=False)
    print("\nView Metrics:")
    view_metrics.show(truncate=False)
    print()

def main():
    """Run all analytics queries."""
    spark = create_spark_session()
    
    try:
        # Check if data exists
        if not os.path.exists(PROCESSED_DATA_PATH):
            print(f"Error: No processed data found at {PROCESSED_DATA_PATH}")
            print("Please run the streaming pipeline first to generate data.")
            return
        
        # Load data
        df = load_processed_data(spark)
        
        # Run all queries
        question_1_trending_categories(df)
        question_2_top_users(df)
        question_3_peak_viewing_time(df)
        question_4_avg_duration_by_category(df)
        question_5_engagement_metrics(df)
        
        print("=" * 60)
        print("Analytics complete!")
        print("=" * 60)
        
    except Exception as e:
        print(f"Error running analytics: {e}")
        raise
    finally:
        spark.stop()

if __name__ == '__main__':
    main()

