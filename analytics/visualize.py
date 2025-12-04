"""
Simple visualization script for analytics results.
Creates charts to visualize key metrics.

Note: Requires matplotlib and seaborn. Install with:
    pip install matplotlib seaborn
"""
import os
import sys

try:
    import pandas as pd
    import matplotlib.pyplot as plt
    import seaborn as sns
except ImportError as e:
    print("Error: Visualization libraries not installed.")
    print("Install with: pip install matplotlib seaborn")
    print(f"Missing: {e}")
    sys.exit(1)

from pyspark.sql import SparkSession
from pyspark.sql.functions import col, count, avg, desc, hour

# Configuration
PROCESSED_DATA_PATH = 'data/processed/user_events'
OUTPUT_DIR = 'data/visualizations'

def create_spark_session():
    """Create Spark session."""
    spark = SparkSession.builder \
        .appName("Visualization") \
        .getOrCreate()
    
    spark.sparkContext.setLogLevel("WARN")
    return spark

def create_output_dir():
    """Create output directory for visualizations."""
    os.makedirs(OUTPUT_DIR, exist_ok=True)

def plot_trending_categories(spark):
    """Visualize trending content categories."""
    print("Creating trending categories chart...")
    
    df = spark.read.parquet(PROCESSED_DATA_PATH)
    
    trending = df \
        .groupBy("content_category") \
        .agg(count("*").alias("total_events")) \
        .orderBy(desc("total_events")) \
        .toPandas()
    
    plt.figure(figsize=(10, 6))
    sns.barplot(data=trending, x='total_events', y='content_category', palette='viridis')
    plt.title('Trending Content Categories', fontsize=16, fontweight='bold')
    plt.xlabel('Total Events', fontsize=12)
    plt.ylabel('Content Category', fontsize=12)
    plt.tight_layout()
    plt.savefig(f'{OUTPUT_DIR}/trending_categories.png', dpi=300, bbox_inches='tight')
    plt.close()
    print(f"Saved: {OUTPUT_DIR}/trending_categories.png")

def plot_peak_viewing_time(spark):
    """Visualize peak viewing times."""
    print("Creating peak viewing time chart...")
    
    df = spark.read.parquet(PROCESSED_DATA_PATH)
    
    peak_time = df \
        .filter(col("event_type") == "view_start") \
        .groupBy("hour") \
        .agg(count("*").alias("view_starts")) \
        .orderBy("hour") \
        .toPandas()
    
    plt.figure(figsize=(12, 6))
    sns.lineplot(data=peak_time, x='hour', y='view_starts', marker='o', linewidth=2)
    plt.title('Peak Viewing Time by Hour', fontsize=16, fontweight='bold')
    plt.xlabel('Hour of Day', fontsize=12)
    plt.ylabel('View Starts', fontsize=12)
    plt.grid(True, alpha=0.3)
    plt.xticks(range(0, 24))
    plt.tight_layout()
    plt.savefig(f'{OUTPUT_DIR}/peak_viewing_time.png', dpi=300, bbox_inches='tight')
    plt.close()
    print(f"Saved: {OUTPUT_DIR}/peak_viewing_time.png")

def plot_avg_duration_by_category(spark):
    """Visualize average watch duration by category."""
    print("Creating average duration chart...")
    
    df = spark.read.parquet(PROCESSED_DATA_PATH)
    
    avg_duration = df \
        .filter(col("event_type") == "view_end") \
        .filter(col("duration").isNotNull()) \
        .groupBy("content_category") \
        .agg(avg("duration").alias("avg_duration_seconds")) \
        .withColumn("avg_duration_minutes", col("avg_duration_seconds") / 60) \
        .orderBy(desc("avg_duration_seconds")) \
        .toPandas()
    
    plt.figure(figsize=(10, 6))
    sns.barplot(data=avg_duration, x='avg_duration_minutes', y='content_category', palette='coolwarm')
    plt.title('Average Watch Duration by Category', fontsize=16, fontweight='bold')
    plt.xlabel('Average Duration (minutes)', fontsize=12)
    plt.ylabel('Content Category', fontsize=12)
    plt.tight_layout()
    plt.savefig(f'{OUTPUT_DIR}/avg_duration_by_category.png', dpi=300, bbox_inches='tight')
    plt.close()
    print(f"Saved: {OUTPUT_DIR}/avg_duration_by_category.png")

def main():
    """Generate all visualizations."""
    create_output_dir()
    spark = create_spark_session()
    
    try:
        if not os.path.exists(PROCESSED_DATA_PATH):
            print(f"Error: No processed data found at {PROCESSED_DATA_PATH}")
            print("Please run the streaming pipeline first to generate data.")
            return
        
        plot_trending_categories(spark)
        plot_peak_viewing_time(spark)
        plot_avg_duration_by_category(spark)
        
        print("\n" + "=" * 60)
        print("All visualizations created successfully!")
        print(f"Check the '{OUTPUT_DIR}' directory for charts.")
        print("=" * 60)
        
    except Exception as e:
        print(f"Error creating visualizations: {e}")
        raise
    finally:
        spark.stop()

if __name__ == '__main__':
    main()

