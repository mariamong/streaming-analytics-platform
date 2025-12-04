"""
Data schemas for the streaming pipeline.
Implements star schema design for analytics.
"""
from pyspark.sql.types import (
    StructType, StructField, StringType, 
    IntegerType, TimestampType, DoubleType
)

# Raw event schema (from Kafka)
EVENT_SCHEMA = StructType([
    StructField("event_id", StringType(), False),
    StructField("user_id", StringType(), False),
    StructField("content_id", StringType(), False),
    StructField("content_category", StringType(), True),
    StructField("event_type", StringType(), False),
    StructField("timestamp", TimestampType(), False),
    StructField("duration", IntegerType(), True),  # seconds
])

# Fact table schema (processed events)
FACT_TABLE_SCHEMA = StructType([
    StructField("event_id", StringType(), False),
    StructField("user_id", StringType(), False),
    StructField("content_id", StringType(), False),
    StructField("content_category", StringType(), True),
    StructField("event_type", StringType(), False),
    StructField("timestamp", TimestampType(), False),
    StructField("duration", IntegerType(), True),
    StructField("date", StringType(), False),  # Partition column
    StructField("hour", IntegerType(), False),  # For time-based analytics
])

# Dimension table schemas
USER_DIM_SCHEMA = StructType([
    StructField("user_id", StringType(), False),
    StructField("user_segment", StringType(), True),
    StructField("registration_date", StringType(), True),
])

CONTENT_DIM_SCHEMA = StructType([
    StructField("content_id", StringType(), False),
    StructField("content_category", StringType(), True),
    StructField("content_title", StringType(), True),
    StructField("release_date", StringType(), True),
])

