# Streaming Analytics Platform

A data engineering project demonstrating real-time data processing capabilities using Kafka, Spark, and modern data engineering practices.

## Project Scope

This project simulates a streaming analytics platform for analyzing user activity on a video streaming service. It demonstrates:

- Real-time data ingestion using Apache Kafka
- Stream processing with Apache Spark Structured Streaming
- **Data modeling** with star schema design
- **Data storage** with partitioned Parquet files (cloud-ready)
- **Business analytics** answering key questions about user behavior

## Business Questions Answered

1. **What are the trending content categories in real-time?**
2. **Which users are most engaged (top viewers)?**
3. **What is the peak viewing time by hour?**
4. **What is the average watch duration by content category?**

## Architecture

```
Data Generator → Kafka → Spark Streaming → Parquet (Partitioned) → Analytics
```

## Tech Stack

- **Python 3.9+** (tested with Python 3.13)
- **Apache Kafka** (for streaming)
- **Apache Spark** (for processing)
- **Parquet** (for storage - Spark has built-in support)
- **Pandas** (for analytics)
- **Matplotlib/Seaborn** ( for visualizations)

## Project Structure

```
.
├── README.md
├── requirements.txt
├── docker-compose.yml          # Kafka setup
├── data_generator/             # Simulates streaming events
│   └── generate_events.py
├── streaming_pipeline/         # Spark processing
│   ├── spark_streaming.py
│   └── schemas.py
├── analytics/                  # Business insights
│   ├── query_data.py
│   └── visualize.py
├── data/                       # Output directory
│   ├── raw/                    # Raw Kafka data
│   └── processed/              # Processed Parquet files
└── notebooks/                  # Jupyter notebooks for exploration
    └── exploration.ipynb
```


### Prerequisites

- Python 3.9+
- Docker and Docker Compose (for Kafka)
- Java 8+ (required for Spark)

### Installation

1. **Clone and setup environment:**
```bash
python -m venv venv
source venv/bin/activate  # On Windows: venv\Scripts\activate
pip install -r requirements.txt
```

**Note for Python 3.13 users:** Some packages may need to be installed separately:
- Visualization (optional): `pip install matplotlib seaborn`
- If you encounter build issues, consider using Python 3.11 or 3.12 for better compatibility

2. **Start Kafka:**
```bash
docker-compose up -d
```

3. **Verify Kafka is running:**
```bash
docker-compose ps
```

### Running the Pipeline

**Terminal 1 - Start data generator:**
```bash
python data_generator/generate_events.py
```

**Terminal 2 - Start Spark streaming:**
```bash
python streaming_pipeline/spark_streaming.py
```

**Note:** On first run, Spark will automatically download the Kafka connector JARs (~50MB). This is a one-time download.

**Terminal 3 - Run analytics:**
```bash
python analytics/query_data.py
python analytics/visualize.py
```

s_dim`: user_id, user_segment, registration_date
  - `content_dim`: content_id, content_category, content_title, release_date

## Key Features Demonstrated

Real-time streaming data processing  
Distributed processing with Spark  
Data modeling (star schema)  
Partitioned storage (by date/category)  
Business-focused analytics  
Scalable architecture (ready for cloud deployment)
