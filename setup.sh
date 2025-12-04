#!/bin/bash

# Setup script for Streaming Analytics Platform

echo "Setting up Streaming Analytics Platform..."
echo ""

# Create virtual environment
echo "Creating virtual environment..."
python3 -m venv venv

# Activate virtual environment
echo "Activating virtual environment..."
source venv/bin/activate

# Install dependencies
echo "Installing Python dependencies..."
pip install --upgrade pip
pip install -r requirements.txt

# Create necessary directories
echo "Creating data directories..."
mkdir -p data/raw
mkdir -p data/processed
mkdir -p data/checkpoints
mkdir -p data/visualizations

# Start Kafka
echo ""
echo "Starting Kafka with Docker Compose..."
docker-compose up -d

# Wait for Kafka to be ready
echo "Waiting for Kafka to be ready..."
sleep 10

# Check Kafka status
echo ""
echo "Checking Kafka status..."
docker-compose ps

echo ""
echo "Setup complete!"
echo ""
echo "Next steps:"
echo "1. Activate virtual environment: source venv/bin/activate"
echo "2. Start data generator: python data_generator/generate_events.py"
echo "3. In another terminal, start Spark streaming: python streaming_pipeline/spark_streaming.py"
echo "4. Run analytics: python analytics/query_data.py"
echo "5. Generate visualizations: python analytics/visualize.py"

