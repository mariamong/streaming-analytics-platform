"""
Data generator that simulates streaming user activity events.
Sends events to Kafka topic for real-time processing.
"""
import json
import time
import random
import uuid
from datetime import datetime, timedelta
from confluent_kafka import Producer

# Configuration
KAFKA_BOOTSTRAP_SERVERS = 'localhost:9092'
TOPIC_NAME = 'user-events'
EVENTS_PER_SECOND = 10  # Adjustable for testing

# Sample data pools
CONTENT_CATEGORIES = ['Action', 'Comedy', 'Drama', 'Sci-Fi', 'Horror', 'Romance', 'Documentary']
EVENT_TYPES = ['view_start', 'view_end', 'click', 'like', 'share']
USER_IDS = [f'user_{i:04d}' for i in range(1, 1001)]  # 1000 users
CONTENT_IDS = [f'content_{i:04d}' for i in range(1, 501)]  # 500 content items

def generate_event():
    """Generate a single random event."""
    event_id = str(uuid.uuid4())
    user_id = random.choice(USER_IDS)
    content_id = random.choice(CONTENT_IDS)
    content_category = random.choice(CONTENT_CATEGORIES)
    event_type = random.choice(EVENT_TYPES)
    timestamp = datetime.now()
    
    # Duration only for view_end events
    duration = None
    if event_type == 'view_end':
        duration = random.randint(30, 3600)  # 30 seconds to 1 hour
    
    event = {
        'event_id': event_id,
        'user_id': user_id,
        'content_id': content_id,
        'content_category': content_category,
        'event_type': event_type,
        'timestamp': timestamp.isoformat(),
        'duration': duration
    }
    
    return event

def main():
    """Main function to generate and send events to Kafka."""
    print(f"Starting data generator...")
    print(f"Connecting to Kafka at {KAFKA_BOOTSTRAP_SERVERS}")
    print(f"Sending to topic: {TOPIC_NAME}")
    print(f"Rate: {EVENTS_PER_SECOND} events/second")
    print("Press Ctrl+C to stop\n")
    
    try:
        # Configure confluent-kafka producer
        producer_config = {
            'bootstrap.servers': KAFKA_BOOTSTRAP_SERVERS,
        }
        producer = Producer(producer_config)
        
        event_count = 0
        start_time = time.time()
        
        def delivery_callback(err, msg):
            """Callback for message delivery confirmation."""
            nonlocal event_count
            if err is not None:
                print(f"Message delivery failed: {err}")
            else:
                event_count += 1
        
        while True:
            event = generate_event()
            
            # Serialize event to JSON
            event_json = json.dumps(event)
            
            # Send to Kafka (async)
            producer.produce(
                TOPIC_NAME,
                value=event_json.encode('utf-8'),
                callback=delivery_callback
            )
            
            # Poll to trigger delivery callbacks
            producer.poll(0)
            
            # Print progress
            if event_count > 0 and event_count % 100 == 0:
                elapsed = time.time() - start_time
                rate = event_count / elapsed
                print(f"Sent {event_count} events (avg rate: {rate:.1f} events/sec)")
            
            # Control rate
            time.sleep(1.0 / EVENTS_PER_SECOND)
            
    except KeyboardInterrupt:
        print(f"\n\nStopping... Flushing remaining messages...")
        # Flush any remaining messages
        producer.flush()
        print(f"Stopped. Total events sent: {event_count}")
    except Exception as e:
        print(f"Error: {e}")
    finally:
        if 'producer' in locals():
            producer.flush()
            print("Kafka producer closed.")

if __name__ == '__main__':
    main()

