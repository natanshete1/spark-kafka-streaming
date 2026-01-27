import time
import random
import uuid
from datetime import datetime
from kafka import KafkaProducer
import json

# --- settings ---

KAFKA_SERVER = "course-kafka:9092" 
TOPIC_NAME = "cars"

def get_producer():
    try:
        producer = KafkaProducer(
            bootstrap_servers=[KAFKA_SERVER],
            value_serializer=lambda x: json.dumps(x).encode('utf-8')
        )
        print(f"Connected successfully to Kafka at {KAFKA_SERVER}")
        return producer
    except Exception as e:
        print(f"Error connecting to Kafka: {e}")
        return None

def generate_data():
    producer = get_producer()
    if not producer:
        return

    print("Starting to generate traffic data...")
    
    try:
        while True:
            # יצירת באץ' של נתונים ( 20 רכבים בכל שנייה)
            for _ in range(20):
                event = {
                    "event_id": str(uuid.uuid4()),
                    "event_time": datetime.now().strftime("%Y-%m-%d %H:%M:%S"),
                    "car_id": random.randint(1, 20), # צריך להתאים ל-IDs שיצרנו ב-Setup
                    "speed": random.randint(0, 200),
                    "rpm": random.randint(0, 8000),
                    "gear": random.randint(1, 6)
                }
                
                # שליחה לקפקא
                producer.send(TOPIC_NAME, value=event)
            
            print(f"Sent batch of 20 events to '{TOPIC_NAME}'")
            time.sleep(1) # המתנה של שנייה בין באץ' לבאץ'
            
    except KeyboardInterrupt:
        print("Stopping generator...")
    finally:
        producer.close()

if __name__ == "__main__":
    generate_data()