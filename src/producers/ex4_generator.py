import sys
import os
import json
import time
import random
from kafka import KafkaProducer

# --- שורות הקסם לתיקון הייבוא ---
current_dir = os.path.dirname(os.path.abspath(__file__))
parent_dir = os.path.dirname(os.path.dirname(current_dir))
sys.path.append(parent_dir)
# -------------------------------

from src.utils.spark_config import get_spark_session

# קריאה חד פעמית מהספארק
spark = get_spark_session("EX4_Reader")
cars = spark.read.parquet("s3a://spark/data/dims/cars").collect()
spark.stop()

producer = KafkaProducer(
    bootstrap_servers='kafka:9092',
    value_serializer=lambda v: json.dumps(v).encode('utf-8')
)

topic = "sensors-sample"
print(f"Generating data to {topic}...")

try:
    while True:
        current_time = time.strftime("%Y-%m-%d %H:%M:%S")
        for car in cars:
            event = {
                "event_id": str(random.randint(100000, 999999)),
                "event_time": current_time,
                "car_id": car["car_id"],
                "speed": random.randint(0, 200),
                "rpm": random.randint(0, 8000),
                "gear": random.randint(1, 7)
            }
            producer.send(topic, event)
        time.sleep(1)
except KeyboardInterrupt:
    print("Stopped.")