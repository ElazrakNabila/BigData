
import pandas as pd
import json
import random
import time

from datetime import datetime
from kafka import KafkaProducer

# Load cleaned dataset
df = pd.read_csv("data/water_potability_clean.csv")
# Connect to Kafka
producer = KafkaProducer(
    bootstrap_servers=["localhost:9092"],
    value_serializer=lambda v: json.dumps(v).encode("utf-8")
)

TOPIC = "qualite_eau"

print("===== KAFKA PRODUCER STARTED =====")

try:
    for i in range(20):

        # Select a random water sample
        sample = df.sample(n=1).iloc[0].copy()

        # Prepare sensor reading
        reading = sample.drop("Potability").to_dict()

        reading["timestamp"] = datetime.now().isoformat()
        reading["sensor_id"] = "SENSOR_01"
        reading["anomaly"] = False

        # Inject artificial anomaly in 20% of readings
        if random.random() < 0.2:
            reading["ph"] = 14.0
            reading["anomaly"] = True

        # Send reading to Kafka
        producer.send(TOPIC, value=reading)

        print(f"Reading {i + 1} sent to Kafka:")
        print(reading)

        time.sleep(2)

    producer.flush()
    print("\n===== ALL MESSAGES SENT SUCCESSFULLY =====")

except Exception as e:
    print("Kafka error:", e)

finally:
    producer.close()
