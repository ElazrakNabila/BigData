
import json
from kafka import KafkaConsumer

# Connect to Kafka and subscribe to the topic
consumer = KafkaConsumer(
    "qualite_eau",
    bootstrap_servers=["localhost:9092"],
    auto_offset_reset="earliest",
    enable_auto_commit=True,
    value_deserializer=lambda v: json.loads(v.decode("utf-8"))
)

print("===== KAFKA CONSUMER STARTED =====")

try:
    for message in consumer:
        reading = message.value

        print("\n===== NEW WATER QUALITY READING =====")
        print("Sensor ID:", reading["sensor_id"])
        print("Timestamp:", reading["timestamp"])
        print("pH:", reading["ph"])
        print("Anomaly:", reading["anomaly"])

        if reading["anomaly"]:
            print("WARNING: ANOMALY DETECTED!")

except KeyboardInterrupt:
    print("\nConsumer stopped.")

finally:
    consumer.close()
