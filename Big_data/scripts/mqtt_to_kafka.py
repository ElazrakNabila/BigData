
import json
import paho.mqtt.client as mqtt
from kafka import KafkaProducer

MQTT_BROKER = "localhost"
MQTT_PORT = 1883
MQTT_TOPIC = "qualite_eau/mesures"

KAFKA_BROKER = "localhost:9092"
KAFKA_TOPIC = "qualite_eau"

producer = KafkaProducer(
    bootstrap_servers=[KAFKA_BROKER],
    value_serializer=lambda data: json.dumps(data).encode("utf-8")
)

def on_connect(client, userdata, flags, reason_code, properties):
    print("Connected to MQTT")
    client.subscribe(MQTT_TOPIC)
    print("Subscribed to:", MQTT_TOPIC)

def on_message(client, userdata, msg):
    try:
        reading = json.loads(msg.payload.decode("utf-8"))
        producer.send(KAFKA_TOPIC, reading)
        producer.flush()
        print("Message forwarded to Kafka:", reading["sensor_id"],
              "| anomaly:", reading["anomaly"])
    except Exception as e:
        print("Error:", e)

client = mqtt.Client(mqtt.CallbackAPIVersion.VERSION2)
client.on_connect = on_connect
client.on_message = on_message

print("Starting MQTT -> Kafka bridge...")
client.connect(MQTT_BROKER, MQTT_PORT)
client.loop_forever()
