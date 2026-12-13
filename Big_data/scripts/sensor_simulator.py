
import pandas as pd
import random
import time
import json
from datetime import datetime
import paho.mqtt.client as mqtt

# Charger le dataset nettoye
df = pd.read_csv("data/water_potability_clean.csv")

# Configuration MQTT
MQTT_BROKER = "localhost"
MQTT_PORT = 1883
MQTT_TOPIC = "qualite_eau/mesures"

# Parametres de simulation
NUMBER_OF_READINGS = 20
DELAY = 2

client = mqtt.Client(mqtt.CallbackAPIVersion.VERSION2)
client.connect(MQTT_BROKER, MQTT_PORT)
client.loop_start()

print("===== WATER QUALITY SENSOR SIMULATION =====")

try:
    for i in range(NUMBER_OF_READINGS):

        sample = df.sample(n=1).iloc[0].copy()

        reading = sample.drop("Potability").to_dict()

        # Convertir les valeurs en types Python
        reading = {
            k: (v.item() if hasattr(v, "item") else v)
            for k, v in reading.items()
        }

        reading["timestamp"] = datetime.now().isoformat()
        reading["sensor_id"] = "SENSOR_01"
        reading["anomaly"] = False

        # Injection des anomalies (20%)
        if random.random() < 0.2:
            reading["ph"] = 14.0
            reading["anomaly"] = True

        message = json.dumps(reading)

        client.publish(
            MQTT_TOPIC,
            message,
            qos=1
        ).wait_for_publish()

        print(f"\nReading {i + 1} envoyee vers MQTT")
        print(reading)

        time.sleep(DELAY)

finally:
    client.loop_stop()
    client.disconnect()

print("\n===== SIMULATION FINISHED =====")
