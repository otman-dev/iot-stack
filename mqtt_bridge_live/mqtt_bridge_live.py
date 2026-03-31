#!/usr/bin/env python3
import paho.mqtt.client as mqtt
from pymongo import MongoClient, ASCENDING
from datetime import datetime
import json
import time
import os

# ========== Environment variables ==========
LOCAL_BROKER = os.getenv("LOCAL_BROKER", "mosquitto")      # default to service name
LOCAL_PORT = 1883

MONGO_URI = os.getenv("MONGO_URI")
DB_NAME = os.getenv("DB_NAME", "farmLabPreview")
COLLECTION_NAME = "sensor_logs"

# === Topics to forward ===
LOCAL_TOPICS = [
    # Sensor Stations
    "farmLab/sensorStations/+/heartbeat",
    "farmLab/sensorStations/+/Log/SensorReadings",

    # Greenhouses
    "farmLab/greenhouses/+/heartbeat",
    "farmLab/greenhouses/+/Log/SensorReadings",

    # PumpStations
    "farmLab/pumpStations/+/heartbeat",
    "farmLab/pumpStations/pumpstation01/heartbeat",   # <-- comma added here

    # Security Systems
    "farmLab/securitySystem/+/Log/rfidAccess",
    "farmLab/securitySystem/+/Log/webAccess",
]

# === Connect to MongoDB ===
mongo_client = MongoClient(MONGO_URI)
db = mongo_client[DB_NAME]
collection = db[COLLECTION_NAME]

# Ensure TTL index exists for 48-hour retention (172800 seconds)
collection.create_index([("timestamp", ASCENDING)], expireAfterSeconds=172800)
print("[MONGO] TTL index set to 48 hours", flush=True)

# === MQTT Callbacks (using VERSION2 API) ===
def on_connect(client, userdata, flags, reason_code, properties=None):
    if reason_code == 0:
        print("[LOCAL] Connected to broker", flush=True)
        for topic in LOCAL_TOPICS:
            client.subscribe(topic)
            print(f"[LOCAL] Subscribed to {topic}", flush=True)
    else:
        print(f"[LOCAL] Connection failed: {reason_code}", flush=True)

def on_message(client, userdata, msg):
    timestamp = datetime.utcnow()
    topic = msg.topic
    try:
        payload = json.loads(msg.payload.decode())
    except Exception:
        payload = msg.payload.decode()

    # Insert into MongoDB
    try:
        collection.insert_one({
            "timestamp": timestamp,
            "topic": topic,
            "payload": payload
        })
        print(f"[BRIDGE] Stored message from {topic} at {timestamp}", flush=True)
    except Exception as e:
        print(f"[MONGO] Insert error for {topic}: {e}", flush=True)

# === MQTT Setup (using VERSION2 to avoid deprecation warnings) ===
local_client = mqtt.Client(
    client_id="public_bridge",
    protocol=mqtt.MQTTv311,
    callback_api_version=mqtt.CallbackAPIVersion.VERSION2
)

local_client.on_connect = on_connect
local_client.on_message = on_message

# === Main Loop ===
while True:
    try:
        local_client.connect(LOCAL_BROKER, LOCAL_PORT, 60)
        local_client.loop_forever()
    except Exception as e:
        print(f"[LOCAL] Error: {e}, retrying in 5s", flush=True)
        time.sleep(5)
