#!/usr/bin/env python3
import paho.mqtt.client as mqtt
import threading
import time
import json
import os

# ========== Configuration from environment ==========
LOCAL_BROKER = os.getenv("LOCAL_BROKER", "mosquitto")
LOCAL_PORT = 1883

REMOTE_BROKER = os.getenv("REMOTE_BROKER", "adro.ddns.net")
REMOTE_PORT = 1883
REMOTE_USER = os.getenv("REMOTE_USER", "rasmus")
REMOTE_PASS = os.getenv("REMOTE_PASS", "1843")

BRIDGE_ID = os.getenv("BRIDGE_ID", "rasp_01")

# ========== Topic patterns ==========
LOCAL_TOPICS = [
    "farmLab/sensorStations/+/heartbeat",
    "farmLab/sensorStations/+/Log/SensorReadings",
    "farmLab/securitySystem/+/heartbeat",
    "farmLab/securitySystem/+/Log/rfidAccess",
    "farmLab/securitySystem/+/Log/webAccess",
    "farmLab/pumpStations/+/heartbeat"
]

REMOTE_COMMAND_TOPICS = [
    "farmLab/securitySystem/+/commands",
    "farmLab/pumpStations/+/control",
    "farmLab/pumpStations/+/config"
]

# ========== Rest of the script (same as yours, no changes needed) ==========
processed_messages = {}
MESSAGE_TTL = 5

local_connected = False
remote_connected = False

local_client = mqtt.Client(client_id="pi_bridge_local")
remote_client = mqtt.Client(client_id="pi_bridge_remote")

# ==== Local callbacks ====
def on_local_connect(client, userdata, flags, rc):
    global local_connected
    if rc == 0:
        print("[LOCAL] Connected successfully", flush=True)
        local_connected = True
        for topic in LOCAL_TOPICS:
            client.subscribe(topic)
            print(f"[LOCAL] Subscribed to {topic}", flush=True)
    else:
        print(f"[LOCAL] Connection failed with code {rc}")

def on_local_message(client, userdata, msg):
    if remote_connected:
        message_id = f"{msg.topic}:{msg.payload.decode('utf-8')}"
        current_time = time.time()

        for mid in list(processed_messages.keys()):
            if current_time - processed_messages[mid] > MESSAGE_TTL:
                del processed_messages[mid]

        if message_id in processed_messages:
            print(f"[BRIDGE] Skipping duplicate message: {msg.topic}", flush=True)
            return

        if "/commands" in msg.topic:
            print(f"[BRIDGE] Not forwarding commands topic: {msg.topic}", flush=True)
            return

        try:
            payload = json.loads(msg.payload)
            if payload.get("_from_remote", False):
                print(f"[BRIDGE] Skipping message with _from_remote flag: {msg.topic}", flush=True)
                return
            if payload.get("bridge") == BRIDGE_ID and payload.get("source") == "local":
                if ("heartbeat" in msg.topic or
                    "/Log/webAccess" in msg.topic or
                    "/Log/rfidAccess" in msg.topic or
                    "/Log/SensorReadings" in msg.topic):
                    print(f"[BRIDGE] Forwarding important message: {msg.topic}", flush=True)
                    processed_messages[message_id] = current_time
                    remote_client.publish(msg.topic, msg.payload)
                    return
                else:
                    print(f"[BRIDGE] Skipping non-essential locally sourced message: {msg.topic}", flush=True)
                    return
        except Exception:
            pass

        processed_messages[message_id] = current_time
        print(f"[BRIDGE] Forwarding LOCAL -> REMOTE: {msg.topic}")
        remote_client.publish(msg.topic, msg.payload)

# ==== Remote callbacks ====
def on_remote_connect(client, userdata, flags, rc):
    global remote_connected
    if rc == 0:
        print("[REMOTE] Connected successfully ", flush=True)
        remote_connected = True
        for topic in REMOTE_COMMAND_TOPICS:
            client.subscribe(topic)
            print(f"[REMOTE] Subscribed to {topic}", flush=True)
    else:
        print(f"[REMOTE] Connection failed with code {rc}", flush=True)

def on_remote_message(client, userdata, msg):
    if local_connected:
        message_id = f"{msg.topic}:{msg.payload.decode('utf-8')}"
        current_time = time.time()

        if message_id in processed_messages:
            print(f"[BRIDGE] Skipping duplicate message from remote: {msg.topic}", flush=True)
            return

        processed_messages[message_id] = current_time

        if "/commands" in msg.topic:
            print(f"[BRIDGE] Forwarding command from REMOTE -> LOCAL: {msg.topic}")
            local_client.publish(msg.topic, msg.payload)
            return

        try:
            payload = json.loads(msg.payload)
            if payload.get("_from_remote", False):
                return
            payload["_from_remote"] = True
            modified_payload = json.dumps(payload).encode()
            print(f"[BRIDGE] Forwarding REMOTE -> LOCAL: {msg.topic}", flush=True)
            local_client.publish(msg.topic, modified_payload)
        except Exception:
            print(f"[BRIDGE] Forwarding REMOTE -> LOCAL (raw): {msg.topic}", flush=True)
            local_client.publish(msg.topic, msg.payload)

# Setup
local_client.on_connect = on_local_connect
local_client.on_message = on_local_message

remote_client.username_pw_set(REMOTE_USER, REMOTE_PASS)
remote_client.on_connect = on_remote_connect
remote_client.on_message = on_remote_message

def start_local():
    while True:
        try:
            local_client.connect(LOCAL_BROKER, LOCAL_PORT, 60)
            local_client.loop_forever()
        except Exception as e:
            print(f"[LOCAL] Error: {e}, retry in 5s", flush=True)
            time.sleep(5)

def start_remote():
    while True:
        try:
            remote_client.connect(REMOTE_BROKER, REMOTE_PORT, 60)
            remote_client.loop_forever()
        except Exception as e:
            print(f"[REMOTE] Error: {e}, retry in 5s", flush=True)
            time.sleep(5)

t_local = threading.Thread(target=start_local, daemon=True)
t_remote = threading.Thread(target=start_remote, daemon=True)

t_local.start()
t_remote.start()

try:
    while True:
        time.sleep(1)
except KeyboardInterrupt:
    print("Stopping bridge...", flush=True)
    local_client.disconnect()
    remote_client.disconnect()
