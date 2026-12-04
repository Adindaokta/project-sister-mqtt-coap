import paho.mqtt.client as mqtt
import json
import time
from logger_utils import init_csv, log_event

log_file = init_csv("mqtt_sub_recv.csv", ["msg_id", "sent_ts", "recv_ts", "e2e_delay", "status"])

def on_connect(client, userdata, flags, rc):
    print(f"[MQTT Subscriber] Terhubung ke broker (rc={rc}), memantau iot/coap_to_mqtt...")
    client.subscribe("iot/coap_to_mqtt")

def on_message(client, userdata, msg):
    recv_ts = time.time()
    try:
        data = json.loads(msg.payload.decode())
        msg_id = data.get("id")
        sent_ts = float(data.get("sent_ts", 0))
        e2e_delay = recv_ts - sent_ts

        print(f"[MQTT Sub] Diterima ID: {msg_id} | E2E Delay: {e2e_delay:.4f}s")
        log_event(log_file, [msg_id, sent_ts, recv_ts, e2e_delay, "VALID"])
    except Exception as e:
        print(f"[MQTT Sub] Error validasi: {e}")

client = mqtt.Client()
client.on_connect = on_connect
client.on_message = on_message
client.connect("127.0.0.1", 1883, 60)
client.loop_forever()