import eventlet
eventlet.monkey_patch()

from flask import Flask, render_template
from flask_socketio import SocketIO
import paho.mqtt.client as mqtt
from core.sparkplug_b_pb2 import Payload
import base64

app = Flask(__name__)
socketio = SocketIO(app)

# MQTT config
MQTT_BROKER = "localhost"
MQTT_PORT = 1883
MQTT_TOPIC = "spBv1.0/#"

def decode_payload(payload_bytes):
    payload = Payload()
    payload.ParseFromString(payload_bytes)
    decoded = []
    for metric in payload.metrics:
        name = metric.name
        value = None
        if metric.datatype == 10:
            value = metric.double_value
        elif metric.datatype == 11:
            value = metric.float_value
        elif metric.datatype in [7, 8]:
            value = metric.int_value
        elif metric.datatype == 12:
            value = metric.boolean_value
        elif metric.datatype == 13:
            value = metric.string_value
        elif metric.datatype == 16:
            value = metric.long_value
        decoded.append({"name": name, "value": value})
    return decoded

def on_connect(client, userdata, flags, rc):
    print("Conectado al broker MQTT")
    client.subscribe(MQTT_TOPIC)

def on_message(client, userdata, msg):
    print(f"MQTT: {msg.topic}")
    try:
        decoded = decode_payload(msg.payload)
        socketio.emit("data", {"topic": msg.topic, "metrics": decoded})
    except Exception as e:
        print(f"Error decodificando mensaje: {e}")

mqtt_client = mqtt.Client()
mqtt_client.on_connect = on_connect
mqtt_client.on_message = on_message
mqtt_client.connect(MQTT_BROKER, MQTT_PORT, 60)
mqtt_client.loop_start()

@app.route("/")
def index():
    return render_template("index.html")

if __name__ == "__main__":
    socketio.run(app, host="0.0.0.0", port=5000)
