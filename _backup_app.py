import eventlet
eventlet.monkey_patch()

from flask import Flask, render_template, request, jsonify
from flask_socketio import SocketIO
import paho.mqtt.client as mqtt
from core.sparkplug_b_pb2 import Payload
import os
# Importamos nuestro ServerManager desde middleware.py
from _backup_middleware import ServerManager

app = Flask(__name__)
socketio = SocketIO(app, cors_allowed_origins="*", async_mode="eventlet")

# MQTT config para el visualizador
MQTT_BROKER = "127.0.0.1"
MQTT_PORT = 1883
MQTT_TOPIC = "spBv1.0/#"

# Iniciamos el gestor de servidores OPC UA
# Puedes fijar GROUP_ID por variable de entorno o dejar "Production"
GROUP_ID = os.environ.get("GROUP_ID", "Production")
server_manager = ServerManager(broker=MQTT_BROKER, port=MQTT_PORT, group_id=GROUP_ID)


# -------------------------------
# Lógica MQTT → SocketIO
# -------------------------------
def decode_payload(payload_bytes):
    payload = Payload()
    payload.ParseFromString(payload_bytes)
    decoded = []
    for metric in payload.metrics:
        name = metric.name
        value = None

        # Doubles/Floats
        if metric.datatype == 10:
            value = metric.double_value
        elif metric.datatype == 11:
            value = metric.float_value

        # Int32 / Int64
        elif metric.datatype in [7, 8]:
            value = metric.int_value

        # Byte, UInt32 publicados como int_value en el middleware
        elif metric.datatype in [2, 9]:
            value = metric.int_value

        # Boolean / String / DateTime (long_value)
        elif metric.datatype == 12:
            value = metric.boolean_value
        elif metric.datatype == 13:
            value = metric.string_value
        elif metric.datatype == 16:
            value = metric.long_value

        decoded.append({"name": name, "value": value})
    return decoded

def on_connect(client, userdata, flags, rc):
    print("Conectado al broker MQTT (app.py)")
    client.subscribe(MQTT_TOPIC)

def on_message(client, userdata, msg):
    decoded = decode_payload(msg.payload)
    # Log útil para comprobar que estamos recibiendo del broker:
    print(f"[MQTT→WS] {msg.topic} :: {decoded}")
    # Emitir a TODOS los clientes conectados en el namespace raíz
    socketio.emit(
        "data",
        {"topic": msg.topic, "metrics": decoded},
        namespace="/",
    )

mqtt_client = mqtt.Client()
mqtt_client.on_connect = on_connect
mqtt_client.on_message = on_message
mqtt_client.connect(MQTT_BROKER, MQTT_PORT, 60)
mqtt_client.loop_start()


# -------------------------------
# Rutas Web
# -------------------------------
@app.route("/")
def index():
    # Enviamos la lista de servidores activos para mostrarlos en la UI
    active = server_manager.list_servers()
    return render_template("index.html", active_servers=active)


@app.route("/api/servers", methods=["GET"])
def list_servers():
    """
    Devuelve JSON con la lista de servidores OPC UA actualmente activos.
    """
    return jsonify({"servers": server_manager.list_servers()})


@app.route("/api/servers", methods=["POST"])
def add_server():
    """
    Recibe JSON { "url": "opc.tcp://IP:PUERTO" } y añade un nuevo SparkplugConverter en el gestor.
    """
    data = request.get_json()
    if not data or "url" not in data:
        return jsonify({"error": "Falta campo 'url'"}), 400

    url = data["url"].strip()
    try:
        if server_manager.add_server(url):
            return jsonify({"success": f"Servidor {url} agregado."}), 201
        else:
            return jsonify({"error": f"Servidor {url} ya existe."}), 409
    except Exception as e:
        return jsonify({"error": f"No se pudo agregar {url}: {e}"}), 500


@app.route("/api/servers", methods=["DELETE"])
def remove_server():
    """
    Recibe JSON { "url": "opc.tcp://IP:PUERTO" } y detiene/quita ese conversor.
    """
    data = request.get_json()
    if not data or "url" not in data:
        return jsonify({"error": "Falta campo 'url'"}), 400

    url = data["url"].strip()
    try:
        if server_manager.remove_server(url):
            return jsonify({"success": f"Servidor {url} eliminado."}), 200
        else:
            return jsonify({"error": f"Servidor {url} no encontrado."}), 404
    except Exception as e:
        return jsonify({"error": f"No se pudo eliminar {url}: {e}"}), 500


# === Listado (browse) y suscripción a nodos concretos ===

@app.route("/api/browse", methods=["POST"])
def browse_nodes():
    """
    Body:
    {
      "url": "opc.tcp://IP:PUERTO",
      "maxDepth": 2   # opcional
    }
    """
    data = request.get_json()
    if not data or "url" not in data:
        return jsonify({"error": "Falta campo 'url'"}), 400

    url = data["url"].strip()
    max_depth = int(data.get("maxDepth", 2))
    try:
        tree = server_manager.browse(url, max_depth=max_depth)
        return jsonify({"url": url, "tree": tree})
    except Exception as e:
        return jsonify({"error": f"No se pudo explorar {url}: {e}"}), 500


@app.route("/api/subscribe", methods=["POST"])
def subscribe_nodes():
    """
    Body:
    {
      "url": "opc.tcp://IP:PUERTO",
      "nodeIds": ["ns=2;s=...", "..."]
    }
    """
    data = request.get_json()
    if not data or "url" not in data or "nodeIds" not in data:
        return jsonify({"error": "Faltan 'url' o 'nodeIds'"}), 400

    url = data["url"].strip()
    node_ids = data["nodeIds"]
    try:
        server_manager.subscribe_nodes(url, node_ids)
        return jsonify({"success": f"Suscrito a {len(node_ids)} nodos en {url}."})
    except Exception as e:
        return jsonify({"error": f"No se pudo suscribir en {url}: {e}"}), 500


@app.route("/api/unsubscribe", methods=["POST"])
def unsubscribe_nodes():
    """
    Body:
    {
      "url": "opc.tcp://IP:PUERTO",
      "nodeIds": ["ns=2;s=...", "..."]
    }
    """
    data = request.get_json()
    if not data or "url" not in data or "nodeIds" not in data:
        return jsonify({"error": "Faltan 'url' o 'nodeIds'"}), 400

    url = data["url"].strip()
    node_ids = data["nodeIds"]
    try:
        server_manager.unsubscribe_nodes(url, node_ids)
        return jsonify({"success": f"Desuscrito de {len(node_ids)} nodos en {url}."})
    except Exception as e:
        return jsonify({"error": f"No se pudo desuscribir en {url}: {e}"}), 500


# === NUEVO: Escritura OPC UA ===

@app.route("/api/write", methods=["POST"])
def opcua_write():
    """
    Body:
    {
      "url": "opc.tcp://IP:PUERTO",
      "nodeId": "ns=2;s=Machine1.Setpoint",
      "value": 42,
      "type": "Int32"   # opcional: 'Int32','Float','Boolean','String','Double','UInt16','DateTime',...
    }
    """
    data = request.get_json()
    if not data or "url" not in data or "nodeId" not in data:
        return jsonify({"error": "Faltan 'url' o 'nodeId'"}), 400

    url = data["url"].strip()
    node_id = data["nodeId"]
    value = data.get("value")
    dtype = data.get("type")

    try:
        server_manager.write_value(url, node_id, value, dtype)
        return jsonify({"ok": True, "message": f"Escrito en {node_id} de {url}."})
    except Exception as e:
        return jsonify({"ok": False, "error": str(e)}), 400


@app.route("/api/write-by-path", methods=["POST"])
def opcua_write_by_path():
    """
    Body:
    {
      "url": "opc.tcp://IP:PUERTO",
      "startingNodeId": "ns=0;i=85",                 # opcional (Objects por defecto)
      "path": ["Production","Line1","Setpoint"],     # obligatorio
      "value": 12.34,
      "type": "Float"                                # opcional
    }
    """
    data = request.get_json()
    if not data or "url" not in data or "path" not in data:
        return jsonify({"error": "Faltan 'url' o 'path'"}), 400

    url = data["url"].strip()
    starting = data.get("startingNodeId", "ns=0;i=85")  # Objects por defecto
    path = data["path"]
    value = data.get("value")
    dtype = data.get("type")

    try:
        server_manager.write_by_browsepath(url, starting, path, value, dtype)
        return jsonify({"ok": True, "message": f"Escrito por ruta {path} en {url}."})
    except Exception as e:
        return jsonify({"ok": False, "error": str(e)}), 400


@app.route("/api/write-batch", methods=["POST"])
def opcua_write_batch():
    """
    Body:
    {
      "url": "opc.tcp://IP:PUERTO",
      "writes": [
         {"node_id":"ns=2;s=A","value":1,"dtype":"Int32"},
         {"node_id":"ns=2;s=B","value":true,"dtype":"Boolean"}
      ]
    }
    """
    data = request.get_json()
    if not data or "url" not in data or "writes" not in data or not isinstance(data["writes"], list):
        return jsonify({"error": "Faltan 'url' o 'writes'[]"}), 400

    url = data["url"].strip()
    writes = data["writes"]

    try:
        n = server_manager.write_batch(url, writes)
        return jsonify({"ok": True, "count": n})
    except Exception as e:
        return jsonify({"ok": False, "error": str(e)}), 400


# ======================================================

if __name__ == "__main__":
    socketio.run(app, host="0.0.0.0", port=5000)
