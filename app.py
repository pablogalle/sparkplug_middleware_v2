from flask import Flask, render_template, request, jsonify
from flask_socketio import SocketIO
import paho.mqtt.client as mqtt
from core.sparkplug_b_pb2 import Payload
from middleware import ServerManager
import os
import json
import time
import re
from collections import defaultdict

# ======================================================================================
# Configuración base
# ======================================================================================
app = Flask(__name__)
socketio = SocketIO(app, cors_allowed_origins="*", async_mode="threading")

# Broker MQTT (visualizador y puente UI)
MQTT_BROKER = os.environ.get("MQTT_BROKER", "127.0.0.1")
MQTT_PORT = int(os.environ.get("MQTT_PORT", 1883))
SP_NAMESPACE = "spBv1.0"
SP_WILDCARD = f"{SP_NAMESPACE}/#"

# Iniciamos el gestor OPC UA → Sparkplug (mismo broker/puerto y GROUP_ID)
GROUP_ID = os.environ.get("GROUP_ID", "AUTO")
server_manager = ServerManager(broker=MQTT_BROKER, port=MQTT_PORT, group_id=GROUP_ID)

# ======================================================================================
# Helpers Sparkplug
# ======================================================================================

TOPIC_RE = re.compile(
    r"^spBv1\.0/(?P<group>[^/]+)/(?P<verb>NBIRTH|NDATA|NDEATH|DBIRTH|DDATA|DDEATH|NCMD|DCMD)/(?P<edge>[^/]+)(?:/(?P<device>.+))?$"
)
STATE_RE = re.compile(r"^spBv1\.0/STATE/(?P<host>[^/]+)$")

def parse_topic(topic: str):
    """
    Devuelve un diccionario con group, verb, edge, device si es Sparkplug estándar,
    o {'state_host': <id>} si es STATE.
    """
    m = TOPIC_RE.match(topic)
    if m:
        d = m.groupdict()
        d["type"] = "sparkplug"
        return d
    s = STATE_RE.match(topic)
    if s:
        return {"type": "state", "state_host": s.group("host")}
    return {"type": "other"}

def decode_sp_payload(payload_bytes: bytes):
    """
    Decodifica Payload ProtoBuf de Sparkplug B → lista de métricas {name, value, datatype}.
    """
    payload = Payload()
    payload.ParseFromString(payload_bytes)
    decoded = []
    for metric in payload.metrics:
        name = metric.name or ""
        value = None
        dt = metric.datatype

        if dt == 10:   # Double
            value = metric.double_value
        elif dt == 11: # Float
            value = metric.float_value
        elif dt in (7, 8):  # Int32/Int64
            value = metric.int_value
        elif dt in (2, 9, 16):  # Byte/UInt32/DateTime(long)
            if dt == 16:
                value = metric.long_value
            else:
                value = metric.int_value
        elif dt == 12: # Boolean
            value = metric.boolean_value
        elif dt == 13: # String
            value = metric.string_value
        else:
            # Tipos no mapeados específicamente
            value = None

        decoded.append({"name": name, "value": value, "datatype": dt})
    return decoded

# ======================================================================================
# Cache en memoria de últimos valores para servir por HTTP
# keys: (group, edge, device or None, metric_name) -> {value, ts_ms}
# y estructura jerárquica para /api/hierarchy
# ======================================================================================

last_values = {}  # {(group, edge, device, metric): {"value":..., "ts":...}}
# Para jerarquía: {group: {edge: set(devices)}}
hierarchy = defaultdict(lambda: defaultdict(set))

def update_cache_from_message(parts, metrics):
    """
    Actualiza last_values y hierarchy con un mensaje Sparkplug ya parseado.
    parts: dict con group, verb, edge, device
    metrics: lista de {name, value, datatype}
    """
    group = parts.get("group")
    edge = parts.get("edge")
    device = parts.get("device")  # puede ser None para N* a nivel Edge

    # Mantener jerarquía
    if device:
        hierarchy[group][edge].add(device)
    else:
        # Asegura el edge aunque no tenga devices (NBIRTH, NDATA)
        _ = hierarchy[group][edge]

    ts = int(time.time() * 1000)
    for m in metrics:
        name = m.get("name")
        if not name:
            continue
        key = (group, edge, device or None, name)
        last_values[key] = {"value": m.get("value"), "ts": ts, "datatype": m.get("datatype")}

# ======================================================================================
# MQTT → Socket.IO bridge
# ======================================================================================

def on_mqtt_connect(client, userdata, flags, rc):
    print(f"[app.py] Conectado a MQTT {MQTT_BROKER}:{MQTT_PORT} (rc={rc})")
    client.subscribe(SP_WILDCARD)

def on_mqtt_message(client, userdata, msg):
    topic = msg.topic
    parts = parse_topic(topic)

    # --- STATE (ONLINE/OFFLINE retenido) ---
    if parts.get("type") == "state":
        raw = msg.payload.decode("utf-8", errors="ignore").strip()

        # Soporta JSON opcional (por si algún publisher manda {"status":"ONLINE"})
        status = None
        if raw.startswith("{") and raw.endswith("}"):
            try:
                pj = json.loads(raw)
                status = (pj.get("status") or pj.get("state") or pj.get("value") or "").strip()
            except Exception:
                status = None

        if not status:
            # caso normal: texto plano
            status = (raw or "UNKNOWN").strip()

        status = status.upper()

        event = {
            "kind": "STATE",
            "host": parts["state_host"],
            "status": status,
            "topic": topic,
        }
        socketio.emit("state", event, namespace="/")
        print(f"[MQTT→WS] {topic} :: STATE {status}")
        return

    # Sparkplug Proto (NBIRTH/NDATA/DBIRTH/DDATA/DDEATH/NDEATH)
    if parts.get("type") == "sparkplug":
        # DDEATH/NDEATH llevan payload vacío (por norma general)
        metrics = []
        if msg.payload and parts.get("verb") not in ("NDEATH", "DDEATH"):
            try:
                metrics = decode_sp_payload(msg.payload)
            except Exception as e:
                print(f"[app.py] Error decodificando PB: {e}")

        # Actualiza cache si hay métricas
        if metrics:
            update_cache_from_message(parts, metrics)

        event = {
            "kind": "SP",
            "topic": topic,
            "group": parts.get("group"),
            "verb": parts.get("verb"),
            "edge": parts.get("edge"),
            "device": parts.get("device"),
            "metrics": metrics,
        }
        socketio.emit("data", event, namespace="/")
        print(f"[MQTT→WS] {topic} :: {event['verb']} ({len(metrics)} mtx)")
        return

    # Otros topics (no Sparkplug)
    socketio.emit("other", {"topic": topic, "len": len(msg.payload)}, namespace="/")
    print(f"[MQTT→WS] other {topic}")

mqtt_client = mqtt.Client()
mqtt_client.on_connect = on_mqtt_connect
mqtt_client.on_message = on_mqtt_message
mqtt_client.connect(MQTT_BROKER, MQTT_PORT, 60)
mqtt_client.loop_start()

# ======================================================================================
# Rutas Web (HTML)
# ======================================================================================

@app.route("/")
def index():
    active = server_manager.list_servers()
    return render_template("index.html", active_servers=active)

# ======================================================================================
# API: gestión de servidores OPC UA
# ======================================================================================

@app.route("/api/servers", methods=["GET"])
def list_servers():
    return jsonify({"servers": server_manager.list_servers()})

@app.route("/api/servers", methods=["POST"])
def add_server():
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

# ======================================================================================
# API: lazy browse por nodo (para UI “click → expand”)
# ======================================================================================

@app.route("/api/discover", methods=["GET"])
def api_discover():
    """
    Lazy loading por nodo.
    Query:
      url=<opc.tcp://IP:PUERTO>   (obligatorio)
      nodeId=<ns=...> | root      (opcional; por defecto: root)
    Respuesta:
      { "ok": true, "children": [
          { "name": "...", "nodeId": "ns=2;i=5", "nodeClass": "Variable|Object|...", "hasChildren": true|false, "value": <preview?> },
          ...
        ]
      }
    """
    url = request.args.get("url")
    node_id = request.args.get("nodeId", "root")

    if not url:
        return jsonify({"ok": False, "error": "Falta parámetro 'url'"}), 400

    try:
        result = server_manager.browse_children(url, node_id)
        status = 200 if result.get("ok") else 500
        return jsonify(result), status
    except Exception as e:
        return jsonify({"ok": False, "error": str(e)}), 500

# ======================================================================================
# API: browse / subscribe / unsubscribe
# ======================================================================================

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
      "nodeIds": ["ns=2;i=5", "ns=2;i=6", ...]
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
      "nodeIds": ["ns=2;i=5", "ns=2;i=6", ...]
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

# ======================================================================================
# API: escritura OPC UA
# ======================================================================================

@app.route("/api/write", methods=["POST"])
def opcua_write():
    data = request.get_json()
    if not data or "url" not in data or "nodeId" not in data:
        return jsonify({"error": "Faltan 'url' o 'nodeId'"}), 400
    url = data["url"].strip()
    node_id = data["nodeId"]
    value = data.get("value")
    dtype = data.get("type")
    mode  = data.get("mode")  # 'value' | 'dv-value' | 'dv-status' | 'dv-status-ts' | None

    try:
        server_manager.write_value(url, node_id, value, dtype, mode=mode)  # ⬅️ pasa el modo
        return jsonify({"ok": True, "message": f"Escrito en {node_id} de {url}.", "mode": mode or "auto"})
    except Exception as e:
        return jsonify({"ok": False, "error": str(e)}), 400

@app.route("/api/write-by-path", methods=["POST"])
def opcua_write_by_path():
    """
    Body:
    {
      "url": "opc.tcp://IP:PUERTO",
      "startingNodeId": "ns=0;i=85",
      "path": ["Production","Line1","Setpoint"],
      "value": 12.34,
      "type": "Float"
    }
    """
    data = request.get_json()
    if not data or "url" not in data or "path" not in data:
        return jsonify({"error": "Faltan 'url' o 'path'"}), 400
    url = data["url"].strip()
    starting = data.get("startingNodeId", "ns=0;i=85")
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

# ======================================================================================
# API: jerarquía y últimos valores (para la UI)
# ======================================================================================

@app.route("/api/hierarchy", methods=["GET"])
def api_hierarchy():
    """
    Devuelve:
    {
      "groups": {
        "<group>": {
          "<edge>": ["deviceA","deviceB", ...],
          ...
        },
        ...
      }
    }
    """
    groups = {}
    for g, edges in hierarchy.items():
        groups[g] = {e: sorted(list(devs)) for e, devs in edges.items()}
    return jsonify({"groups": groups})

@app.route("/api/last", methods=["GET"])
def api_last():
    """
    Query params opcionales:
      group=<g>&edge=<e>&device=<d>
    Devuelve últimos valores que cumplan el filtro.
    """
    group = request.args.get("group")
    edge = request.args.get("edge")
    device = request.args.get("device")  # puede ser None
    result = []
    for (g, e, d, metric), val in last_values.items():
        if group and g != group:
            continue
        if edge and e != edge:
            continue
        # si device param existe, comparar; si no, aceptar cualquier (incluyendo None)
        if device is not None:
            if (d or "") != device:
                continue
        result.append({
            "group": g, "edge": e, "device": d, "metric": metric,
            "value": val["value"], "ts": val["ts"], "datatype": val.get("datatype")
        })
    return jsonify({"count": len(result), "items": result})

# ======================================================================================
# API: REBIRTH (NCMD/DCMD) — opcional pero útil para pruebas de spec
# ======================================================================================

@app.route("/api/rebirth", methods=["POST"])
def api_rebirth():
    """
    Dispara un REBIRTH.
    Body:
      {
        "group": "Production",
        "edge": "OPCUA_127-0-0-1_4840",
        "device": "Production.Line1"   # opcional; si no se incluye, REBIRTH de Edge (NCMD)
      }
    """
    data = request.get_json()
    group = data.get("group", GROUP_ID)
    edge = data.get("edge")
    device = data.get("device")

    if not edge:
        return jsonify({"error": "Falta 'edge'"}), 400

    payload = Payload()
    payload.timestamp = int(time.time() * 1000)
    m = payload.metrics.add()
    m.name = "REBIRTH"
    m.datatype = 12  # Boolean
    m.boolean_value = True

    if device:
        topic = f"{SP_NAMESPACE}/{group}/DCMD/{edge}/{device}"
    else:
        topic = f"{SP_NAMESPACE}/{group}/NCMD/{edge}"

    try:
        mqtt_client.publish(topic, payload.SerializeToString(), qos=0, retain=False)
        return jsonify({"ok": True, "topic": topic})
    except Exception as e:
        return jsonify({"ok": False, "error": str(e)}), 500

# ======================================================================================

if __name__ == "__main__":
    # Sugerencia: usar host 0.0.0.0 si lo arrancas en contenedor
    socketio.run(app, host="0.0.0.0", port=5000)
