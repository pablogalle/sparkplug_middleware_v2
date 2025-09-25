import time
import datetime
from opcua import Client, ua
import paho.mqtt.client as mqtt
from core.sparkplug_b_pb2 import Payload
from opcua.common.subscription import SubHandler
import os
import threading
import traceback
from urllib.parse import urlparse
from typing import Dict, List, Optional

# ----------------------------------------
# Config
# ----------------------------------------
DEFAULT_BROKER = os.environ.get("BROKER", "localhost")
DEFAULT_PORT = int(os.environ.get("PORT", 1883))
DEFAULT_GROUP_ID = os.environ.get("GROUP_ID", "Production")

EXCLUDE_NAMES = {"Root", "Objects", "Server"}  # no forman parte del device path
DEVICE_ANCHORS = ["Production"]               # ramas bajo las que SÍ hay “devices”

DATA_TYPE_MAP = {
    ua.VariantType.Double: 10,
    ua.VariantType.Float: 11,
    ua.VariantType.Int32: 7,
    ua.VariantType.Int64: 8,
    ua.VariantType.Boolean: 12,
    ua.VariantType.String: 13,
    ua.VariantType.DateTime: 16,
    ua.VariantType.Byte: 2,
    ua.VariantType.UInt32: 9,
}

def _map_data_type(ua_variant_type) -> int:
    return DATA_TYPE_MAP.get(ua_variant_type, 0)

def _safe_browse_name(node) -> str:
    try:
        return node.get_browse_name().Name
    except Exception:
        try:
            return node.get_display_name().Text
        except Exception:
            return str(node.nodeid)

def _node_class_name(node) -> str:
    try:
        nclass = node.get_node_class()
        return ua.NodeClass(nclass).name
    except Exception:
        return "Unknown"

def _browse_recursive(client: Client, node, depth: int, max_depth: int) -> Dict:
    item = {
        "nodeId": node.nodeid.to_string(),
        "browseName": _safe_browse_name(node),
        "nodeClass": _node_class_name(node),
        "children": [],
    }
    if depth >= max_depth:
        return item
    try:
        for child in node.get_children():
            item["children"].append(_browse_recursive(client, child, depth + 1, max_depth))
    except Exception:
        pass
    return item


# ----------------------------------------
# Sparkplug converter (EDGE + DEVICES)
# ----------------------------------------
class SparkplugConverter(SubHandler):
    """
    - NBIRTH/NDATA para el EDGE (servidor OPC UA).
    - DBIRTH/DDATA para cada DEVICE (p.ej. Line1, Line2).
    - Browse sin lecturas; suscripción selectiva.
    """

    def __init__(self, server_url: str, broker: str, port: int, group_id: str):
        self.server_url = server_url
        self.broker = broker
        self.port = port
        self.group_id = group_id

        parsed = urlparse(server_url)
        host = (parsed.hostname or "server").replace(".", "-")
        self.edge_node = f"OPCUA_{host}_{parsed.port or 4840}"

        # Clientes
        self.opcua_client: Optional[Client] = None
        self.mqtt_client = mqtt.Client()
        self.mqtt_client.on_connect = self._on_mqtt_connect
        self.mqtt_client.on_disconnect = self._on_mqtt_disconnect

        # Suscripción y manejadores
        self.subscription = None
        self._handles_by_nodeid: Dict[str, int] = {}

        # Devices lógicos: key = "Line1", "Line2", ...
        self.devices: Dict[str, Dict] = {}            # { device: {"seq": int, "birth_sent": bool, "metrics": {nid:meta}} }
        self._node_to_device: Dict[str, str] = {}     # nodeId -> device

        # Estado NBIRTH del EDGE
        self._edge_birth_sent = False

        # Thread loop
        self._running = False
        self._thread: Optional[threading.Thread] = None

    # ---------- MQTT ----------
    def _on_mqtt_connect(self, client, userdata, flags, rc):
        print(f"[MQTT][{self.server_url}] Conectado al broker (rc={rc})")

    def _on_mqtt_disconnect(self, client, userdata, rc):
        print(f"[MQTT][{self.server_url}] Desconectado del broker (rc={rc})")

    # ---------- Lifecycle ----------
    def start(self):
        if self._running:
            return
        def _run():
            try:
                print(f"[{self.server_url}] 🔌 Conectando a OPC UA…")
                self.opcua_client = Client(self.server_url)
                self.opcua_client.connect()
                print(f"[{self.server_url}] ✅ Conectado a OPC UA")

                self.mqtt_client.connect(self.broker, self.port)
                self.mqtt_client.loop_start()
                print(f"[{self.server_url}] 📡 MQTT conectado a {self.broker}:{self.port}")

                if not self._edge_birth_sent:
                    self._publish_edge_nbirth()
                    self._edge_birth_sent = True

                self._running = True
                while self._running:
                    time.sleep(0.5)
            except Exception as e:
                print(f"[{self.server_url}] 🚨 Error en hilo: {e}")
                traceback.print_exc()
            finally:
                self._cleanup()
        self._thread = threading.Thread(target=_run, daemon=True)
        self._thread.start()

    def stop(self):
        self._running = False
        if self._thread:
            self._thread.join(timeout=5)
        self._cleanup()

    def _cleanup(self):
        try:
            if self.subscription is not None:
                try:
                    self.subscription.delete()
                except Exception:
                    pass
                self.subscription = None
                self._handles_by_nodeid.clear()
        finally:
            try:
                if self.opcua_client is not None:
                    self.opcua_client.disconnect()
            except Exception:
                pass
            self.opcua_client = None

            try:
                self.mqtt_client.loop_stop()
                self.mqtt_client.disconnect()
            except Exception:
                pass

            print(f"[{self.server_url}] 🔌 Desconexión completa.")

    def _ensure_connected(self):
        if self.opcua_client is None:
            self.opcua_client = Client(self.server_url)
            self.opcua_client.connect()
        return self.opcua_client

    # ---------- Browse ----------
    def browse(self, max_depth: int = 2) -> Dict:
        tmp = Client(self.server_url)
        tmp.connect()
        try:
            root = tmp.get_root_node()
            objects = root.get_child(["0:Objects"])
            return _browse_recursive(tmp, objects, 0, max_depth)
        finally:
            tmp.disconnect()

    # ---------- Subscriptions ----------
    def subscribe_nodes(self, node_ids: List[str]):
        client = self._ensure_connected()
        if self.subscription is None:
            print(f"[{self.server_url}] ➕ Creando suscripción OPC UA…")
            self.subscription = client.create_subscription(period=500, handler=self)
            print(f"[{self.server_url}] ✅ Suscripción creada")

        for nid in node_ids:
            if nid in self._node_to_device:
                continue
            try:
                node = client.get_node(nid)
                path = self._object_path_names(node)          # p.ej. ['Production', 'Line1']
                device_name = ".".join(path) or "Device"      # 'Production.Line1'
                device_key = device_name                      # el EDGE va en el segmento anterior del topic

                if device_key not in self.devices:
                    self.devices[device_key] = {"seq": 0, "birth_sent": False, "metrics": {}}

                try:
                    vtype = node.get_data_type_as_variant_type()
                except Exception:
                    vtype = None
                dtype = _map_data_type(vtype)
                name = self._safe_name(node)

                self.devices[device_key]["metrics"][nid] = {
                    "name": name,
                    "data_type": dtype,
                    "value": None,
                    "timestamp": None,
                }

                handle = self.subscription.subscribe_data_change(node)
                self._handles_by_nodeid[nid] = handle
                self._node_to_device[nid] = device_key

                print(f"[{self.server_url}] 📥 Suscrito a {name} ({nid}) en device {device_key}")
            except Exception as e:
                print(f"[{self.server_url}] ⚠️ No se pudo suscribir a {nid}: {e}")

        # DBIRTH por cada device nuevo
        for dkey, d in self.devices.items():
            if d["metrics"] and not d["birth_sent"]:
                self._publish_device_birth(dkey)
                d["birth_sent"] = True

    def unsubscribe_nodes(self, node_ids: List[str]):
        if self.subscription is None:
            return
        for nid in node_ids:
            handle = self._handles_by_nodeid.pop(nid, None)
            if handle is None:
                continue
            try:
                self.subscription.unsubscribe(handle)
            except Exception as e:
                print(f"[{self.server_url}] ⚠️ No se pudo desuscribir {nid}: {e}")
            dkey = self._node_to_device.pop(nid, None)
            if dkey and dkey in self.devices:
                self.devices[dkey]["metrics"].pop(nid, None)
        print(f"[{self.server_url}] 🗑️ Desuscrito de {len(node_ids)} nodos")

    # ---------- Sparkplug publish ----------
    def _publish_edge_nbirth(self):
        payload = Payload()
        payload.timestamp = int(time.time() * 1000)
        payload.seq = 0
        m1 = payload.metrics.add()
        m1.name = "server_url"
        m1.datatype = 13
        m1.string_value = self.server_url
        m1.timestamp = int(time.time() * 1000)
        topic = f"spBv1.0/{self.group_id}/NBIRTH/{self.edge_node}"
        self.mqtt_client.publish(topic, payload.SerializeToString())
        print(f"[{self.server_url}] 🧭 EDGE NBIRTH → {topic}")

    def _publish_device_birth(self, device_key: str):
        dev = self.devices.get(device_key)
        if not dev:
            return
        payload = Payload()
        payload.timestamp = int(time.time() * 1000)
        payload.seq = dev["seq"]
        for nid, met in dev["metrics"].items():
            if met.get("value") is None:
                continue
            m = payload.metrics.add()
            m.name = met["name"]
            m.timestamp = int(time.time() * 1000)
            m.datatype = met["data_type"]
            self._set_metric_value(m, met["data_type"], met["value"])
        topic = f"spBv1.0/{self.group_id}/DBIRTH/{self.edge_node}/{device_key}"
        self.mqtt_client.publish(topic, payload.SerializeToString())
        print(f"[{self.server_url}] 📡 DBIRTH → {topic}")

    def _publish_data(self, device_key: str, changed_node_id: Optional[str] = None):
        dev = self.devices.get(device_key)
        if not dev:
            return
        dev["seq"] = (dev["seq"] + 1) % 256
        payload = Payload()
        payload.timestamp = int(time.time() * 1000)
        payload.seq = dev["seq"]
        pairs = ({changed_node_id: dev["metrics"].get(changed_node_id)}
                 if changed_node_id else dev["metrics"])
        for nid, met in pairs.items():
            if not met or met.get("value") is None:
                continue
            m = payload.metrics.add()
            m.name = met["name"]
            m.timestamp = int(time.time() * 1000)
            m.datatype = met["data_type"]
            self._set_metric_value(m, met["data_type"], met["value"])
        topic = f"spBv1.0/{self.group_id}/DDATA/{self.edge_node}/{device_key}"
        self.mqtt_client.publish(topic, payload.SerializeToString())
        print(f"[{self.server_url}] 📡 DDATA → {topic}")

    def _publish_edge_ndata(self, nid: str, node, val):
        payload = Payload()
        payload.timestamp = int(time.time() * 1000)
        payload.seq = 0  # si quieres llevar un seq del edge, guárdalo como self._edge_seq
        m = payload.metrics.add()
        m.name = self._safe_name(node)
        try:
            vtype = node.get_data_type_as_variant_type()
        except Exception:
            vtype = None
        dt = _map_data_type(vtype)
        m.datatype = dt
        self._set_metric_value(m, dt, val)
        m.timestamp = int(time.time() * 1000)
        topic = f"spBv1.0/{self.group_id}/NDATA/{self.edge_node}"
        self.mqtt_client.publish(topic, payload.SerializeToString())
        print(f"[{self.server_url}] 📡 EDGE NDATA → {topic} ({m.name})")

    @staticmethod
    def _set_metric_value(m, dt: int, val):
        if dt == 10:
            m.double_value = float(val)
        elif dt == 11:
            m.float_value = float(val)
        elif dt in (7, 8, 2, 9, 16):
            if dt == 16 and isinstance(val, datetime.datetime):
                m.long_value = int(val.timestamp() * 1000)
            else:
                m.int_value = int(val)
        elif dt == 12:
            m.boolean_value = bool(val)
        elif dt == 13:
            m.string_value = str(val)

    # ---------- OPC UA callbacks ----------
    def datachange_notification(self, node, val, data):
        try:
            nid = node.nodeid.to_string()
            dkey = self._node_to_device.get(nid)
            if not dkey:
                return
            if dkey == "__EDGE__":
                # Publica NDATA del EDGE; puedes empaquetar 1 métrica por mensaje o varias
                self._publish_edge_ndata(nid, node, val)
                return
            met = self.devices[dkey]["metrics"].get(nid)
            if not met:
                return
            met["value"] = val
            met["timestamp"] = datetime.datetime.utcnow().strftime("%Y-%m-%dT%H:%M:%S.%fZ")
            print(f"[{self.server_url}] 🔄 Change ({dkey}): {met['name']} = {val}")
            self._publish_data(dkey, changed_node_id=nid)
        except Exception as e:
            print(f"[{self.server_url}] 🚨 Error en datachange_notification: {e}")
            traceback.print_exc()

    def event_notification(self, event):
        print(f"[{self.server_url}] Evento recibido: {event}")

    def status_change_notification(self, status):
        print(f"[{self.server_url}] Cambio de estado: {status}")

    # ---------- Write API ----------

    def _variant_type_from_string(self, dtype: Optional[str]):
        """
        Convierte un nombre de tipo similar a OPC UA ('Int32', 'Float', 'Boolean', 'String', 'Double', 'UInt16', 'DateTime'...)
        a ua.VariantType. Si no se reconoce devuelve None.
        """
        if not dtype:
            return None
        map_ = {
            "Boolean": ua.VariantType.Boolean,
            "SByte": ua.VariantType.SByte,
            "Byte": ua.VariantType.Byte,
            "Int16": ua.VariantType.Int16,
            "UInt16": ua.VariantType.UInt16,
            "Int32": ua.VariantType.Int32,
            "UInt32": ua.VariantType.UInt32,
            "Int64": ua.VariantType.Int64,
            "UInt64": ua.VariantType.UInt64,
            "Float": ua.VariantType.Float,
            "Double": ua.VariantType.Double,
            "String": ua.VariantType.String,
            "DateTime": ua.VariantType.DateTime,
        }
        return map_.get(dtype)

    def _coerce_to_variant(self, value, vtype: Optional[ua.VariantType]):
        """
        Crea un ua.Variant consistente con vtype. Si vtype es None, deja que python-opcua infiera.
        Maneja DateTime (ISO 8601) y arrays (listas/tuplas).
        """
        if vtype is None:
            # Sin tipo conocido: dejamos que python-opcua infiera.
            return ua.Variant(value)

        if isinstance(value, (list, tuple)):
            return ua.Variant(list(value), vtype)

        # Escalares por tipo:
        if vtype == ua.VariantType.Boolean:
            return ua.Variant(bool(value), vtype)

        if vtype in (ua.VariantType.SByte, ua.VariantType.Int16, ua.VariantType.Int32, ua.VariantType.Int64):
            return ua.Variant(int(value), vtype)

        if vtype in (ua.VariantType.Byte, ua.VariantType.UInt16, ua.VariantType.UInt32, ua.VariantType.UInt64):
            iv = int(value)
            if iv < 0:
                raise ValueError("Valor negativo para tipo sin signo")
            return ua.Variant(iv, vtype)

        if vtype in (ua.VariantType.Float, ua.VariantType.Double):
            return ua.Variant(float(value), vtype)

        if vtype == ua.VariantType.String:
            return ua.Variant(str(value), vtype)

        if vtype == ua.VariantType.DateTime:
            import datetime as dt
            if isinstance(value, dt.datetime):
                return ua.Variant(value, vtype)
            # Acepta ISO 8601: 'YYYY-MM-DDTHH:MM:SS[.fffff][+/-TZ]'
            return ua.Variant(dt.datetime.fromisoformat(str(value)), vtype)

        # fallback
        return ua.Variant(value, vtype)

    def write_value(self, node_id: str, value, dtype: Optional[str] = None) -> bool:
        """
        Escribe 'value' en el nodo 'node_id'.
        - dtype opcional (string) para forzar el tipo: 'Int32','Float','Boolean','String','Double','UInt16','DateTime',...
        - Si dtype es None, intenta leer el tipo del nodo y castea automáticamente.
        """
        client = self._ensure_connected()
        node = client.get_node(node_id)

        # Determinar tipo destino
        forced_vtype = self._variant_type_from_string(dtype)
        if forced_vtype is None:
            try:
                detected = node.get_data_type_as_variant_type()
            except Exception:
                detected = None
            vtype = detected
        else:
            vtype = forced_vtype

        variant = self._coerce_to_variant(value, vtype)

        # Escribir
        status = node.set_value(variant)

        try:
            nid = node.nodeid.to_string()
            for dkey, d in self.devices.items():
                met = d["metrics"].get(nid)
                if met:
                    met["value"] = value
                    met["timestamp"] = datetime.datetime.utcnow().strftime("%Y-%m-%dT%H:%M:%S.%fZ")
                    # Publica solo esta métrica (comentado si prefieres depender del datachange):
                    # self._publish_data(dkey, changed_node_id=nid)
                    break
        except Exception:
            pass

        return True

    def write_by_browsepath(self, starting_node_id: str, path: List[str], value, dtype: Optional[str] = None) -> bool:
        """
        Resuelve un browse path desde 'starting_node_id' (p.ej. 'ns=0;i=85' => Objects) y escribe.
        path: ['Production', 'Line1', 'Setpoint']
        """
        client = self._ensure_connected()
        node = client.get_node(starting_node_id)
        for seg in path:
            children = node.get_children()
            match = None
            for ch in children:
                try:
                    disp = ch.get_display_name().Text
                except Exception:
                    disp = ""
                if disp == seg:
                    match = ch
                    break
            if match is None:
                raise ValueError(f"No se encuentra el segmento '{seg}' bajo '{node.nodeid}'")
            node = match
        return self.write_value(node.nodeid.to_string(), value, dtype)

    def write_batch(self, writes: List[dict]) -> int:
        """
        Escribe en lote.
        writes = [
          {"node_id": "ns=2;s=A", "value": 1, "dtype": "Int32"},
          {"node_id": "ns=2;s=B", "value": True, "dtype": "Boolean"}
        ]
        Devuelve el número de escrituras realizadas.
        """
        count = 0
        for w in writes:
            self.write_value(w["node_id"], w["value"], w.get("dtype"))
            count += 1
        return count



    # ---------- Helpers ----------
    def _slug(self, s: str) -> str:
        return "".join(c if c.isalnum() or c in "-._" else "_" for c in (s or ""))

    def _closest_object_name(self, node) -> str:
        try:
            parent_refs = node.get_references(ua.ObjectIds.HasComponent, ua.BrowseDirection.Inverse)
            if not parent_refs:
                parent_refs = node.get_references(ua.ObjectIds.Organizes, ua.BrowseDirection.Inverse)
            while parent_refs:
                parent = self.opcua_client.get_node(parent_refs[0].NodeId)
                nclass = parent.get_node_class()
                name = self._safe_name(parent)
                if nclass == ua.NodeClass.Object and name not in ("Objects", "Server"):
                    return name
                parent_refs = parent.get_references(ua.ObjectIds.HasComponent, ua.BrowseDirection.Inverse)
                if not parent_refs:
                    parent_refs = parent.get_references(ua.ObjectIds.Organizes, ua.BrowseDirection.Inverse)
        except Exception:
            pass
        return "Device"

    def _safe_name(self, node) -> str:
        try:
            return node.get_browse_name().Name
        except Exception:
            try:
                return node.get_display_name().Text
            except Exception:
                return node.nodeid.to_string()

    def _object_path_names(self, node) -> list[str]:
        names = []
        try:
            current = node
            while True:
                refs = (current.get_references(ua.ObjectIds.HasComponent, ua.BrowseDirection.Inverse)
                        or current.get_references(ua.ObjectIds.Organizes, ua.BrowseDirection.Inverse)
                        or current.get_references(ua.ObjectIds.HasProperty, ua.BrowseDirection.Inverse))
                if not refs:
                    break
                parent = self.opcua_client.get_node(refs[0].NodeId)
                if parent.get_node_class() == ua.NodeClass.Object:
                    name = self._safe_name(parent)
                    if name not in EXCLUDE_NAMES:
                        names.append(self._slug(name))
                current = parent
        except Exception:
            pass
        names.reverse()  # raíz → hijo
        return names

    def _device_path_from(self, node) -> tuple[str|None, bool]:
        """
        Devuelve (device_path_str, is_edge_metric).
        is_edge_metric=True si el nodo no cuelga de ningún 'anchor' y por tanto debe ir como métrica del EDGE.
        """
        path = self._object_path_names(node)             # p.ej. ['Production', 'Line1', 'Sensors']
        # Si empieza por el group, quítalo para no duplicar
        if path and path[0].lower() == (self.group_id or "").lower():
            path = path[1:]
        # ¿Está dentro de alguna “áncla”?
        anchor_idx = None
        for i, seg in enumerate(path):
            if seg in (self._slug(a) for a in DEVICE_ANCHORS):
                anchor_idx = i
                break
        if anchor_idx is None:
            # No está bajo ninguna rama de devices: es métrica del EDGE
            return (None, True)
        # El device será el path a partir del anchor (sin incluirlo si no lo quieres)
        device_parts = path[anchor_idx:]    # ej. ['Production','Line1','Sensors']  ← si quieres omitir 'Production': path[anchor_idx+1:]
        device = ".".join(device_parts) or "Device"
        return (device, False)

# ----------------------------------------
# ServerManager
# ----------------------------------------
class ServerManager:
    def __init__(self, broker: str = DEFAULT_BROKER, port: int = DEFAULT_PORT, group_id: str = DEFAULT_GROUP_ID):
        self.broker = broker
        self.port = port
        self.group_id = group_id
        self._converters: Dict[str, SparkplugConverter] = {}

    def add_server(self, server_url: str) -> bool:
        if server_url in self._converters:
            print(f"[Manager] El servidor {server_url} ya estaba registrado.")
            return False
        conv = SparkplugConverter(server_url, self.broker, self.port, self.group_id)
        conv.start()
        self._converters[server_url] = conv
        print(f"[Manager] Servidor añadido: {server_url}")
        return True

    def remove_server(self, server_url: str) -> bool:
        conv = self._converters.pop(server_url, None)
        if not conv:
            print(f"[Manager] No se encontró servidor {server_url} para eliminar.")
            return False
        conv.stop()
        print(f"[Manager] Servidor eliminado: {server_url}")
        return True

    def list_servers(self) -> List[str]:
        return list(self._converters.keys())

    def browse(self, server_url: str, max_depth: int = 2) -> Dict:
        tmp = SparkplugConverter(server_url, self.broker, self.port, self.group_id)
        try:
            return tmp.browse(max_depth=max_depth)
        finally:
            pass

    def subscribe_nodes(self, server_url: str, node_ids: List[str]):
        conv = self._converters.get(server_url)
        if conv is None:
            self.add_server(server_url)
            conv = self._converters[server_url]
        conv.subscribe_nodes(node_ids)

    def unsubscribe_nodes(self, server_url: str, node_ids: List[str]):
        conv = self._converters.get(server_url)
        if conv is None:
            print(f"[Manager] No hay conversor para {server_url}")
            return
        conv.unsubscribe_nodes(node_ids)
    
    def write_value(self, server_url: str, node_id: str, value, dtype: Optional[str] = None) -> bool:
        conv = self._converters.get(server_url)
        if conv is None:
            # Si el servidor no está levantado aún, lo arrancamos y escribimos
            self.add_server(server_url)
            conv = self._converters[server_url]
        return conv.write_value(node_id, value, dtype)

    def write_by_browsepath(self, server_url: str, starting_node_id: str, path: List[str], value, dtype: Optional[str] = None) -> bool:
        conv = self._converters.get(server_url)
        if conv is None:
            self.add_server(server_url)
            conv = self._converters[server_url]
        return conv.write_by_browsepath(starting_node_id, path, value, dtype)

    def write_batch(self, server_url: str, writes: List[dict]) -> int:
        conv = self._converters.get(server_url)
        if conv is None:
            self.add_server(server_url)
            conv = self._converters[server_url]
        return conv.write_batch(writes)

