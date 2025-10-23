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

# Mapeo de tipos OPC UA -> Sparkplug datatype (usa enums, no strings)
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

    ua.VariantType.Int16: 7,
    ua.VariantType.UInt16: 9,
    ua.VariantType.SByte: 7,
    ua.VariantType.UInt64: 9,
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
    # 🔎 Navegación “read-only” (no depende de estado del worker)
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

def _browse_children_once(client: Client, node_id: Optional[str], include_value: bool = False) -> List[Dict]:
    if not node_id or node_id == "root":
        node = client.get_root_node().get_child(["0:Objects"])
    else:
        node = client.get_node(node_id)

    out: List[Dict] = []
    try:
        children = node.get_children()
    except Exception:
        children = []

    for ch in children:
        try:
            cls = ch.get_node_class()
            browse = _safe_browse_name(ch)
            nid = ch.nodeid.to_string()

            # hasChildren rápido usando referencias, sin traer toda la lista de hijos
            has_children = False
            try:
                fwd = ua.BrowseDirection.Forward
                refs = (
                    ch.get_references(ua.ObjectIds.HasComponent, fwd)
                    or ch.get_references(ua.ObjectIds.Organizes, fwd)
                    or ch.get_references(ua.ObjectIds.HasProperty, fwd)
                )
                has_children = bool(refs)
            except Exception:
                has_children = False

            entry = {
                "name": browse,
                "nodeId": nid,
                "nodeClass": ua.NodeClass(cls).name if isinstance(cls, int) else cls.name,
                "hasChildren": has_children,
            }

            # Solo si se solicita (por defecto no) adjuntamos un preview de valor
            if include_value and (
                (cls == ua.NodeClass.Variable) or (isinstance(cls, int) and cls == int(ua.NodeClass.Variable))
            ):
                try:
                    v = ch.get_value()
                    entry["value"] = _json_safe(v)
                except Exception:
                    entry["value"] = "<unreadable>"

            out.append(entry)
        except Exception:
            out.append({"error": f"Failed to read child under {node_id or 'Objects'}"})
    return out

def _datatype_is_structure(client: Client, dt_nodeid) -> bool:
    """Sube por HasSubtype(Inverse) hasta la base; True si la base es Structure (ns=0;i=22)."""
    from opcua import ua
    try:
        nid = dt_nodeid
        for _ in range(32):
            s = getattr(nid, 'to_string', lambda: str(nid))()
            if s in ('ns=0;i=22', 'i=22'):
                return True
            node = client.get_node(nid)
            parents = node.get_references(ua.ObjectIds.HasSubtype, ua.BrowseDirection.Inverse) or []
            if not parents:
                return False
            nid = parents[0].NodeId
    except Exception:
        return False
    return False

def _is_structure_datatype_node(client: Client, var_node) -> bool:
    """Detecta Structure de forma robusta (ExtensionObject, i=22, supertipo Structure o Fields en definición)."""
    from opcua import ua
    try:
        # 1) Muchos stacks reportan ExtensionObject para Structures
        try:
            vt = var_node.get_data_type_as_variant_type()
            if vt == ua.VariantType.ExtensionObject:
                return True
        except Exception:
            pass
        # 2) DataType exacto
        try:
            dtid = var_node.get_data_type()
        except Exception:
            dtid = None
        if dtid is not None:
            s = getattr(dtid, 'to_string', lambda: str(dtid))()
            if s in ('ns=0;i=22', 'i=22'):
                return True
            # 3) Subtipos de Structure
            if _datatype_is_structure(client, dtid):
                return True
        # 4) Definition con campos
        try:
            dtd = var_node.get_data_type_definition()
            fields = getattr(dtd, 'Fields', None) or getattr(dtd, 'fields', None)
            if fields is not None:
                return True
        except Exception:
            pass
    except Exception:
        pass
    return False


def _merge_forward_refs(node):
    """Devuelve referencias forward (HasComponent/Organizes/HasProperty) deduplicadas por NodeId."""
    from opcua import ua
    refs = []
    try:
        fwd = ua.BrowseDirection.Forward
        refs += node.get_references(ua.ObjectIds.HasComponent, fwd) or []
        refs += node.get_references(ua.ObjectIds.Organizes, fwd) or []
        refs += node.get_references(ua.ObjectIds.HasProperty, fwd) or []
    except Exception:
        pass
    # Dedup por NodeId
    seen = set()
    out = []
    for r in refs:
        try:
            key = r.NodeId.to_string()
        except Exception:
            key = str(r.NodeId)
        if key in seen:
            continue
        seen.add(key)
        out.append(r)
    return out


def _browse_children_page(client: Client, node_id: Optional[str], include_value: bool, offset: int, limit: int) -> dict:
    virt_path = None
    base_node = None
    if node_id and "::/" in node_id:
        base_id, virt_path = node_id.split("::/", 1)
        base_node = client.get_node(base_id)
    else:
        base_node = client.get_root_node().get_child(["0:Objects"]) if (not node_id or node_id == "root") else client.get_node(node_id)
    # 🔎 Si el nodo tiene hijos reales indexados (alarms[0], etc.), no generar hijos virtuales del array
    try:
        real_children = base_node.get_children()
        real_child_names = []
        for ch in real_children:
            try:
                nm = ch.get_browse_name().Name
                real_child_names.append(nm)
            except Exception:
                continue
        if any("[" in n and "]" in n for n in real_child_names):
            # Ya existen elementos físicos indexados, devolvemos esos sin generar ::/ virtuales
            children = []
            for ch in real_children:
                try:
                    cls = ch.get_node_class()
                    browse = ch.get_browse_name().Name
                    nid = ch.nodeid.to_string()
                    entry = {
                        "name": browse,
                        "nodeId": nid,
                        "nodeClass": ua.NodeClass(cls).name if isinstance(cls, int) else cls.name,
                        "hasChildren": False,
                        "isArray": False,
                    }
                    children.append(entry)
                except Exception:
                    continue
            return {"ok": True, "children": children, "total": len(children), "offset": 0, "limit": len(children), "more": False}
    except Exception:
        pass

    # --- Rama de rutas virtuales (valor ya leído del padre) ---
    if virt_path is not None:
        try:
            root_val = base_node.get_value()
        except Exception:
            root_val = None
        parts = [p for p in virt_path.split('/') if p]
        subval = _get_value_by_path(root_val, parts)
        children = _virtual_children_entries(base_node.nodeid.to_string(), virt_path, subval, [], include_value)
        total = len(children)
        if limit is None or limit <= 0: limit = total
        if offset < 0: offset = 0
        children = children[offset: offset+limit]
        return {"ok": True, "children": children, "total": total, "offset": offset, "limit": limit, "more": False}

    node = base_node
    refs = _merge_forward_refs(node)
    total = len(refs)

    # Si no hay referencias reales, puede ser Variable con Structure o Array
    if not refs:
        try:
            ncls = node.get_node_class()
            is_var = (ncls == ua.NodeClass.Variable) or (isinstance(ncls, int) and ncls == int(ua.NodeClass.Variable))
        except Exception:
            is_var = False

        # ---- VIRTUAL CHILDREN: Structure ----
        if is_var and _is_structure_datatype_node(client, node):
            base = node.nodeid.to_string()
            try: val = node.get_value()
            except Exception: val = None
            fields = _structure_field_names(node)
            children = _virtual_children_entries(base, "", val, fields, include_value)
            total = len(children)
            if limit is None or limit <= 0: limit = total
            if offset < 0: offset = 0
            children = children[offset: offset+limit]
            return {"ok": True, "children": children, "total": total, "offset": offset, "limit": limit, "more": False}

        # ---- VIRTUAL CHILDREN: Array ----
        is_array = False
        try:
            vrank = node.get_value_rank()
            is_array = (vrank is not None and int(vrank) >= 1)
        except Exception:
            is_array = False

        if is_array:
            base = node.nodeid.to_string()

            # (1) Intentar tamaño barato con ArrayDimensions
            try:
                dims = node.get_array_dimensions() or []
            except Exception:
                dims = []
            length = dims[0] if dims else None

            # (2) Si no hay dimensiones, leemos el valor como fallback
            val = None
            if length is None:
                try:
                    val = node.get_value()
                except Exception:
                    val = []
                length = len(val) if isinstance(val, (list, tuple)) else 0

            # Paginación real
            if val is None:
                total = int(length)
                if limit is None or limit <= 0: limit = total
                start = max(0, offset); end = min(total, start+limit)
                children = [{
                    "name": f"[{i}]",
                    "nodeId": f"{base}::/{i}",
                    "nodeClass": "Variable",
                    "hasChildren": False,
                    "isArray": True
                } for i in range(start, end)]
            else:
                children = _virtual_children_entries(base, "", val, [], include_value, offset, limit)
                total = len(val)

            return {"ok": True, "children": children, "total": total, "offset": offset, "limit": limit, "more": False}

    # --- Rama normal con referencias reales ---
    if limit is None or limit <= 0: limit = total
    if offset < 0: offset = 0
    page_refs = refs[offset: offset + limit]
    more = (offset + limit) < total

    children = []
    for r in page_refs:
        try:
            ch = client.get_node(r.NodeId)
            cls = ch.get_node_class()
            browse = _safe_browse_name(ch)
            nid = ch.nodeid.to_string()

            try:
                has_children = bool(_merge_forward_refs(ch))
                if not has_children:
                    kids = ch.get_children(refs=[ua.ObjectIds.HasComponent, ua.ObjectIds.Organizes, ua.ObjectIds.HasProperty])
                    has_children = bool(kids)
            except Exception:
                has_children = False

            # Variable → ¿Structure? ¿Array?
            is_struct = False
            is_array = False
            try:
                is_var = (cls == ua.NodeClass.Variable) or (isinstance(cls, int) and cls == int(ua.NodeClass.Variable))
                if is_var:
                    is_struct = _is_structure_datatype_node(client, ch)
                    if is_struct:
                        has_children = True
                    try:
                        vrank = ch.get_value_rank()
                        is_array = (vrank is not None and int(vrank) >= 1)
                        if is_array:
                            has_children = True
                    except Exception:
                        pass
            except Exception:
                pass

            try:
                vtype = ch.get_data_type_as_variant_type() if (cls == ua.NodeClass.Variable or (isinstance(cls,int) and cls==int(ua.NodeClass.Variable))) else None
            except Exception:
                vtype = None
            try:
                vrank = ch.get_value_rank() if (cls == ua.NodeClass.Variable or (isinstance(cls,int) and cls==int(ua.NodeClass.Variable))) else -1
            except Exception:
                vrank = -1

            entry = {
                "name": browse,
                "nodeId": nid,
                "nodeClass": ua.NodeClass(cls).name if isinstance(cls, int) else cls.name,
                "hasChildren": has_children,
                "dataType": (ua.VariantType(vtype).name if isinstance(vtype, int) else (getattr(vtype,'name',None))) if vtype is not None else None,
                "valueRank": int(vrank) if vrank is not None else -1,
                "isStructure": bool(is_struct),
                "isArray": bool(is_array),
            }

            children.append(entry)
        except Exception:
            children.append({"error": f"Failed to read child under {node_id or 'Objects'}"})
    # --- Si el nodo solicitado ES una Variable array, añadir también índices virtuales ---
    try:
        ncls_self = node.get_node_class()
        is_var_self = (ncls_self == ua.NodeClass.Variable) or (isinstance(ncls_self, int) and ncls_self == int(ua.NodeClass.Variable))
    except Exception:
        is_var_self = False

    if is_var_self:
        try:
            vrank_self = node.get_value_rank()
            is_array_self = (vrank_self is not None and int(vrank_self) >= 1)
        except Exception:
            is_array_self = False

        if is_array_self:
            base = node.nodeid.to_string()

            # (1) Intentar tamaño con ArrayDimensions (barato)
            try:
                dims = node.get_array_dimensions() or []
            except Exception:
                dims = []
            length = dims[0] if dims else None

            # (2) Si no hay dimensiones, leer el valor (fallback)
            val = None
            if length is None:
                try:
                    val = node.get_value()
                except Exception:
                    val = []
                length = len(val) if isinstance(val, (list, tuple)) else 0

            # Añadir entradas virtuales detrás de las propiedades reales
            if val is None:
                for i in range(int(length)):
                    children.append({
                        "name": f"[{i}]",
                        "nodeId": f"{base}::/{i}",
                        "nodeClass": "Variable",
                        "hasChildren": False,
                        "isArray": True
                    })
            else:
                children.extend(_virtual_children_entries(base, "", val, [], include_value))

            # Como combinamos listas, recalculamos total y desactivamos 'more' para no paginar raro
            total = len(children)
            more = False

    return {"ok": True, "children": children, "total": total, "offset": offset, "limit": limit, "more": more}

# --- Helpers para rutas/niños virtuales (Structure + Array) ---

def _get_value_by_path(root_val, parts):
    """
    Navega dentro de un valor (list/tuple/dict/obj) siguiendo 'parts' (p.ej. ['Celula','Status'] o ['42'])
    y devuelve el subvalor.
    """
    v = root_val
    for p in parts:
        if v is None:
            return None
        # Array: índice numérico
        if isinstance(v, (list, tuple)):
            try:
                i = int(p)
            except Exception:
                return None
            if i < 0 or i >= len(v):
                return None
            v = v[i]
            continue
        # Dict con clave
        if isinstance(v, dict):
            v = v.get(p)
            continue
        # Objeto con atributo
        try:
            v = getattr(v, p)
        except Exception:
            # Si el atributo no existe, intentamos dict-like
            try:
                v = v[p]
            except Exception:
                return None
    return v


def _structure_field_names(var_node):
    """
    Intenta obtener la lista de campos de un DataType 'Structure' a partir de la definición.
    Si no se logra, devuelve [] para que se usen claves/attrs dinámicos al renderizar.
    """
    try:
        dtd = var_node.get_data_type_definition()
        fields = getattr(dtd, 'Fields', None) or getattr(dtd, 'fields', None)
        out = []
        if fields:
            for f in fields:
                name = getattr(f, 'Name', None) or getattr(f, 'name', None)
                if name:
                    out.append(name)
        return out
    except Exception:
        return []


def _virtual_children_entries(base_nodeid: str, virt_path: str, value, fields, include_value: bool,
                              offset: int = 0, limit: int = None):
    def make_child_nid(seg: str) -> str:
        prefix = f"{virt_path}/" if virt_path else ""
        return f"{base_nodeid}::/{prefix}{seg}"

    items = []

    # Arrays
    if isinstance(value, (list, tuple)):
        total = len(value)
        if limit is None or limit <= 0: limit = total
        start = max(0, offset)
        end = min(total, start + limit)
        for i in range(start, end):
            elem = value[i]
            nid = make_child_nid(str(i))
            has_kids = isinstance(elem, (list, tuple, dict))
            entry = {
                "name": f"[{i}]",
                "nodeId": nid,
                "nodeClass": "Variable",
                "hasChildren": has_kids,
                "isArray": True,
            }
            # ¡OJO!: para listas grandes es caro mandar valores aquí.
            # Por defecto include_value=False en browse; se leerá al abrir el índice.
            if include_value and not has_kids:
                entry["value"] = _json_safe(elem)
            items.append(entry)
        return items


    # 2) Structures por definición conocida (fields)
    if fields:
        for fname in fields:
            sub = None
            try:
                if isinstance(value, dict):
                    sub = value.get(fname)
                else:
                    sub = getattr(value, fname, None)
            except Exception:
                sub = None
            nid = make_child_nid(fname)
            has_kids = isinstance(sub, (list, tuple, dict))
            entry = {
                "name": fname,
                "nodeId": nid,
                "nodeClass": "Variable",
                "hasChildren": has_kids,
                "isStructure": True,
            }
            if include_value and not has_kids:
                entry["value"] = _json_safe(sub)
            items.append(entry)
        return items

    # 3) Structure sin definición: intentamos dict/attrs
    if isinstance(value, dict):
        for k, sub in value.items():
            nid = make_child_nid(str(k))
            has_kids = isinstance(sub, (list, tuple, dict))
            entry = {
                "name": str(k),
                "nodeId": nid,
                "nodeClass": "Variable",
                "hasChildren": has_kids,
                "isStructure": True,
            }
            if include_value and not has_kids:
                entry["value"] = _json_safe(sub)
            items.append(entry)
        return items

    # 4) Fallback: sin hijos virtuales
    return items



# --- Helpers JSON-safe ---
def _json_safe(val, depth=0):
    """
    Convierte 'val' a algo serializable por JSON.
    - Primitivos: tal cual
    - datetime/date: ISO 8601
    - bytes: repr corta
    - listas/tuplas: recursivo (limitando profundidad)
    - objetos OPC UA / otros: str(val)
    """
    import datetime as dt

    if val is None or isinstance(val, (bool, int, float, str)):
        return val

    if isinstance(val, (dt.datetime, dt.date, dt.time)):
        try:
            return val.isoformat()
        except Exception:
            return str(val)

    if isinstance(val, bytes):
        try:
            # evita payloads largos; podrías usar base64 si prefieres
            return f"<bytes {len(val)}>"
        except Exception:
            return "<bytes>"

    if isinstance(val, (list, tuple)):
        if depth > 2:  # corta anidación profunda
            return f"<list len={len(val)}>"
        return [_json_safe(x, depth + 1) for x in val]

    # Cualquier otro tipo (p. ej. ServerStatusDataType, LocalizedText, ExtensionObject…)
    try:
        s = str(val)
        # Acorta strings gigantes
        return s if len(s) <= 500 else (s[:500] + "…")
    except Exception:
        return "<unserializable>"

# --- Helpers para rutas/niños virtuales (Structure + Array) ---

def _get_value_by_path(root_val, parts):
    """
    Navega dentro de un valor (list/tuple/dict/obj) siguiendo 'parts' (p.ej. ['3'] o ['Celula','Status'])
    y devuelve el subvalor.
    """
    v = root_val
    for p in parts:
        if v is None:
            return None
        # Array: índice numérico
        if isinstance(v, (list, tuple)):
            try:
                i = int(p)
            except Exception:
                return None
            if i < 0 or i >= len(v):
                return None
            v = v[i]
            continue
        # Dict con clave
        if isinstance(v, dict):
            v = v.get(p)
            continue
        # Objeto con atributo
        try:
            v = getattr(v, p)
        except Exception:
            try:
                v = v[p]
            except Exception:
                return None
    return v


def _structure_field_names(var_node):
    """
    Intenta obtener la lista de campos de un DataType 'Structure' a partir de la definición.
    Si no se logra, devuelve [] para que se usen claves/attrs dinámicos al renderizar.
    """
    try:
        dtd = var_node.get_data_type_definition()
        fields = getattr(dtd, 'Fields', None) or getattr(dtd, 'fields', None)
        out = []
        if fields:
            for f in fields:
                name = getattr(f, 'Name', None) or getattr(f, 'name', None)
                if name:
                    out.append(name)
        return out
    except Exception:
        return []


def _virtual_children_entries(base_nodeid: str, virt_path: str, value, fields, include_value: bool,
                              offset: int = 0, limit: int = None):
    """
    Genera entradas 'children' virtuales para arrays y structures.
    """
    def make_child_nid(seg: str) -> str:
        prefix = f"{virt_path}/" if virt_path else ""
        return f"{base_nodeid}::/{prefix}{seg}"

    items = []

    # 1) Arrays
    if isinstance(value, (list, tuple)):
        total = len(value)
        if limit is None or limit <= 0: limit = total
        start = max(0, offset)
        end = min(total, start + limit)
        for i in range(start, end):
            elem = value[i]
            nid = make_child_nid(str(i))
            has_kids = isinstance(elem, (list, tuple, dict))
            entry = {
                "name": f"[{i}]",
                "nodeId": nid,
                "nodeClass": "Variable",
                "hasChildren": has_kids,
                "isArray": True,
            }
            if include_value and not has_kids:
                entry["value"] = _json_safe(elem)
            items.append(entry)
        return items

    # 2) Structure con fields conocidos
    if fields:
        for fname in fields:
            sub = None
            try:
                if isinstance(value, dict):
                    sub = value.get(fname)
                else:
                    sub = getattr(value, fname, None)
            except Exception:
                sub = None
            nid = make_child_nid(fname)
            has_kids = isinstance(sub, (list, tuple, dict))
            entry = {
                "name": fname,
                "nodeId": nid,
                "nodeClass": "Variable",
                "hasChildren": has_kids,
                "isStructure": True,
            }
            if include_value and not has_kids:
                entry["value"] = _json_safe(sub)
            items.append(entry)
        return items

    # 3) Structure sin definición: intentar dict
    if isinstance(value, dict):
        for k, sub in value.items():
            nid = make_child_nid(str(k))
            has_kids = isinstance(sub, (list, tuple, dict))
            entry = {
                "name": str(k),
                "nodeId": nid,
                "nodeClass": "Variable",
                "hasChildren": has_kids,
                "isStructure": True,
            }
            if include_value and not has_kids:
                entry["value"] = _json_safe(sub)
            items.append(entry)
        return items

    # 4) Fallback: sin hijos
    return items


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
        self._write_pref = 'value'  # 'value' | 'dv-value' | 'dv-status' | 'dv-status-ts'

        parsed = urlparse(server_url)
        host = (parsed.hostname or "server").replace(".", "-")
        self.edge_node = f"OPCUA_{host}_{parsed.port or 4840}"

        # 🔐 Estado de conexión OPC UA y sincronización
        self._conn_lock = threading.RLock()
        self._client: Optional[Client] = None    # Cliente OPC UA activo
        self._sub = None                         # Suscripción OPC UA activa
        self._connected = False                  # Bandera de sesión establecida

        # 📡 MQTT (se conecta 1 vez y mantiene loop)
        self.mqtt_client = mqtt.Client()
        self.mqtt_client.on_connect = self._on_mqtt_connect
        self.mqtt_client.on_disconnect = self._on_mqtt_disconnect
        self._mqtt_ready = False

        # Suscripción y manejadores
        self._handles_by_nodeid: Dict[str, int] = {}

        # Devices lógicos: key = "Line1", "Line2", ...
        # { device: {"seq": int, "birth_sent": bool, "metrics": {nid:meta}} }
        self.devices: Dict[str, Dict] = {}
        self._node_to_device: Dict[str, str] = {}     # nodeId -> device

        # Estado NBIRTH del EDGE
        self._edge_birth_sent = False

        # 🔁 Control del hilo
        self._running = False
        self._thread: Optional[threading.Thread] = None

    # --- Helper: construir DataValue opcionalmente con status/ts ---
    def _make_datavalue(self, variant, with_status=False, with_timestamp=False):
        from opcua import ua
        dv = ua.DataValue(variant)
        if with_status:
            dv.StatusCode = ua.StatusCode(ua.StatusCodes.Good)
        if with_timestamp:
            import datetime as dt
            # Normalmente el servidor ignora/valida; usamos SourceTimestamp
            dv.SourceTimestamp = dt.datetime.utcnow()
            # (No solemos setear ServerTimestamp; el server lo pone)
        return dv

    # ---------- MQTT ----------
    def _on_mqtt_connect(self, client, userdata, flags, rc):
        print(f"[MQTT][{self.server_url}] Conectado al broker (rc={rc})")

    def _on_mqtt_disconnect(self, client, userdata, rc):
        print(f"[MQTT][{self.server_url}] Desconectado del broker (rc={rc})")

    # ---------- Helpers de conexión ----------

    def _new_client(self) -> Client:
        """
        🆕 Crea SIEMPRE un cliente OPC UA limpio para cada (re)conexión.
        Evita reciclar instancias que hayan fallado (bug típico: 'No future object...').
        """
        c = Client(self.server_url, timeout=4000)  # ⏱️ Timeout algo más alto si el server tarda en responder
        c.application_uri = f"urn:sparkplug:client:{self.edge_node}"
        return c

    def _ensure_mqtt_connected(self):
        """
        📡 Conecta MQTT una sola vez y arranca el loop. Idempotente.
        """
        if self._mqtt_ready:
            return
        self.mqtt_client.connect(self.broker, self.port)
        self.mqtt_client.loop_start()
        print(f"[{self.server_url}] 📡 MQTT conectado a {self.broker}:{self.port}")
        self._mqtt_ready = True

    def _safe_connect_and_subscribe(self):
        """
        🔌 Hace la conexión a OPC UA y (re)crea la suscripción de forma atómica.
        - Protegido por lock para impedir handshakes en paralelo.
        - Re-suscribe todas las variables registradas.
        - Re-emite DBIRTH tras reconexión.
        """
        with self._conn_lock:
            if self._connected:
                return  # Ya conectado: no lances otro handshake

            # 1) Cliente nuevo + connect()
            self._client = self._new_client()
            self._client.connect()
            self._connected = True
            print(f"[{self.server_url}] ✅ Conectado a OPC UA")

            # 2) NBIRTH del nodo (si no se envió) + NDATA estado up
            if not self._edge_birth_sent:
                self._publish_edge_nbirth()      # 🧭 EDGE NBIRTH
                self._edge_birth_sent = True
            self._publish_node_ndata(opcua_connected=True)  # 🩺 Estado up

            # 3) Suscripción y re-suscripción de variables conocidas
            self._sub = self._client.create_subscription(500, self)
            print(f"[{self.server_url}] ➕ Suscripción creada")

            for device_name, dev in self.devices.items():
                for nodeid, meta in dev.get("metrics", {}).items():
                    try:
                        node = self._client.get_node(nodeid)
                        handle = self._sub.subscribe_data_change(node)
                        self._handles_by_nodeid[nodeid] = handle
                        print(f"[{self.server_url}] 📥 Resuscrito a {meta.get('name', nodeid)} en device {device_name}")
                    except Exception:
                        traceback.print_exc()

            # 4) DBIRTH tras reconexión (garantiza estado consistente en Sparkplug)
            self._publish_all_device_births()

    def _safe_cleanup(self):
        """
        🧹 Limpia de forma segura los recursos OPC UA y publica NDATA down.
        """
        with self._conn_lock:
            try:
                if self._sub:
                    self._sub.delete()
            except Exception:
                pass
            try:
                if self._client:
                    self._client.disconnect()
            except Exception:
                pass

            self._sub = None
            self._client = None
            self._handles_by_nodeid.clear()

            if self._connected:
                self._connected = False
                self._publish_node_ndata(opcua_connected=False)

    # ---------- Lifecycle ----------
    def start(self):
        if self._running:
            return

        def _run():
            """
            🧠 Hilo principal del servidor:
            - Conecta MQTT (una sola vez).
            - Mantiene la conexión OPC UA con backoff exponencial.
            - Evita reconexiones paralelas (todas las ops van bajo lock).
            """
            self._running = True
            backoff = 1  # ⏳ 1s → 2s → 4s … máx 30s

            # 1) MQTT una vez (antes de gestionar OPC UA)
            try:
                self._ensure_mqtt_connected()
            except Exception as e:
                print(f"[{self.server_url}] 🚨 Error conectando MQTT: {e}")
                traceback.print_exc()

            # 2) Bucle de vida
            while self._running:
                try:
                    # 🔐 Conecta y suscribe SOLO si no está conectado
                    self._safe_connect_and_subscribe()

                    # 💤 Idle ligero (los callbacks disparan DDATA)
                    time.sleep(1)

                    # ✅ Si ha ido bien, resetea backoff
                    backoff = 1

                except Exception as e:
                    print(f"[{self.server_url}] ⚠️ Loop error: {e}")
                    traceback.print_exc()

                    # 🧹 Limpieza segura + NDATA down
                    self._safe_cleanup()

                    # ⏳ Backoff para no martillear el server
                    time.sleep(backoff)
                    backoff = min(backoff * 2, 30)

            # 3) Salida ordenada
            self._safe_cleanup()

        self._thread = threading.Thread(target=_run, daemon=True)
        self._thread.start()

    def stop(self):
        self._running = False
        if self._thread:
            self._thread.join(timeout=5)
        # 🧹 Limpia OPC UA y apaga MQTT
        self._safe_cleanup()
        try:
            if self._mqtt_ready:
                self.mqtt_client.loop_stop()
                self.mqtt_client.disconnect()
        except Exception:
            pass
        print(f"[{self.server_url}] 🔌 Desconexión completa.")

    # ---------- Browse (independiente del worker) ----------
    def browse(self, max_depth: int = 2) -> Dict:
        tmp = Client(self.server_url)
        tmp.connect()
        try:
            root = tmp.get_root_node()
            objects = root.get_child(["0:Objects"])
            return _browse_recursive(tmp, objects, 0, max_depth)
        finally:
            tmp.disconnect()
    def browse_children(self, node_id: Optional[str] = None, include_value: bool = False) -> Dict:
        tmp = Client(self.server_url)
        tmp.connect()
        try:
            return {"ok": True, "children": _browse_children_once(tmp, node_id, include_value=include_value)}
        except Exception as e:
            return {"ok": False, "error": str(e)}
        finally:
            tmp.disconnect()

    # ---------- Subscriptions ----------
    def subscribe_nodes(self, node_ids: List[str]):
        """
        Se asegura de estar conectado y con suscripción creada, añade MonitoredItems
        y publica DBIRTH por cada device nuevo.
        """
        # Asegura conexión y suscripción
        self._safe_connect_and_subscribe()

        with self._conn_lock:
            for nid in node_ids:
                if nid in self._node_to_device:
                    continue
                try:
                    node = self._client.get_node(nid)

                    # Calcula path lógico del device
                    path = self._object_path_names(node)          # p.ej. ['Production', 'Line1']
                    device_name = ".".join(path) or "Device"      # 'Production.Line1'
                    device_key = device_name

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

                    handle = self._sub.subscribe_data_change(node)
                    self._handles_by_nodeid[nid] = handle
                    self._node_to_device[nid] = device_key

                    print(f"[{self.server_url}] 📥 Suscrito a {name} ({nid}) en device {device_key}")
                except Exception as e:
                    print(f"[{self.server_url}] ⚠️ No se pudo suscribir a {nid}: {e}")

            # DBIRTH por cada device nuevo (una sola vez)
            for dkey, d in self.devices.items():
                if d["metrics"] and not d["birth_sent"]:
                    self._publish_device_birth(dkey)
                    d["birth_sent"] = True

    def unsubscribe_nodes(self, node_ids: List[str]):
        with self._conn_lock:
            if not self._sub:
                return
            for nid in node_ids:
                handle = self._handles_by_nodeid.pop(nid, None)
                if handle is None:
                    continue
                try:
                    self._sub.unsubscribe(handle)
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

    def _publish_node_ndata(self, opcua_connected: bool):
        """
        🩺 NDATA simple del nodo con 'opcua_connected' (True/False).
        """
        payload = Payload()
        payload.timestamp = int(time.time() * 1000)
        payload.seq = 0
        m = payload.metrics.add()
        m.name = "opcua_connected"
        m.datatype = 12  # Boolean
        m.boolean_value = bool(opcua_connected)
        m.timestamp = int(time.time() * 1000)
        topic = f"spBv1.0/{self.group_id}/NDATA/{self.edge_node}"
        self.mqtt_client.publish(topic, payload.SerializeToString())
        print(f"[{self.server_url}] 📡 EDGE NDATA (opcua_connected={opcua_connected}) → {topic}")

    def _publish_all_device_births(self):
        """
        Re-emite DBIRTH de todos los devices que tengan métricas.
        (Útil tras reconexión para re-hidratar estado en consumidores Sparkplug.)
        """
        for dkey, d in self.devices.items():
            if d.get("metrics"):
                self._publish_device_birth(dkey)
                d["birth_sent"] = True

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
        # ⚙️ NDATA con una métrica arbitraria del EDGE (si decides publicar cosas del nodo)
        payload = Payload()
        payload.timestamp = int(time.time() * 1000)
        payload.seq = 0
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
                # Publica NDATA del EDGE (si decides enganchar métricas del nodo)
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
            return ua.Variant(value)

        if isinstance(value, (list, tuple)):
            return ua.Variant(list(value), vtype)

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
            return ua.Variant(dt.datetime.fromisoformat(str(value)), vtype)

        return ua.Variant(value, vtype)

    def write_value(self, node_id: str, value, dtype: Optional[str] = None, mode: Optional[str] = None) -> bool:
        self._safe_connect_and_subscribe()
        with self._conn_lock:
            node = self._client.get_node(node_id)

            # (Best-effort) acceso escritura
            try:
                acc = node.get_access_level()
                if not bool(int(acc) & ua.AccessLevel.CurrentWrite):
                    raise PermissionError("La variable no es writable (AccessLevel no incluye CurrentWrite).")
            except Exception:
                pass

            # 1) Tipo declarado por UI (opcional) y tipo detectado en servidor
            forced_vtype = self._variant_type_from_string(dtype)
            try:
                detected_vtype = node.get_data_type_as_variant_type()
            except Exception:
                detected_vtype = None

            # 2) Construye variant desde el tipo “mejor” disponible
            def make_variant(vtype):
                return self._coerce_to_variant(value, vtype)

            # 3) Estrategias en orden (modo preferente + value → dv-*)
            strategies = []
            pref = mode or self._write_pref
            if pref: strategies.append(pref)
            for s in ('value', 'dv-value', 'dv-status', 'dv-status-ts'):
                if s not in strategies:
                    strategies.append(s)

            last_err = None

            # 4) Dos rondas: primero con vtype forzado (si vino), luego con detectado
            vtype_rounds = [forced_vtype] if forced_vtype is not None else []
            if detected_vtype not in vtype_rounds:
                vtype_rounds.append(detected_vtype)

            for vtype in vtype_rounds:
                variant = make_variant(vtype)
                for s in strategies:
                    try:
                        print(f"[{self.server_url}] ✍️ write_value vtype={vtype} mode={s} → {node_id}")
                        if s == 'value':
                            node.write_value(variant)  # SOLO Value
                        elif s == 'dv-value':
                            dv = ua.DataValue(variant)
                            node.set_value(dv)
                        elif s == 'dv-status':
                            dv = ua.DataValue(variant); dv.StatusCode = ua.StatusCode(ua.StatusCodes.Good)
                            node.set_value(dv)
                        elif s == 'dv-status-ts':
                            import datetime as dt
                            dv = ua.DataValue(variant); dv.StatusCode = ua.StatusCode(ua.StatusCodes.Good)
                            dv.SourceTimestamp = dt.datetime.utcnow()
                            node.set_value(dv)
                        else:
                            raise ValueError(f"Estrategia desconocida: {s}")

                        # Éxito → cachea preferencia y actualiza cache local
                        self._write_pref = s
                        try:
                            nid = node.nodeid.to_string()
                            for dkey, d in self.devices.items():
                                met = d["metrics"].get(nid)
                                if met:
                                    met["value"] = value
                                    met["timestamp"] = datetime.datetime.utcnow().strftime("%Y-%m-%dT%H:%M:%S.%fZ")
                                    break
                        except Exception:
                            pass
                        return True

                    except Exception as e:
                        # Si es BadTypeMismatch y aún no probamos con el tipo detectado, el bucle exterior se encargará
                        last_err = e
                        continue

            raise last_err if last_err else RuntimeError("No se pudo escribir con ninguna estrategia")

    def write_by_browsepath(self, starting_node_id: str, path: List[str], value, dtype: Optional[str] = None) -> bool:
        """
        Resuelve un browse path desde 'starting_node_id' (p.ej. 'ns=0;i=85' => Objects) y escribe.
        path: ['Production', 'Line1', 'Setpoint']
        """
        # Asegura conexión viva
        self._safe_connect_and_subscribe()

        with self._conn_lock:
            node = self._client.get_node(starting_node_id)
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

    # ---------- Helpers de path / nombres ----------
    def _slug(self, s: str) -> str:
        return "".join(c if c.isalnum() or c in "-._" else "_" for c in (s or ""))

    def _safe_name(self, node) -> str:
        try:
            return node.get_browse_name().Name
        except Exception:
            try:
                return node.get_display_name().Text
            except Exception:
                return node.nodeid.to_string()

    def _object_path_names(self, node) -> list[str]:
        """
        Construye el camino de objetos (sin 'Objects'/'Server'), usando self._client.
        """
        names = []
        try:
            current = node
            while True:
                refs = (current.get_references(ua.ObjectIds.HasComponent, ua.BrowseDirection.Inverse)
                        or current.get_references(ua.ObjectIds.Organizes, ua.BrowseDirection.Inverse)
                        or current.get_references(ua.ObjectIds.HasProperty, ua.BrowseDirection.Inverse))
                if not refs:
                    break
                parent = self._client.get_node(refs[0].NodeId)
                if parent.get_node_class() == ua.NodeClass.Object:
                    name = self._safe_name(parent)
                    if name not in EXCLUDE_NAMES:
                        names.append(self._slug(name))
                current = parent
        except Exception:
            pass
        names.reverse()  # raíz → hijo
        return names

    def _device_path_from(self, node) -> tuple[str | None, bool]:
        """
        Devuelve (device_path_str, is_edge_metric).
        is_edge_metric=True si el nodo no cuelga de ningún 'anchor' y por tanto debe ir como métrica del EDGE.
        """
        path = self._object_path_names(node)             # p.ej. ['Production', 'Line1', 'Sensors']
        if path and path[0].lower() == (self.group_id or "").lower():
            path = path[1:]
        anchor_idx = None
        for i, seg in enumerate(path):
            if seg in (self._slug(a) for a in DEVICE_ANCHORS):
                anchor_idx = i
                break
        if anchor_idx is None:
            return (None, True)
        device_parts = path[anchor_idx:]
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

        self._browse_clients: Dict[str, Client] = {}
        self._browse_locks: Dict[str, threading.Lock] = {}
        self._browse_semaphores: Dict[str, threading.Semaphore] = {}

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
        # Usa cliente temporal (no interfiere con el worker)
        tmp = Client(server_url)
        tmp.connect()
        try:
            root = tmp.get_root_node()
            objects = root.get_child(["0:Objects"])
            return _browse_recursive(tmp, objects, 0, max_depth)
        finally:
            tmp.disconnect()

    def browse_children(self, server_url: str, node_id: Optional[str] = None, include_value: bool = False,
                        offset: int = 0, limit: int = 100) -> Dict:
        """
        Lazy loading paginado por nodo (reutiliza cliente y limita concurrencia con semáforo).
        """
        sem = self._browse_semaphores.setdefault(server_url, threading.Semaphore(2))
        if not sem.acquire(timeout=8):
            return {"ok": False, "error": "Demasiadas peticiones de browse concurrentes"}
        try:
            cli = self._get_browse_client(server_url)
            return _browse_children_page(cli, node_id, include_value, offset, limit)
        except Exception as e:
            # Invalida cliente para próxima vez si falla
            try:
                c = self._browse_clients.pop(server_url, None)
                if c:
                    try: c.disconnect()
                    except Exception: pass
            except Exception:
                pass
            return {"ok": False, "error": str(e)}
        finally:
            try: sem.release()
            except Exception: pass

    def _get_browse_client(self, server_url: str) -> Client:
        """
        Devuelve un cliente OPC UA conectado y reutilizable para browse (por server_url).
        Crea uno si no existe o si falló. No afecta a la sesión del worker Sparkplug.
        """
        lock = self._browse_locks.setdefault(server_url, threading.Lock())
        with lock:
            cli = self._browse_clients.get(server_url)
            ok = False
            try:
                if cli:
                    # Ping rápido: leer BrowseName de la raíz para comprobar que la sesión sigue viva
                    _ = cli.get_root_node().get_browse_name()
                    ok = True
            except Exception:
                ok = False

            if not cli or not ok:
                # recrear cliente
                try:
                    if cli:
                        try:
                            cli.disconnect()
                        except Exception:
                            pass
                except Exception:
                    pass
                cli = Client(server_url)
                cli.connect()
                try:
                    cli.load_type_definitions()
                except Exception:
                    pass
                self._browse_clients[server_url] = cli

            return cli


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

    def write_value(self, server_url: str, node_id: str, value, dtype: Optional[str] = None, mode: Optional[str] = None) -> bool:
        conv = self._converters.get(server_url)
        if conv is None:
            self.add_server(server_url)
            conv = self._converters[server_url]
        return conv.write_value(node_id, value, dtype, mode=mode)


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
