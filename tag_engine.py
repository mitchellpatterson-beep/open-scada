import asyncio
import glob
import importlib.util
import json
import logging
import os
import sqlite3
from contextlib import asynccontextmanager
from typing import Dict, Any, Set, List

from fastapi import FastAPI, WebSocket, WebSocketDisconnect
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import FileResponse
import uvicorn

logging.basicConfig(level=logging.INFO, format="%(asctime)s - %(levelname)s - %(message)s")
logging.getLogger("asyncua").setLevel(logging.WARNING)
logger = logging.getLogger("TagEngine")

CONFIG_FILE = "config.json"
DEFAULT_CONFIG = {
    "site_name": "Lancaster_Plant",
    "role": "both",
    "server": {"host": "127.0.0.1", "port": 8000},
    "mqtt": {"broker_host": "127.0.0.1", "broker_port": 1883, "topic_prefix": "openscada", "publish_interval_sec": 1.0},
    "opcua": {"endpoint": "opc.tcp://127.0.0.1:4840/freeopcua/server/", "poll_interval_sec": 0.5},
    "store_and_forward": {"enabled": True, "db_file": "mqtt_buffer.db", "max_buffer_rows": 50000, "batch_size": 100}
}

def load_config() -> Dict[str, Any]:
    if os.path.exists(CONFIG_FILE):
        with open(CONFIG_FILE, "r", encoding="utf-8") as f:
            user_cfg = json.load(f)
        merged = {**DEFAULT_CONFIG, **user_cfg}
        for section in ("server", "mqtt", "opcua", "store_and_forward"):
            merged[section] = {**DEFAULT_CONFIG[section], **user_cfg.get(section, {})}
        return merged
    return DEFAULT_CONFIG

app_config = load_config()

tag_store: Dict[str, Dict[str, Any]] = {}
connected_clients: Set[WebSocket] = set()
write_handlers: Dict[str, Any] = {}
loaded_modules: List[Dict[str, Any]] = []
alarm_log: List[Dict[str, str]] = []

DB_FILE = "historian.db"
LAYOUT_FILE = "layout.json"

DEFAULT_LAYOUT = [
    {"id": "w1", "type": "tank", "title": "Mixing Tank 01", "tag": "Tank_Level", "x": 20, "y": 20, "w": 240, "h": 340},
    {"id": "w2", "type": "kpi", "title": "Motor Temperature (C)", "tag": "Motor_Temp", "x": 280, "y": 20, "w": 240, "h": 120},
    {"id": "w3", "type": "kpi", "title": "Inlet Flow Rate (L/m)", "tag": "Flow_Rate", "x": 540, "y": 20, "w": 240, "h": 120},
    {"id": "w4", "type": "toggle", "title": "Fill Pump Control", "tag": "Pump_Run", "x": 280, "y": 160, "w": 240, "h": 110},
    {"id": "w5", "type": "toggle", "title": "Outlet Valve Control", "tag": "Outlet_Valve", "x": 540, "y": 160, "w": 240, "h": 110},
    {"id": "w6", "type": "kpi", "title": "Line 2 Speed (Modbus)", "tag": "Line2_Speed", "x": 800, "y": 20, "w": 240, "h": 120},
    {"id": "w7", "type": "toggle", "title": "Line 2 Conveyor", "tag": "Line2_Active", "x": 800, "y": 160, "w": 240, "h": 110},
    {"id": "w8", "type": "trend", "title": "Live Trend: Tank Level vs Motor Temp", "tag": "Tank_Level", "tag2": "Motor_Temp", "x": 20, "y": 380, "w": 1020, "h": 240}
]

def init_historian_db():
    conn = sqlite3.connect(DB_FILE)
    conn.execute("""
        CREATE TABLE IF NOT EXISTS tag_history (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            timestamp TEXT NOT NULL,
            tag_name TEXT NOT NULL,
            value REAL NOT NULL,
            quality TEXT NOT NULL DEFAULT 'Good'
        )
    """)
    conn.execute("CREATE INDEX IF NOT EXISTS idx_tag_time ON tag_history (tag_name, timestamp)")
    conn.commit()
    conn.close()

def write_history_batch(records: list):
    conn = sqlite3.connect(DB_FILE)
    conn.executemany(
        "INSERT INTO tag_history (timestamp, tag_name, value, quality) VALUES (?, ?, ?, ?)",
        records
    )
    conn.commit()
    conn.close()

async def historian_loop():
    init_historian_db()
    logger.info(f"Tag Historian active -> logging to {DB_FILE}")
    while True:
        await asyncio.sleep(1.0)
        batch = []
        for name, tag in list(tag_store.items()):
            val = tag.get("value")
            if tag.get("quality") == "Good" and isinstance(val, (int, float)) and not isinstance(val, bool):
                batch.append((tag["timestamp"], name, float(val), tag.get("quality", "Good")))
        if batch:
            await asyncio.to_thread(write_history_batch, batch)

async def broadcast_tags():
    if not connected_clients:
        return
    payload = json.dumps({"type": "tag_update", "tags": tag_store, "alarms": alarm_log}, default=str)
    dead = set()
    for ws in connected_clients:
        try:
            await ws.send_text(payload)
        except Exception:
            dead.add(ws)
    connected_clients.difference_update(dead)

def discover_and_start_plugins():
    role = app_config.get("role", "both").lower()
    context = {
        "tag_store": tag_store,
        "broadcast": broadcast_tags,
        "write_handlers": write_handlers,
        "alarm_log": alarm_log,
        "config": app_config
    }
    plugin_files = sorted(glob.glob("driver_*.py") + glob.glob("module_*.py"))
    for filepath in plugin_files:
        mod_name = os.path.splitext(os.path.basename(filepath))[0]
        if role == "edge" and mod_name == "driver_mqtt_hub":
            logger.info(f"Skipping {filepath} (role='edge')")
            continue
        if role == "hub" and mod_name == "module_mqtt_publisher":
            logger.info(f"Skipping {filepath} (role='hub')")
            continue

        spec = importlib.util.spec_from_file_location(mod_name, filepath)
        module = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(module)
        info = getattr(module, "MODULE_INFO", {"name": mod_name, "type": "Plugin", "version": "1.0.0", "description": ""})
        info["file"] = filepath
        info["status"] = "Running"
        loaded_modules.append(info)
        if hasattr(module, "start"):
            asyncio.create_task(module.start(context))
        logger.info(f"Loaded {info['type']}: {info['name']} ({filepath})")

@asynccontextmanager
async def lifespan(app: FastAPI):
    logger.info(f"Starting OpenSCADA Site='{app_config['site_name']}' Role='{app_config['role']}'")
    discover_and_start_plugins()
    asyncio.create_task(historian_loop())
    yield

app = FastAPI(title="OpenSCADA Platform", lifespan=lifespan)
app.add_middleware(CORSMiddleware, allow_origins=["*"], allow_methods=["*"], allow_headers=["*"])

@app.get("/")
async def serve_hmi():
    return FileResponse("index.html")

@app.get("/api/config")
async def get_config():
    return app_config

@app.get("/api/buffer-status")
async def get_buffer_status():
    saf_cfg = app_config.get("store_and_forward", {})
    db_path = saf_cfg.get("db_file", "mqtt_buffer.db")
    if not os.path.exists(db_path):
        return {"enabled": saf_cfg.get("enabled", True), "queued_messages": 0}
    conn = sqlite3.connect(db_path)
    try:
        count = conn.execute("SELECT COUNT(*) FROM outbound_queue").fetchone()[0]
    except sqlite3.OperationalError:
        count = 0
    finally:
        conn.close()
    return {"enabled": saf_cfg.get("enabled", True), "queued_messages": count}

@app.get("/api/modules")
async def get_modules():
    return {"modules": loaded_modules}

@app.get("/api/tags")
async def get_tags():
    return {"tags": tag_store}

@app.get("/api/history/{tag_name:path}")
async def get_history(tag_name: str, limit: int = 60):
    conn = sqlite3.connect(DB_FILE)
    rows = conn.execute("SELECT timestamp, value FROM tag_history WHERE tag_name = ? ORDER BY id DESC LIMIT ?", (tag_name, limit)).fetchall()
    conn.close()
    return {"history": [{"timestamp": r[0], "value": r[1]} for r in reversed(rows)]}

@app.get("/api/layout")
async def get_layout():
    if os.path.exists(LAYOUT_FILE):
        with open(LAYOUT_FILE, "r", encoding="utf-8") as f:
            return {"widgets": json.load(f)}
    return {"widgets": DEFAULT_LAYOUT}

@app.post("/api/layout")
async def save_layout(payload: Dict[str, Any]):
    with open(LAYOUT_FILE, "w", encoding="utf-8") as f:
        json.dump(payload.get("widgets", []), f, indent=2)
    return {"status": "saved"}

@app.post("/api/tags/{tag_name:path}/write")
async def write_tag(tag_name: str, payload: Dict[str, Any]):
    tag = tag_store.get(tag_name)
    if not tag:
        return {"status": "error", "message": "Tag not found"}
    handler = write_handlers.get(tag["source"])
    if handler and await handler(tag_name, payload.get("value")):
        return {"status": "ok"}
    return {"status": "error", "message": "Write failed"}

@app.websocket("/ws/tags")
async def ws_tags(websocket: WebSocket):
    await websocket.accept()
    connected_clients.add(websocket)
    try:
        await websocket.send_text(json.dumps({"type": "tag_update", "tags": tag_store, "alarms": alarm_log}, default=str))
        while True:
            await websocket.receive_text()
    except WebSocketDisconnect:
        connected_clients.remove(websocket)

if __name__ == "__main__":
    srv = app_config.get("server", {})
    uvicorn.run(app, host=srv.get("host", "127.0.0.1"), port=int(srv.get("port", 8000)))
