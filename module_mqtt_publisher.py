import asyncio
import json
import logging
import sqlite3
from datetime import datetime, timezone
import paho.mqtt.client as mqtt

logger = logging.getLogger("Module_MQTTPub")

MODULE_INFO = {
    "name": "Edge Site MQTT Publisher (Store & Forward)",
    "type": "Module",
    "version": "1.2.0",
    "description": "Publishes local tags to Central MQTT broker with SQLite offline Store-and-Forward buffering"
}

def init_buffer_db(db_path: str):
    conn = sqlite3.connect(db_path)
    conn.execute("""
        CREATE TABLE IF NOT EXISTS outbound_queue (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            topic TEXT NOT NULL,
            payload TEXT NOT NULL,
            created_at TEXT NOT NULL
        )
    """)
    conn.commit()
    conn.close()

def enqueue_messages(db_path: str, rows: list, max_rows: int):
    if not rows:
        return
    conn = sqlite3.connect(db_path)
    conn.executemany(
        "INSERT INTO outbound_queue (topic, payload, created_at) VALUES (?, ?, ?)",
        rows
    )
    conn.execute(
        "DELETE FROM outbound_queue WHERE id NOT IN (SELECT id FROM outbound_queue ORDER BY id DESC LIMIT ?)",
        (max_rows,)
    )
    conn.commit()
    conn.close()

def fetch_batch(db_path: str, batch_size: int) -> list:
    conn = sqlite3.connect(db_path)
    rows = conn.execute(
        "SELECT id, topic, payload FROM outbound_queue ORDER BY id ASC LIMIT ?",
        (batch_size,)
    ).fetchall()
    conn.close()
    return rows

def delete_ids(db_path: str, ids: list):
    if not ids:
        return
    conn = sqlite3.connect(db_path)
    placeholders = ",".join("?" for _ in ids)
    conn.execute(f"DELETE FROM outbound_queue WHERE id IN ({placeholders})", ids)
    conn.commit()
    conn.close()

async def start(context):
    tag_store = context["tag_store"]
    cfg = context.get("config", {})
    site_name = cfg.get("site_name", "Lancaster_Plant")
    mqtt_cfg = cfg.get("mqtt", {})
    broker_host = mqtt_cfg.get("broker_host", "127.0.0.1")
    broker_port = int(mqtt_cfg.get("broker_port", 1883))
    prefix = mqtt_cfg.get("topic_prefix", "openscada")
    interval = float(mqtt_cfg.get("publish_interval_sec", 1.0))

    saf_cfg = cfg.get("store_and_forward", {})
    saf_enabled = bool(saf_cfg.get("enabled", True))
    db_path = saf_cfg.get("db_file", "mqtt_buffer.db")
    max_rows = int(saf_cfg.get("max_buffer_rows", 50000))
    batch_size = int(saf_cfg.get("batch_size", 100))

    if saf_enabled:
        await asyncio.to_thread(init_buffer_db, db_path)

    connected_flag = {"connected": False}
    last_sent = {}

    def on_connect(client, userdata, flags, reason_code, properties):
        if reason_code == 0:
            connected_flag["connected"] = True
            logger.info(f"Edge Publisher connected to {broker_host}:{broker_port} as site '{site_name}'")
        else:
            connected_flag["connected"] = False

    def on_disconnect(client, userdata, disconnect_flags, reason_code, properties):
        connected_flag["connected"] = False
        logger.warning(f"Edge Publisher disconnected from broker (rc={reason_code}) - Store & Forward active")

    client = mqtt.Client(mqtt.CallbackAPIVersion.VERSION2, client_id=f"edge_{site_name}")
    client.on_connect = on_connect
    client.on_disconnect = on_disconnect
    client.reconnect_delay_set(min_delay=1, max_delay=10)
    client.connect_async(broker_host, broker_port, 60)
    client.loop_start()

    try:
        while True:
            await asyncio.sleep(interval)
            now = datetime.now(timezone.utc).isoformat()
            to_queue = []

            for name, tag in list(tag_store.items()):
                if "/" in name:
                    continue
                val = tag.get("value")
                qual = tag.get("quality", "Good")
                prev = last_sent.get(name)
                if prev is not None and prev[0] == val and prev[1] == qual:
                    continue
                last_sent[name] = (val, qual)

                topic = f"{prefix}/{site_name}/{name}"
                payload = json.dumps({
                    "site": site_name,
                    "tag": name,
                    "value": val,
                    "quality": qual,
                    "timestamp": tag.get("timestamp", now)
                }, default=str)

                if connected_flag["connected"]:
                    info = client.publish(topic, payload, qos=1)
                    if info.rc != mqtt.MQTT_ERR_SUCCESS and saf_enabled:
                        to_queue.append((topic, payload, now))
                elif saf_enabled:
                    to_queue.append((topic, payload, now))

            if to_queue and saf_enabled:
                await asyncio.to_thread(enqueue_messages, db_path, to_queue, max_rows)

            if connected_flag["connected"] and saf_enabled:
                batch = await asyncio.to_thread(fetch_batch, db_path, batch_size)
                if batch:
                    sent_ids = []
                    for row_id, topic, payload in batch:
                        if not connected_flag["connected"]:
                            break
                        info = client.publish(topic, payload, qos=1)
                        if info.rc == mqtt.MQTT_ERR_SUCCESS:
                            sent_ids.append(row_id)
                        else:
                            break
                    if sent_ids:
                        await asyncio.to_thread(delete_ids, db_path, sent_ids)
                        logger.info(f"Store & Forward flushed {len(sent_ids)} buffered messages to Central HQ")
    finally:
        client.loop_stop()
        client.disconnect()
