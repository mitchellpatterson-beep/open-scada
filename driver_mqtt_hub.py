import asyncio
import json
import logging
from datetime import datetime, timezone
import paho.mqtt.client as mqtt

logger = logging.getLogger("Driver_MQTTHub")

MODULE_INFO = {
    "name": "MQTT Enterprise Hub Driver",
    "type": "Driver",
    "version": "1.2.0",
    "description": "Subscribes to remote edge site MQTT topics using config.json"
}

async def start(context):
    tag_store = context["tag_store"]
    broadcast = context["broadcast"]
    cfg = context.get("config", {})
    site_name = cfg.get("site_name", "Central_HQ")
    mqtt_cfg = cfg.get("mqtt", {})
    broker_host = mqtt_cfg.get("broker_host", "127.0.0.1")
    broker_port = int(mqtt_cfg.get("broker_port", 1883))
    prefix = mqtt_cfg.get("topic_prefix", "openscada")
    loop = asyncio.get_running_loop()

    def on_connect(client, userdata, flags, reason_code, properties):
        if reason_code == 0:
            topic = f"{prefix}/+/+"
            client.subscribe(topic, qos=1)
            logger.info(f"Connected to MQTT Hub Broker ({broker_host}:{broker_port}), subscribed to {topic}")
        else:
            logger.warning(f"MQTT Hub connection failed: {reason_code}")

    def on_message(client, userdata, msg):
        try:
            parts = msg.topic.split("/")
            if len(parts) < 3:
                return
            site, raw_tag = parts[1], parts[2]
            payload = json.loads(msg.payload.decode("utf-8"))
            full_tag = f"{site}/{raw_tag}"
            tag_store[full_tag] = {
                "name": full_tag,
                "value": payload.get("value"),
                "quality": payload.get("quality", "Good"),
                "timestamp": payload.get("timestamp", datetime.now(timezone.utc).isoformat()),
                "source": f"MQTT_{site}"
            }
            loop.call_soon_threadsafe(lambda: asyncio.create_task(broadcast()))
        except Exception as e:
            logger.error(f"Error parsing MQTT message on {msg.topic}: {e}")

    client = mqtt.Client(mqtt.CallbackAPIVersion.VERSION2, client_id=f"hq_{site_name}")
    client.on_connect = on_connect
    client.on_message = on_message
    client.reconnect_delay_set(min_delay=1, max_delay=10)
    client.connect_async(broker_host, broker_port, 60)
    client.loop_start()

    try:
        while True:
            await asyncio.sleep(5)
    finally:
        client.loop_stop()
        client.disconnect()
