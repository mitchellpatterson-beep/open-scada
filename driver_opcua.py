import asyncio
import logging
from datetime import datetime, timezone
from asyncua import Client

logger = logging.getLogger("Driver_OPCUA")

MODULE_INFO = {
    "name": "OPC UA Client Driver",
    "type": "Driver",
    "version": "1.2.0",
    "description": "Connects to OPC UA servers (Mixing Tank 01) using config.json"
}

NODE_MAP = {
    "Tank_Level": "ns=2;i=2",
    "Motor_Temp": "ns=2;i=3",
    "Flow_Rate": "ns=2;i=4",
    "Pump_Run": "ns=2;i=5",
    "Outlet_Valve": "ns=2;i=6",
}

async def start(context):
    tag_store = context["tag_store"]
    broadcast = context["broadcast"]
    write_handlers = context["write_handlers"]
    opc_cfg = context.get("config", {}).get("opcua", {})
    url = opc_cfg.get("endpoint", "opc.tcp://127.0.0.1:4840/freeopcua/server/")
    poll_interval = float(opc_cfg.get("poll_interval_sec", 0.5))

    while True:
        try:
            async with Client(url=url) as client:
                logger.info(f"Connected to OPC UA server at {url}")
                nodes = {name: client.get_node(nid) for name, nid in NODE_MAP.items()}

                async def write_opcua(tag_name, value):
                    node = nodes.get(tag_name)
                    if node:
                        await node.write_value(bool(value))
                        return True
                    return False

                write_handlers["OPC_UA"] = write_opcua

                while True:
                    now = datetime.now(timezone.utc).isoformat()
                    for name, node in nodes.items():
                        val = await node.read_value()
                        tag_store[name] = {
                            "name": name,
                            "value": round(val, 2) if isinstance(val, float) else val,
                            "quality": "Good",
                            "timestamp": now,
                            "source": "OPC_UA"
                        }
                    await broadcast()
                    await asyncio.sleep(poll_interval)
        except Exception as e:
            logger.warning(f"OPC UA connection lost ({e}). Retrying in 3s...")
            now = datetime.now(timezone.utc).isoformat()
            for name in NODE_MAP:
                if name in tag_store:
                    tag_store[name]["quality"] = "Bad"
                    tag_store[name]["timestamp"] = now
            await broadcast()
            await asyncio.sleep(3)
