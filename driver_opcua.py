import asyncio
import logging
from datetime import datetime, timezone
from asyncua import Client

MODULE_INFO = {
    "name": "OPC UA Client Driver",
    "type": "Driver",
    "version": "1.0.0",
    "description": "Connects to MixingTank01 OPC UA PLC"
}

logger = logging.getLogger("Driver.OPCUA")
PLC_ENDPOINT = "opc.tcp://127.0.0.1:4840/freeopcua/server/"
TARGET_TAGS = [
    "Pump_Run",
    "Outlet_Valve",
    "Tank_Level",
    "Motor_Temp",
    "Flow_Rate",
    "High_Level_Alarm",
    "Low_Level_Alarm",
]

opc_nodes = {}
opc_client = None


async def write_handler(tag_name: str, value):
    if tag_name in opc_nodes and opc_client is not None:
        await opc_nodes[tag_name].write_value(value)
        return True
    return False


async def start(context):
    global opc_client, opc_nodes
    tag_store = context["tag_store"]
    broadcast = context["broadcast"]
    context["write_handlers"]["OPCUA"] = write_handler

    while True:
        try:
            async with Client(url=PLC_ENDPOINT) as client:
                opc_client = client
                ns = await client.get_namespace_array(); idx = next((i for i, u in enumerate(ns) if "openscada" in u), 2)
                tank_node = await client.nodes.objects.get_child([f"{idx}:MixingTank01"])
                for t in TARGET_TAGS:
                    opc_nodes[t] = await tank_node.get_child([f"{idx}:{t}"])
                logger.info("OPC UA Driver connected to MixingTank01")

                while True:
                    now = datetime.now(timezone.utc).isoformat()
                    for t, node in opc_nodes.items():
                        val = await node.read_value()
                        tag_store[t] = {
                            "name": t,
                            "value": val,
                            "quality": "Good",
                            "timestamp": now,
                            "source": "OPCUA",
                        }
                    await broadcast()
                    await asyncio.sleep(0.5)
        except Exception as e:
            logger.error(f"OPC UA Driver error: {e}. Retrying in 3s...")
            for t in TARGET_TAGS:
                if t in tag_store:
                    tag_store[t]["quality"] = "Bad_CommFailure"
            await broadcast()
            await asyncio.sleep(3)


