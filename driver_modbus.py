import asyncio
import random
from datetime import datetime, timezone

MODULE_INFO = {
    "name": "Modbus TCP Virtual Driver",
    "type": "Driver",
    "version": "1.0.0",
    "description": "Simulated Packaging Line 02 registers"
}

state = {"Line2_Active": True, "Line2_Boxes": 140}


async def write_handler(tag_name: str, value):
    if tag_name in state:
        state[tag_name] = value
        return True
    return False


async def start(context):
    tag_store = context["tag_store"]
    broadcast = context["broadcast"]
    context["write_handlers"]["Modbus"] = write_handler

    while True:
        now = datetime.now(timezone.utc).isoformat()
        active = bool(state["Line2_Active"])
        speed = round(random.uniform(58.0, 62.5), 1) if active else 0.0
        if active:
            state["Line2_Boxes"] += 1

        updates = {
            "Line2_Active": active,
            "Line2_Speed": speed,
            "Line2_Boxes": state["Line2_Boxes"],
        }
        for k, v in updates.items():
            tag_store[k] = {
                "name": k,
                "value": v,
                "quality": "Good",
                "timestamp": now,
                "source": "Modbus",
            }
        await broadcast()
        await asyncio.sleep(1.0)
