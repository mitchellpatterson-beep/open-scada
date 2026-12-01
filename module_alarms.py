import asyncio
import logging

MODULE_INFO = {
    "name": "Alarm Notification Engine",
    "type": "Module",
    "version": "1.0.0",
    "description": "Monitors tag thresholds and logs active alarm events"
}

logger = logging.getLogger("Module.Alarms")


async def start(context):
    tag_store = context["tag_store"]
    alarm_log = context["alarm_log"]
    prev_hi = False

    while True:
        await asyncio.sleep(1.0)
        hi = bool(tag_store.get("High_Level_Alarm", {}).get("value", False))
        if hi and not prev_hi:
            msg = "HIGH LEVEL ALARM triggered on MixingTank01 (>= 85%)"
            logger.warning(msg)
            alarm_log.insert(0, {"time": tag_store["High_Level_Alarm"]["timestamp"], "message": msg})
            del alarm_log[20:]
        prev_hi = hi
