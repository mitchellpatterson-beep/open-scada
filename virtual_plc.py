import asyncio
import logging
import random
from asyncua import Server, ua

logging.basicConfig(level=logging.INFO, format="%(asctime)s - %(levelname)s - %(message)s")
logger = logging.getLogger("VirtualPLC")


async def main():
    # 1. Initialize the OPC UA Server
    server = Server()
    await server.init()
    server.set_endpoint("opc.tcp://0.0.0.0:4840/freeopcua/server/")
    server.set_server_name("OpenSCADA Virtual PLC - Mixing Tank 01")

    # Setup custom namespace
    uri = "http://openscada.local"
    idx = await server.register_namespace(uri)

    # 2. Build the PLC Tag Hierarchy (Objects -> MixingTank01 -> Tags)
    objects = server.nodes.objects
    tank_obj = await objects.add_object(idx, "MixingTank01")

    # Control Tags (Writable by SCADA/HMI)
    pump_run = await tank_obj.add_variable(idx, "Pump_Run", True, ua.VariantType.Boolean)
    outlet_valve = await tank_obj.add_variable(idx, "Outlet_Valve", False, ua.VariantType.Boolean)
    await pump_run.set_writable()
    await outlet_valve.set_writable()

    # Process Telemetry Tags (Read-only sensor values)
    tank_level = await tank_obj.add_variable(idx, "Tank_Level", 25.0, ua.VariantType.Double)
    motor_temp = await tank_obj.add_variable(idx, "Motor_Temp", 22.5, ua.VariantType.Double)
    flow_rate = await tank_obj.add_variable(idx, "Flow_Rate", 0.0, ua.VariantType.Double)

    # Status / Alarm Tags
    high_level_alarm = await tank_obj.add_variable(idx, "High_Level_Alarm", False, ua.VariantType.Boolean)
    low_level_alarm = await tank_obj.add_variable(idx, "Low_Level_Alarm", False, ua.VariantType.Boolean)

    logger.info("Starting Virtual OPC UA PLC at opc.tcp://localhost:4840/freeopcua/server/")
    logger.info(f"Namespace Index: {idx} | Browse Path: Objects -> MixingTank01")

    # 3. Start Server & Run Physics Simulation Loop (500ms scan cycle)
    async with server:
        level = 25.0
        temp = 22.5
        ambient_temp = 22.0

        while True:
            # Read current control commands (allows external SCADA writes to take effect)
            is_pumping = await pump_run.read_value()
            is_draining = await outlet_valve.read_value()

            # Simulate Flow Rate & Tank Level physics (0% to 100%)
            inflow = 1.8 if is_pumping else 0.0
            outflow = 2.2 if is_draining else 0.0
            net_flow = inflow - outflow

            level = max(0.0, min(100.0, level + (net_flow * 0.5)))

            # Auto-safety interlock simulation (optional realistic PLC logic)
            if level >= 95.0 and is_pumping:
                logger.warning("High level safety trip! Stopping fill pump.")
                await pump_run.write_value(False)
                is_pumping = False

            # Simulate Motor Temperature with realistic sensor noise
            if is_pumping:
                temp += (68.0 - temp) * 0.03  # Heats toward 68°C
            else:
                temp += (ambient_temp - temp) * 0.02  # Cools toward ambient

            noisy_temp = round(temp + random.uniform(-0.15, 0.15), 2)
            noisy_flow = round((inflow * 10.0) + (random.uniform(-0.2, 0.2) if is_pumping else 0.0), 2)
            clean_level = round(level, 2)

            # Evaluate PLC-level Alarms
            hi_alarm = clean_level >= 85.0
            lo_alarm = clean_level <= 10.0

            # Write updated values to OPC UA address space
            await tank_level.write_value(clean_level)
            await motor_temp.write_value(noisy_temp)
            await flow_rate.write_value(noisy_flow)
            await high_level_alarm.write_value(hi_alarm)
            await low_level_alarm.write_value(lo_alarm)

            logger.info(
                f"Level: {clean_level:5.1f}% | Temp: {noisy_temp:5.2f}°C | "
                f"Flow: {noisy_flow:4.1f} L/m | Pump: {is_pumping} | Valve: {is_draining}"
            )

            await asyncio.sleep(0.5)


if __name__ == "__main__":
    try:
        asyncio.run(main())
    except KeyboardInterrupt:
        logger.info("Virtual PLC stopped.")
