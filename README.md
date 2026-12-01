# OpenSCADA (v1.2)

A lightweight, modular, open-source industrial application platform for **SCADA, IIoT, HMI, and multi-site telemetry** built in Python.

## Core Features & Architecture

- **Unlimited Tags, Clients & Screens:** Self-hosted architecture with no artificial limits.
- **Multi-Site MQTT Hub & Spoke + Store-and-Forward:** Edge sites publish local tags to a central broker with SQLite offline buffering and automatic backfill.
- **Centralized JSON Configuration (`config.json`):** Configure node roles and endpoints cleanly.
- **Modular Plugin Architecture:** Auto-discovers drivers and modules in the root directory.
- **Multi-Protocol & Hardware Support:** Includes OPC UA, Modbus TCP, MQTT Enterprise Hub, a virtual PLC, and a built-in MQTT broker.
- **Historian & HMI:** Built-in SQLite tag historian and real-time WebSocket HMI.