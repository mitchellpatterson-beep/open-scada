# OpenSCADA

A lightweight, modular, open-source industrial application platform for SCADA, IIoT, HMI, and process simulation built in Python.

Designed to run from a single directory with zero external frontend build steps, OpenSCADA combines a real-time asynchronous tag engine, plug-and-play protocol drivers, a SQLite tag historian, and a browser-based drag-and-drop HMI designer.

## Features

- **Unlimited Tags, Clients & Screens:** Flat, self-hosted architecture with no artificial tag or client limits.
- **Modular Plugin Architecture:** Auto-discovers and loads any `driver_*.py` or `module_*.py` file in the root directory at startup.
- **Multi-Protocol Support:** Includes an OPC UA client driver (`driver_opcua.py`) and a virtual Modbus/packaging line driver (`driver_modbus.py`) out of the box.
- **Simulated PLC Hardware:** Includes `virtual_plc.py`, a standalone OPC UA server simulating a chemical mixing tank with realistic physics, sensor noise, and safety interlocks.
- **SQLite Tag Historian:** Automatically logs numeric process tags to `historian.db` in the background and exposes historical REST APIs.
- **Browser-Based HMI & Visual Designer:** Real-time WebSocket runtime (`index.html`) featuring a **Design Mode** to drag widgets, bind live tags, and persist screen layouts to `layout.json`.

## Project Structure

```text
open-scada/
├── virtual_plc.py      # Standalone simulated OPC UA PLC (Mixing Tank 01)
├── tag_engine.py       # Core FastAPI server, Tag Store, Historian & Plugin Loader
├── driver_opcua.py     # OPC UA southbound driver plugin
├── driver_modbus.py    # Simulated Modbus TCP driver plugin
├── module_alarms.py    # Threshold alarm monitoring add-on module
├── index.html          # Real-time WebSocket HMI & Drag-and-Drop Designer
├── start.ps1           # Windows PowerShell one-click launcher
├── requirements.txt    # Python dependencies
├── README.md           # Project documentation
└── LICENSE             # MIT License
```

## Quick Start

### 1. Clone & Set Up Virtual Environment

```bash
git clone https://github.com/yourusername/open-scada.git
cd open-scada
python -m venv venv
```

**Windows (PowerShell):**
```powershell
.\venv\Scripts\Activate.ps1
pip install -r requirements.txt
```

**Linux / macOS:**
```bash
source venv/bin/activate
pip install -r requirements.txt
```

### 2. Run the Platform

**Windows (One-Click Launcher):**
```powershell
.\start.ps1
```

**Manual Launch (Two Terminals):**
```bash
# Terminal 1: Start the simulated OPC UA PLC
python virtual_plc.py

# Terminal 2: Start the Core Tag Engine & Web HMI
python tag_engine.py
```

Open **`http://127.0.0.1:8000`** in your browser.

## Extending OpenSCADA

To add a new device driver or add-on module, create a file named `driver_<name>.py` or `module_<name>.py` in the root folder with a `MODULE_INFO` dictionary and an async `start(context)` coroutine:

```python
MODULE_INFO = {
    "name": "Custom MQTT Driver",
    "type": "Driver",
    "version": "1.0.0",
    "description": "Connects to an MQTT Sparkplug B broker"
}

async def start(context):
    tag_store = context["tag_store"]
    broadcast = context["broadcast"]
    # Update tag_store and call await broadcast()
```

Restart `tag_engine.py` and your plugin will load automatically.

## License

Licensed under the [MIT License](LICENSE).
