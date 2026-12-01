import asyncio, json, os, logging
import paho.mqtt.client as mqtt

MODULE_INFO = {'name': 'MQTT Edge Site Publisher', 'type': 'Module', 'version': '1.0.0', 'description': 'Publishes local site tags outbound to Central HQ Broker'}
logger = logging.getLogger('Module.MQTT_Pub')
SITE_NAME = os.getenv('SITE_NAME', 'Lancaster_Plant')
BROKER = os.getenv('MQTT_BROKER', '127.0.0.1')

async def start(context):
    tag_store = context['tag_store']
    write_handlers = context['write_handlers']
    loop = asyncio.get_running_loop()
    client = mqtt.Client(mqtt.CallbackAPIVersion.VERSION2, client_id=f'edge_{SITE_NAME}')

    def on_message(c, userdata, msg):
        try:
            parts = msg.topic.split('/')
            if len(parts) == 4 and parts[2] == 'cmd':
                tag_name = parts[3]
                val = json.loads(msg.payload.decode()).get('value')
                tag = tag_store.get(tag_name)
                logger.info(f'Received remote command from HQ: {tag_name} -> {val}')
                if tag and tag['source'] in write_handlers:
                    asyncio.run_coroutine_threadsafe(write_handlers[tag['source']](tag_name, val), loop)
        except Exception as e:
            logger.error(f'Command handling error: {e}')

    client.on_message = on_message
    while True:
        try:
            client.connect(BROKER, 1883, 60)
            client.subscribe(f'openscada/{SITE_NAME}/cmd/#')
            client.loop_start()
            logger.info(f'Edge Publisher connected to {BROKER} as {SITE_NAME}')
            while True:
                for name, tag in list(tag_store.items()):
                    if '/' not in name:
                        client.publish(f'openscada/{SITE_NAME}/{name}', json.dumps(tag, default=str))
                await asyncio.sleep(1.0)
        except Exception as e:
            logger.error(f'Edge Publisher error: {e}')
            await asyncio.sleep(3)
