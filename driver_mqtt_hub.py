import asyncio, json, logging
import paho.mqtt.client as mqtt

MODULE_INFO = {'name': 'MQTT Enterprise HQ Hub', 'type': 'Driver', 'version': '1.0.0', 'description': 'Aggregates remote plant tags into Central HQ'}
logger = logging.getLogger('Driver.MQTT_Hub')
BROKER = '127.0.0.1'
mqtt_client = None

async def write_handler(full_tag: str, value):
    if mqtt_client and '/' in full_tag:
        site, tag = full_tag.split('/', 1)
        topic = f'openscada/{site}/cmd/{tag}'
        mqtt_client.publish(topic, json.dumps({'value': value}))
        logger.info(f'Published remote write -> {topic}: {value}')
        return True
    return False

async def start(context):
    global mqtt_client
    tag_store = context['tag_store']
    broadcast = context['broadcast']
    context['write_handlers']['MQTT_Hub'] = write_handler
    loop = asyncio.get_running_loop()
    client = mqtt.Client(mqtt.CallbackAPIVersion.VERSION2, client_id='hq_central_hub')
    mqtt_client = client

    def on_message(c, userdata, msg):
        try:
            parts = msg.topic.split('/')
            if len(parts) == 3:
                site, tag_name = parts[1], parts[2]
                data = json.loads(msg.payload.decode())
                full_name = f'{site}/{tag_name}'
                data['name'] = full_name
                data['source'] = 'MQTT_Hub'
                tag_store[full_name] = data
                asyncio.run_coroutine_threadsafe(broadcast(), loop)
        except Exception as e:
            logger.error(f'Hub receive error: {e}')

    client.on_message = on_message
    while True:
        try:
            client.connect(BROKER, 1883, 60)
            client.subscribe('openscada/#')
            client.loop_start()
            logger.info('HQ Hub Driver subscribed to all remote sites')
            while True:
                await asyncio.sleep(5)
        except Exception as e:
            logger.error(f'HQ Hub error: {e}')
            await asyncio.sleep(3)
