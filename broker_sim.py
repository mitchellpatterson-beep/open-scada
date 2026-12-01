import asyncio, logging
logging.basicConfig(level=logging.INFO, format='%(asctime)s - [Broker] %(message)s')
clients = {}

def encode_len(x):
    enc = bytearray()
    while True:
        d = x % 128
        x //= 128
        if x > 0: d |= 128
        enc.append(d)
        if x == 0: break
    return bytes(enc)

async def handle_client(reader, writer):
    subs = set()
    clients[writer] = subs
    try:
        while True:
            hdr = (await reader.readexactly(1))[0]
            mult, rem_len = 1, 0
            while True:
                b = (await reader.readexactly(1))[0]
                rem_len += (b & 127) * mult
                mult *= 128
                if not (b & 128): break
            payload = await reader.readexactly(rem_len) if rem_len else b''
            pkt_type = hdr >> 4
            if pkt_type == 1:
                writer.write(b'\x20\x02\x00\x00')
            elif pkt_type == 3:
                qos = (hdr >> 1) & 3
                tlen = int.from_bytes(payload[:2], 'big')
                topic = payload[2:2+tlen].decode()
                idx = 2 + tlen + (2 if qos else 0)
                if qos == 1:
                    writer.write(b'\x40\x02' + payload[2+tlen:4+tlen])
                msg = payload[idx:]
                tb = topic.encode()
                body = len(tb).to_bytes(2, 'big') + tb + msg
                pkt = b'\x30' + encode_len(len(body)) + body
                for w, s in list(clients.items()):
                    if any(topic.startswith(p.rstrip('#+')) for p in s):
                        w.write(pkt)
            elif pkt_type == 8:
                pid = payload[:2]
                tlen = int.from_bytes(payload[2:4], 'big')
                sub_topic = payload[4:4+tlen].decode()
                subs.add(sub_topic)
                logging.info(f'Client subscribed to: {sub_topic}')
                writer.write(b'\x90\x03' + pid + b'\x00')
            elif pkt_type == 12:
                writer.write(b'\xd0\x00')
            elif pkt_type == 14:
                break
            await writer.drain()
    except Exception:
        pass
    finally:
        clients.pop(writer, None)
        writer.close()

async def main():
    srv = await asyncio.start_server(handle_client, '127.0.0.1', 1883)
    logging.info('MQTT Broker listening on 127.0.0.1:1883')
    async with srv:
        await srv.serve_forever()

if __name__ == '__main__':
    asyncio.run(main())
