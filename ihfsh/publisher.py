import os
os.environ["PROTOCOL_BUFFERS_PYTHON_IMPLEMENTATION"] = "python"

import asyncio
import json
import random
import uuid
from datetime import datetime

from nats.aio.client import Client as NATS
from stan.aio.client import Client as STAN

NATS_URL = "nats://127.0.0.1:4222"
CLUSTER_ID = "my-cluster"
CLIENT_ID = "publisher"   # отличается от CLIENT_ID сервиса
CHANNEL_NAME = "data_channel"


async def publish_data():
    nc = NATS()
    await nc.connect(servers=[NATS_URL])
    sc = STAN()
    await sc.connect(CLUSTER_ID, CLIENT_ID, nats=nc)
    print("=== НАЧАЛО ОТПРАВКИ ДАННЫХ ===")

    for i in range(5):
        payload = {
            "id": str(uuid.uuid4()),
            "name": f"Item-{random.randint(1, 100)}",
            "value": round(random.uniform(10.0, 100.0), 2),
            "timestamp": datetime.now().isoformat(timespec="seconds"),
        }
        await sc.publish(CHANNEL_NAME, json.dumps(payload).encode())
        print(f"Отправлено: ID = {payload['id']} | Name = {payload['name']}")

        if i == 2:
            # мусор разного рода: сервис должен всё это пережить
            await sc.publish(CHANNEL_NAME, json.dumps({"id": "invalid-uuid", "name": "Bad Item"}).encode())
            await sc.publish(CHANNEL_NAME, b"not a json at all \xff\xfe")
            print("Отправлены БИТЫЕ сообщения")

        await asyncio.sleep(1)

    print("=== ОТПРАВКА ЗАВЕРШЕНА ===")
    await sc.close()
    await nc.close()


if __name__ == "__main__":
    asyncio.run(publish_data())
