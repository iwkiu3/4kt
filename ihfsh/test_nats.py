import asyncio
from nats.aio.client import Client as NATS
from stan.aio.client import Client as STAN


async def main():
    nc = NATS()
    await nc.connect(servers=["nats://127.0.0.1:4222"])
    print("NATS connected")
    sc = STAN()
    await sc.connect("my-cluster", "test-client", nats=nc)
    print("NATS Streaming connected")
    await sc.close()
    await nc.close()


asyncio.run(main())
