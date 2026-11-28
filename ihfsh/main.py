import os
os.environ["PROTOCOL_BUFFERS_PYTHON_IMPLEMENTATION"] = "python"

import asyncio
import logging
from contextlib import asynccontextmanager
from datetime import datetime
from typing import Optional
from uuid import UUID

import psycopg2
from fastapi import FastAPI, HTTPException, Request
from fastapi.responses import HTMLResponse
from fastapi.templating import Jinja2Templates
from nats.aio.client import Client as NATS
from psycopg2.extras import RealDictCursor
from pydantic import BaseModel, ValidationError
from stan.aio.client import Client as STAN

# --- Конфигурация ---
DB_CONFIG = {
    "dbname": "mydb",
    "user": "myuser",
    "password": "mypassword",
    "host": "127.0.0.1",
    "port": "5433",
}
NATS_URL = "nats://127.0.0.1:4222"
CLUSTER_ID = "my-cluster"
CLIENT_ID = "web-service"          # уникален среди клиентов кластера
CHANNEL_NAME = "data_channel"
DURABLE_NAME = "service_durable"   # по нему stan помнит, что уже подтверждено

HTTP_PORT = 8000

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
log = logging.getLogger("service")

# Данные статичны -> кеш это просто dict id -> готовый словарь
data_cache = {}


class ItemModel(BaseModel):
    id: UUID
    name: str
    value: float
    timestamp: datetime


# ---------------- Postgres ----------------
def save_to_db(item: ItemModel) -> None:
    """Бросает исключение при ошибке: сообщение не будет подтверждено и придёт снова."""
    conn = psycopg2.connect(**DB_CONFIG)
    try:
        with conn, conn.cursor() as cur:  # with conn = commit/rollback
            cur.execute(
                "INSERT INTO received_data (id, name, value, timestamp) "
                "VALUES (%s, %s, %s, %s) ON CONFLICT (id) DO NOTHING",
                (str(item.id), item.name, item.value, item.timestamp),
            )
    finally:
        conn.close()


def load_cache_from_db() -> None:
    conn = psycopg2.connect(**DB_CONFIG)
    try:
        with conn, conn.cursor(cursor_factory=RealDictCursor) as cur:
            cur.execute("SELECT id, name, value, timestamp FROM received_data")
            for row in cur.fetchall():
                key = str(row["id"])
                data_cache[key] = {
                    "id": key,
                    "name": row["name"],
                    "value": row["value"],
                    "timestamp": row["timestamp"].isoformat(),
                }
        log.info("Cache restored: %d items", len(data_cache))
    finally:
        conn.close()


# ---------------- NATS Streaming ----------------
class Broker:
    def __init__(self):
        self.nc = None
        self.sc = None

    async def message_handler(self, msg):
        # 1. Валидация: мусор в канале не должен ронять сервис
        try:
            item = ItemModel.model_validate_json(msg.data)
        except (ValidationError, ValueError) as e:
            # Повторная доставка не поможет -> подтверждаем и отбрасываем
            log.warning("Invalid message seq=%s dropped: %s", msg.sequence, str(e)[:200])
            await self.sc.ack(msg)
            return

        # 2. Сначала БД. При ошибке НЕ подтверждаем -> stan доставит повторно
        try:
            await asyncio.get_running_loop().run_in_executor(None, save_to_db, item)
        except Exception as e:
            log.error("DB error for %s, will be redelivered: %s", item.id, e)
            return

        # 3. Кеш, и только потом ack
        key = str(item.id)
        data_cache.setdefault(key, {
            "id": key,
            "name": item.name,
            "value": item.value,
            "timestamp": item.timestamp.isoformat(),
        })
        await self.sc.ack(msg)
        log.info("Processed %s", key)

    async def run(self):
        """Подключение с повторными попытками; на каждой попытке новые клиенты."""
        while True:
            self.nc, self.sc = NATS(), STAN()
            try:
                await self.nc.connect(servers=[NATS_URL])
                await self.sc.connect(CLUSTER_ID, CLIENT_ID, nats=self.nc)
                await self.sc.subscribe(
                    CHANNEL_NAME,
                    durable_name=DURABLE_NAME,   # продолжим с места остановки после рестарта
                    start_at="first",            # для новой подписки читаем всю историю
                    manual_acks=True,
                    ack_wait=30,
                    cb=self.message_handler,
                )
                log.info("Subscribed to %s", CHANNEL_NAME)
                return
            except Exception as e:
                log.error("NATS Streaming connect failed: %r. Retry in 5s", e)
                try:
                    await self.nc.close()
                except Exception:
                    pass
                await asyncio.sleep(5)

    async def close(self):
        try:
            if self.sc:
                await self.sc.close()
            if self.nc:
                await self.nc.close()
        except Exception:
            pass


broker = Broker()


@asynccontextmanager
async def lifespan(app: FastAPI):
    log.info("--- СТАРТ СЕРВИСА ---")
    try:
        await asyncio.get_running_loop().run_in_executor(None, load_cache_from_db)
    except Exception as e:
        log.error("Cache restore failed: %s", e)
    task = asyncio.create_task(broker.run())  # держим ссылку, чтобы task не собрал GC
    yield
    log.info("--- СТОП СЕРВИСА ---")
    task.cancel()
    await broker.close()


app = FastAPI(lifespan=lifespan)
templates = Jinja2Templates(directory="html_files")  # index.html лежит в html_files/


@app.get("/items/{item_id}")
async def get_item(item_id: str):
    item = data_cache.get(item_id)
    if item is None:
        raise HTTPException(status_code=404, detail="Item not found")
    return item


@app.get("/", response_class=HTMLResponse)
async def read_item(request: Request, id: Optional[str] = None):
    item = data_cache.get(id.strip()) if id else None
    return templates.TemplateResponse(
        request=request,
        name="index.html",
        context={"item": item, "searched_id": id},
    )


if __name__ == "__main__":
    import uvicorn
    uvicorn.run(app, host="0.0.0.0", port=HTTP_PORT)
