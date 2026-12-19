import time
from types import SimpleNamespace

import httpx
from sqlalchemy import func, select

from orderflow.api import create_app
from orderflow.db import orders, outbox


class FakeProducer:
    """Records what would be sent, and acknowledges it."""

    def __init__(self):
        self.sent = []

    async def send(self, topic, value, key=None, headers=()):
        self.sent.append(SimpleNamespace(topic=topic, value=value, key=key, headers=list(headers)))

        async def ack():
            return None

        return ack()

    async def send_and_wait(self, topic, value, key=None, headers=()):
        await (await self.send(topic, value, key, headers))


def record(value, key=b"k", headers=(), offset=0):
    if isinstance(value, str):
        value = value.encode()
    return SimpleNamespace(
        topic="events", partition=0, offset=offset, key=key, value=value, headers=headers
    )


def as_record(message):
    """The message a consumer would receive, with its retry delay already over."""
    headers = [
        (name, str(time.time()).encode() if name == "not_before" else value)
        for name, value in message.headers
    ]
    return record(message.value, message.key, headers)


def client(settings):
    return httpx.AsyncClient(
        transport=httpx.ASGITransport(app=create_app(settings)), base_url="http://test"
    )


async def count(engine, table, *where):
    async with engine.connect() as conn:
        return await conn.scalar(select(func.count()).select_from(table).where(*where))


async def status_of(engine, order_id):
    async with engine.connect() as conn:
        return await conn.scalar(select(orders.c.status).where(orders.c.id == order_id))


async def outbox_payloads(engine):
    async with engine.connect() as conn:
        return list(await conn.scalars(select(outbox.c.payload).order_by(outbox.c.id)))
