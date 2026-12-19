"""Publish outbox rows to Kafka, at least once."""

from __future__ import annotations

import asyncio

from prometheus_client import start_http_server
from sqlalchemy import func, select
from sqlalchemy.ext.asyncio import AsyncEngine

from orderflow.config import Settings
from orderflow.db import make_engine, outbox
from orderflow.kafka import ensure_topics, make_producer
from orderflow.metrics import PUBLISHED

BATCH_SIZE = 100
IDLE_SECONDS = 0.1


async def publish_batch(engine: AsyncEngine, producer) -> int:
    """Publish the oldest pending rows and mark them in one transaction.

    A crash after the broker accepts them but before the commit publishes them
    again, which is why consumers deduplicate by event id.
    """
    async with engine.begin() as conn:
        rows = (
            await conn.execute(
                select(outbox.c.id, outbox.c.topic, outbox.c.key, outbox.c.payload)
                .where(outbox.c.published_at.is_(None))
                .order_by(outbox.c.id)
                .limit(BATCH_SIZE)
                .with_for_update(skip_locked=True)
            )
        ).all()
        if not rows:
            return 0
        acks = [
            await producer.send(
                row.topic, row.payload.encode(), key=row.key.encode() if row.key else None
            )
            for row in rows
        ]
        await asyncio.gather(*acks)
        await conn.execute(
            outbox.update()
            .where(outbox.c.id.in_([row.id for row in rows]))
            .values(published_at=func.now())
        )
    PUBLISHED.inc(len(rows))
    return len(rows)


async def run(settings: Settings) -> None:
    await ensure_topics(settings)
    engine = make_engine(settings.database_url)
    async with make_producer(settings) as producer:
        print("relay ready", flush=True)
        while True:
            if await publish_batch(engine, producer) == 0:
                await asyncio.sleep(IDLE_SECONDS)


if __name__ == "__main__":
    config = Settings()
    if config.metrics_port:
        start_http_server(config.metrics_port)
    asyncio.run(run(config))
