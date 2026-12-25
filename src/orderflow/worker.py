"""Run one consumer: `python -m orderflow.worker payments` or `inventory`.

There is no graceful shutdown on purpose. Offsets are committed only after the
database work, so stopping at any moment is the same as crashing: the messages
in progress are delivered again and deduplicated.
"""

from __future__ import annotations

import asyncio
import logging
import sys
import time
from uuid import NAMESPACE_URL, UUID, uuid5

from aiokafka import AIOKafkaConsumer, AIOKafkaProducer, ConsumerRecord
from aiokafka.errors import CommitFailedError
from prometheus_client import start_http_server
from pydantic import ValidationError
from sqlalchemy import func
from sqlalchemy.dialects.postgresql import insert
from sqlalchemy.exc import DBAPIError
from sqlalchemy.exc import TimeoutError as PoolTimeout
from sqlalchemy.ext.asyncio import AsyncEngine

from orderflow.config import Settings
from orderflow.db import dlq_messages, make_engine, outbox, processed_events
from orderflow.events import parse_event
from orderflow.handlers import Handler, inventory_handlers, payment_handlers
from orderflow.kafka import CONSUMERS, ensure_topics, make_producer
from orderflow.metrics import EVENTS, LAG
from orderflow.orders import InvalidTransition
from orderflow.provider import FakePaymentProvider

log = logging.getLogger("orderflow.worker")


class Worker:
    def __init__(
        self,
        name: str,
        handlers: dict[type, Handler],
        engine: AsyncEngine,
        producer: AIOKafkaProducer,
        settings: Settings,
    ):
        self.name = name
        self.handlers = handlers
        self._engine = engine
        self.producer = producer
        self._settings = settings

    async def run(self) -> None:
        attempts = range(1, len(self._settings.retry_delays_seconds) + 1)
        topics = [
            self._settings.events_topic,
            *(self._settings.retry_topic(self.name, attempt) for attempt in attempts),
        ]
        async with asyncio.TaskGroup() as group:
            for topic in topics:
                group.create_task(self._consume(topic))

    async def _consume(self, topic: str) -> None:
        consumer = AIOKafkaConsumer(
            topic,
            bootstrap_servers=self._settings.kafka_bootstrap,
            group_id=f"{self.name}:{topic}",
            enable_auto_commit=False,
            auto_offset_reset="earliest",
            session_timeout_ms=6000,
            heartbeat_interval_ms=2000,
            # Limits a batch per partition. getmany's max_records is a total, which one
            # busy partition can use up while the others wait.
            max_partition_fetch_bytes=16_384,
        )
        async with consumer:
            log.info("%s reading %s", self.name, topic)
            while True:
                batch = await consumer.getmany(timeout_ms=500)
                if not batch:
                    continue
                async with asyncio.TaskGroup() as group:
                    for records in batch.values():
                        group.create_task(self._process_in_order(records))
                try:
                    await consumer.commit()
                except CommitFailedError:
                    log.warning("%s lost its partitions, batch will be redelivered", self.name)
                for partition in consumer.assignment():
                    end = consumer.highwater(partition)
                    if end is not None:
                        LAG.labels(topic, partition.partition).set(
                            end - await consumer.position(partition)
                        )

    async def _process_in_order(self, records: list[ConsumerRecord]) -> None:
        for record in records:
            result = await self.process(record)
            EVENTS.labels(self.name, result).inc()
            if result != "ignored":
                log.info("%s %s offset=%s", self.name, result, record.offset)

    async def process(self, record: ConsumerRecord) -> str:
        headers = dict(record.headers)
        failures = int(headers.get("attempt", b"0"))
        if not_before := headers.get("not_before"):
            await asyncio.sleep(max(0.0, float(not_before) - time.time()))

        raw = record.value.decode(errors="replace").replace("\x00", "\ufffd")
        try:
            event = parse_event(raw)
        except ValidationError as exc:
            # No usable event id, so derive a stable one from the message's position.
            position = f"{record.topic}/{record.partition}/{record.offset}"
            reason = "; ".join(error["msg"] for error in exc.errors(include_input=False))
            await self._dead_letter(uuid5(NAMESPACE_URL, position), record, raw, reason, 1)
            return "dead_lettered"

        handler = self.handlers.get(type(event))
        if handler is None:
            return "ignored"
        try:
            async with self._engine.begin() as conn:
                first_time = await conn.scalar(
                    insert(processed_events)
                    .values(consumer=self.name, event_id=event.event_id)
                    .on_conflict_do_nothing()
                    .returning(processed_events.c.event_id)
                )
                if first_time is None:
                    return "duplicate"
                await handler(conn, event)
            return "processed"
        except InvalidTransition as exc:
            await self._dead_letter(event.event_id, record, raw, repr(exc), failures + 1)
            return "dead_lettered"
        except Exception as exc:
            if _is_infrastructure_failure(exc):
                raise
            log.warning(
                "%s attempt %d failed offset=%s: %r", self.name, failures + 1, record.offset, exc
            )
            return await self._retry_or_dead_letter(event.event_id, record, raw, exc, failures + 1)

    async def _retry_or_dead_letter(
        self, event_id: UUID, record: ConsumerRecord, raw: str, error: Exception, attempt: int
    ) -> str:
        delays = self._settings.retry_delays_seconds
        if attempt > len(delays):
            await self._dead_letter(event_id, record, raw, repr(error), attempt)
            return "dead_lettered"
        await self.producer.send_and_wait(
            self._settings.retry_topic(self.name, attempt),
            record.value,
            key=record.key,
            headers=[
                ("attempt", str(attempt).encode()),
                ("not_before", str(time.time() + delays[attempt - 1]).encode()),
            ],
        )
        return "retried"

    async def _dead_letter(
        self, event_id: UUID, record: ConsumerRecord, raw: str, error: str, attempts: int
    ) -> None:
        key = record.key.decode(errors="replace").replace("\x00", "\ufffd") if record.key else None
        failure = {"payload": raw, "error": error, "attempts": attempts}
        async with self._engine.begin() as conn:
            await conn.execute(
                insert(dlq_messages)
                .values(consumer=self.name, event_id=event_id, key=key, **failure)
                .on_conflict_do_update(
                    index_elements=["consumer", "event_id"],
                    set_={**failure, "failed_at": func.now(), "replayed_at": None},
                )
            )
            await conn.execute(
                outbox.insert().values(topic=self._settings.dlq_topic, key=key, payload=raw)
            )


def _is_infrastructure_failure(error: Exception) -> bool:
    """The database is unreachable: no message is at fault, so stop instead of retrying it."""
    if isinstance(error, DBAPIError):
        return error.connection_invalidated
    return isinstance(error, OSError | PoolTimeout)


async def run(name: str, settings: Settings) -> None:
    await ensure_topics(settings)
    engine = make_engine(settings.database_url)
    if name == "payments":
        provider = FakePaymentProvider(
            make_engine(settings.database_url),
            settings.payment_failure_rate,
            settings.payment_latency_seconds,
        )
        handlers = payment_handlers(provider, settings.events_topic)
    else:
        handlers = inventory_handlers(settings.events_topic)
    async with make_producer(settings) as producer:
        await Worker(name, handlers, engine, producer, settings).run()


if __name__ == "__main__":
    if len(sys.argv) != 2 or sys.argv[1] not in CONSUMERS:
        sys.exit(f"usage: python -m orderflow.worker {{{'|'.join(CONSUMERS)}}}")
    logging.basicConfig(level=logging.WARNING, format="%(message)s")
    log.setLevel(logging.INFO)
    config = Settings()
    if config.metrics_port:
        start_http_server(config.metrics_port)
    asyncio.run(run(sys.argv[1], config))
