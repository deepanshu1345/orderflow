import asyncio

import pytest

from orderflow.db import outbox
from orderflow.relay import publish_batch
from tests.helpers import FakeProducer, count


async def _add_rows(engine, number):
    async with engine.begin() as conn:
        await conn.execute(
            outbox.insert(),
            [{"topic": "t", "key": "k", "payload": str(n)} for n in range(number)],
        )


async def test_rows_are_published_in_order_and_only_once(engine):
    await _add_rows(engine, 3)
    producer = FakeProducer()

    assert await publish_batch(engine, producer) == 3
    assert await publish_batch(engine, producer) == 0

    assert [m.value for m in producer.sent] == [b"0", b"1", b"2"]


async def test_rows_stay_pending_until_the_broker_acknowledges_them(engine):
    class RejectingProducer(FakeProducer):
        async def send(self, *args, **kwargs):
            async def ack():
                raise ConnectionError("broker went away")

            return ack()

    await _add_rows(engine, 1)

    with pytest.raises(ConnectionError):
        await publish_batch(engine, RejectingProducer())

    assert await count(engine, outbox, outbox.c.published_at.is_(None)) == 1


async def test_two_relays_never_take_the_same_row(engine):
    await _add_rows(engine, 150)

    class SlowProducer(FakeProducer):
        async def send(self, *args, **kwargs):
            await asyncio.sleep(0.001)
            return await super().send(*args, **kwargs)

    producer = SlowProducer()
    counts = await asyncio.gather(publish_batch(engine, producer), publish_batch(engine, producer))

    assert sorted(counts) == [50, 100]
    assert len({m.value for m in producer.sent}) == 150
