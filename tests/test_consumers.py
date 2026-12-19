import asyncio

import pytest
from sqlalchemy import select
from sqlalchemy.exc import InterfaceError

from orderflow.db import (
    dlq_messages,
    outbox,
    payments,
    processed_events,
    products,
    provider_charges,
)
from orderflow.handlers import inventory_handlers, payment_handlers
from orderflow.orders import StaleOrder, advance
from orderflow.provider import DECLINED_CUSTOMER, FakePaymentProvider, ProviderTimeout
from orderflow.worker import Worker
from tests.helpers import FakeProducer, as_record, client, count, outbox_payloads, record, status_of


class FlakyProvider(FakePaymentProvider):
    """Takes the money, then loses the response, a fixed number of times."""

    def __init__(self, engine, lost_responses=0):
        super().__init__(engine, failure_rate=0, latency_seconds=0)
        self.lost_responses = lost_responses

    async def _call(self, statement):
        await super()._call(statement)
        if self.lost_responses:
            self.lost_responses -= 1
            raise ProviderTimeout("response lost")


@pytest.fixture
def make_worker(engine, settings):
    def make(name, lost_responses=0):
        handlers = (
            payment_handlers(FlakyProvider(engine, lost_responses), settings.events_topic)
            if name == "payments"
            else inventory_handlers(settings.events_topic)
        )
        return Worker(name, handlers, engine, FakeProducer(), settings)

    return make


async def _order(settings, quantity=1, pens=1, customer="asha", key="k1"):
    async with client(settings) as http:
        body = {
            "customer_id": customer,
            "items": [{"sku": "pen", "quantity": pens}, {"sku": "book", "quantity": quantity}],
        }
        return (await http.post("/orders", json=body, headers={"Idempotency-Key": key})).json()


async def _stock(engine):
    async with engine.connect() as conn:
        rows = await conn.execute(select(products))
        return {row.sku: (row.available, row.reserved) for row in rows}


async def test_an_order_is_paid_then_reserved_then_confirmed(engine, settings, make_worker):
    order = await _order(settings, quantity=2)

    created = (await outbox_payloads(engine))[-1]
    assert await make_worker("payments").process(record(created)) == "processed"
    assert await status_of(engine, order["id"]) == "paid"

    paid = (await outbox_payloads(engine))[-1]
    assert await make_worker("inventory").process(record(paid)) == "processed"
    assert await status_of(engine, order["id"]) == "confirmed"
    assert await _stock(engine) == {"book": (8, 2), "pen": (9, 1)}


async def test_a_redelivered_event_changes_nothing(engine, settings, make_worker):
    await _order(settings)
    created = (await outbox_payloads(engine))[-1]
    pay, reserve = make_worker("payments"), make_worker("inventory")
    await pay.process(record(created))
    paid = (await outbox_payloads(engine))[-1]
    await reserve.process(record(paid))
    before = await _stock(engine), await count(engine, outbox)

    assert await pay.process(record(created)) == "duplicate"
    assert await reserve.process(record(paid)) == "duplicate"

    assert (await _stock(engine), await count(engine, outbox)) == before


async def test_a_lost_payment_response_is_retried_without_charging_twice(
    engine, settings, make_worker
):
    order = await _order(settings)
    worker = make_worker("payments", lost_responses=1)

    assert await worker.process(record((await outbox_payloads(engine))[-1])) == "retried"
    assert await status_of(engine, order["id"]) == "created"
    assert await worker.process(as_record(worker.producer.sent[0])) == "processed"

    async with engine.connect() as conn:
        charge = (await conn.execute(select(provider_charges))).one()
    assert (charge.amount, charge.charge_requests) == (order["amount"], 2)
    assert await count(engine, payments) == 1


async def test_each_failure_moves_to_a_slower_topic_and_then_the_dlq(engine, settings, make_worker):
    order = await _order(settings)
    worker = make_worker("payments", lost_responses=3)

    message = record((await outbox_payloads(engine))[-1])
    results = []
    for _ in range(3):
        results.append(await worker.process(message))
        if worker.producer.sent:
            message = as_record(worker.producer.sent[-1])

    assert results == ["retried", "retried", "dead_lettered"]
    assert [m.topic for m in worker.producer.sent] == [
        settings.retry_topic("payments", 1),
        settings.retry_topic("payments", 2),
    ]
    async with engine.connect() as conn:
        dead = (await conn.execute(select(dlq_messages))).one()
    assert (dead.attempts, dead.key) == (3, "k")
    assert order["id"] in dead.payload
    assert "ProviderTimeout" in dead.error
    assert await count(engine, outbox, outbox.c.topic == settings.dlq_topic) == 1
    assert await count(engine, processed_events) == 0


async def test_a_replayed_message_can_succeed_and_cannot_be_replayed_twice(
    engine, settings, make_worker
):
    order = await _order(settings)
    worker = make_worker("payments", lost_responses=3)
    message = record((await outbox_payloads(engine))[-1])
    for _ in range(3):
        await worker.process(message)
        message = as_record(worker.producer.sent[-1])

    async with client(settings) as http:
        (dead,) = (await http.get("/dlq")).json()
        first = await http.post(f"/dlq/{dead['id']}/replay")
        again = await http.post(f"/dlq/{dead['id']}/replay")
        assert (await http.get("/dlq")).json() == []

    assert (first.status_code, again.status_code) == (202, 404)
    assert await worker.process(record((await outbox_payloads(engine))[-1])) == "processed"
    assert await status_of(engine, order["id"]) == "paid"


@pytest.mark.parametrize(
    "body", [b"not json", b"\xff\x00", b"{}", b'{"type": "Unknown"}', b'{"type": "OrderPaid"}']
)
async def test_an_unreadable_message_goes_straight_to_the_dlq(engine, make_worker, body):
    worker = make_worker("payments")

    assert await worker.process(record(body, key=b"\x00bad")) == "dead_lettered"
    assert await worker.process(record(body, key=b"\x00bad")) == "dead_lettered"

    assert worker.producer.sent == []
    assert await count(engine, dlq_messages) == 1


async def test_running_out_of_stock_fails_the_order_and_refunds_it(engine, settings, make_worker):
    # The books are available and reserved first, so this also covers undoing part of an order.
    order = await _order(settings, quantity=2, pens=11)
    pay, reserve = make_worker("payments"), make_worker("inventory")

    await pay.process(record((await outbox_payloads(engine))[-1]))
    await reserve.process(record((await outbox_payloads(engine))[-1]))
    assert await status_of(engine, order["id"]) == "failed"
    assert await _stock(engine) == {"book": (10, 0), "pen": (10, 0)}

    assert await pay.process(record((await outbox_payloads(engine))[-1])) == "processed"
    async with engine.connect() as conn:
        charge = (await conn.execute(select(provider_charges))).one()
        payment = (await conn.execute(select(payments))).one()
    assert charge.refunded == charge.amount == order["amount"]
    assert payment.refunded_at is not None
    async with client(settings) as http:
        assert (await http.get(f"/orders/{order['id']}")).json()["payment"] == "refunded"


async def test_a_declined_card_fails_the_order_without_retries(engine, settings, make_worker):
    order = await _order(settings, customer=DECLINED_CUSTOMER)
    worker = make_worker("payments")

    assert await worker.process(record((await outbox_payloads(engine))[-1])) == "processed"

    assert await status_of(engine, order["id"]) == "failed"
    assert worker.producer.sent == []
    assert await count(engine, payments) == 0


async def test_when_two_transactions_race_the_slower_one_is_rejected(engine, settings):
    order = await _order(settings)

    async with engine.connect() as first, engine.connect() as second:
        await advance(first, order["id"], "paid")
        # Reads version 1, then waits for the first transaction's row lock.
        slower = asyncio.create_task(advance(second, order["id"], "failed"))
        await asyncio.sleep(0.2)
        assert not slower.done()
        await first.commit()
        with pytest.raises(StaleOrder):
            await slower

    assert await status_of(engine, order["id"]) == "paid"


async def test_a_stale_update_is_sent_for_retry(engine, settings, make_worker):
    async def stale(*args):
        raise StaleOrder

    await _order(settings)
    worker = make_worker("payments")
    worker.handlers = dict.fromkeys(worker.handlers, stale)

    assert await worker.process(record((await outbox_payloads(engine))[-1])) == "retried"


async def test_a_database_outage_stops_the_worker_instead_of_blaming_the_message(
    engine, settings, make_worker
):
    await _order(settings)
    outage = InterfaceError("select", {}, Exception("gone"), connection_invalidated=True)

    async def unreachable(*args):
        raise outage

    worker = make_worker("payments")
    worker.handlers = dict.fromkeys(worker.handlers, unreachable)

    with pytest.raises(InterfaceError):
        await worker.process(record((await outbox_payloads(engine))[-1]))

    assert worker.producer.sent == []
    assert await count(engine, dlq_messages) == 0
