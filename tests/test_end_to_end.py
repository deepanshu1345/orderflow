"""The whole path through a real Kafka broker."""

import asyncio

from orderflow import relay, worker
from orderflow.db import dlq_messages, orders, outbox
from tests.helpers import client, count


async def test_orders_flow_through_kafka_and_survive_bad_payments(engine, settings):
    settings = settings.model_copy(update={"payment_failure_rate": 0.3})
    tasks = [
        asyncio.create_task(relay.run(settings)),
        asyncio.create_task(worker.run("payments", settings)),
        asyncio.create_task(worker.run("inventory", settings)),
    ]
    try:
        async with client(settings) as http:
            for n in range(15):
                await http.post(
                    "/orders",
                    json={"customer_id": "asha", "items": [{"sku": "book", "quantity": 1}]},
                    headers={"Idempotency-Key": str(n)},
                )
            async with asyncio.timeout(60):
                while await count(engine, orders, orders.c.status.in_(["created", "paid"])):
                    for task in tasks:
                        if task.done():
                            task.result()
                    for dead in (await http.get("/dlq")).json():
                        await http.post(f"/dlq/{dead['id']}/replay")
                    await asyncio.sleep(0.1)
            stock = {p["sku"]: p for p in (await http.get("/products")).json()}
    finally:
        for task in tasks:
            task.cancel()
        await asyncio.gather(*tasks, return_exceptions=True)

    assert await count(engine, orders, orders.c.status == "confirmed") == 10
    assert await count(engine, orders, orders.c.status == "failed") == 5
    assert (stock["book"]["available"], stock["book"]["reserved"]) == (0, 10)
    assert await count(engine, dlq_messages, dlq_messages.c.replayed_at.is_(None)) == 0
    assert await count(engine, outbox) > 0
