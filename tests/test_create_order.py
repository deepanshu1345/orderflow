import asyncio

import pytest
from sqlalchemy import text

from orderflow.db import idempotency_keys, orders, outbox
from tests.helpers import client, count, status_of

BODY = {"customer_id": "asha", "items": [{"sku": "book", "quantity": 2}]}
KEY = {"Idempotency-Key": "k1"}


async def test_an_order_is_priced_by_the_server_and_queued_once(engine, settings):
    async with client(settings) as http:
        response = await http.post("/orders", json=BODY, headers=KEY)

    assert response.status_code == 201
    assert (response.json()["amount"], response.json()["status"]) == (1000, "created")
    assert await count(engine, outbox) == 1


async def test_a_retry_gets_the_first_response_and_creates_nothing(engine, settings):
    async with client(settings) as http:
        first = await http.post("/orders", json=BODY, headers=KEY)
        second = await http.post("/orders", json=BODY, headers=KEY)

    assert (second.status_code, second.json()) == (first.status_code, first.json())
    assert "idempotent-replay" not in first.headers
    assert second.headers["idempotent-replay"] == "true"
    assert await count(engine, orders) == 1


async def test_the_same_key_with_a_different_body_is_rejected(engine, settings):
    async with client(settings) as http:
        await http.post("/orders", json=BODY, headers=KEY)
        other = await http.post("/orders", json={**BODY, "customer_id": "ravi"}, headers=KEY)

    assert other.status_code == 422
    assert await count(engine, orders) == 1


async def test_fifty_identical_requests_at_once_create_one_order(engine, settings):
    async with client(settings) as http:
        responses = await asyncio.gather(
            *(http.post("/orders", json=BODY, headers=KEY) for _ in range(50))
        )

    assert {r.status_code for r in responses} == {201}
    assert len({r.json()["id"] for r in responses}) == 1
    assert sum("idempotent-replay" not in r.headers for r in responses) == 1
    assert (await count(engine, orders), await count(engine, outbox)) == (1, 1)


async def test_if_the_event_cannot_be_saved_neither_is_the_order(engine, settings):
    async with engine.begin() as conn:
        await conn.execute(text("ALTER TABLE outbox ADD CONSTRAINT broken CHECK (false) NOT VALID"))
    try:
        async with client(settings) as http:
            with pytest.raises(Exception, match="broken"):
                await http.post("/orders", json=BODY, headers=KEY)
    finally:
        async with engine.begin() as conn:
            await conn.execute(text("ALTER TABLE outbox DROP CONSTRAINT broken"))

    assert await count(engine, orders) == 0
    assert await count(engine, idempotency_keys) == 0


async def test_an_unknown_product_is_rejected_and_the_key_stays_usable(engine, settings):
    async with client(settings) as http:
        bad = await http.post(
            "/orders",
            json={"customer_id": "asha", "items": [{"sku": "nope", "quantity": 1}]},
            headers=KEY,
        )
        good = await http.post("/orders", json=BODY, headers=KEY)

    assert (bad.status_code, good.status_code) == (422, 201)


async def test_the_idempotency_key_is_required(engine, settings):
    async with client(settings) as http:
        response = await http.post("/orders", json=BODY)

    assert response.status_code == 422


async def test_health_reports_which_dependency_is_down(engine, settings):
    broken = settings.model_copy(update={"kafka_bootstrap": "127.0.0.1:1"})
    async with client(settings) as http:
        healthy = await http.get("/health")
    async with client(broken) as http:
        unhealthy = await http.get("/health")

    assert (healthy.status_code, healthy.json()) == (200, {"database": "ok", "kafka": "ok"})
    assert (unhealthy.status_code, unhealthy.json()["kafka"]) == (503, "down")


async def test_an_order_can_be_fetched(engine, settings):
    async with client(settings) as http:
        created = (await http.post("/orders", json=BODY, headers=KEY)).json()
        fetched = await http.get(f"/orders/{created['id']}")
        missing = await http.get("/orders/00000000-0000-0000-0000-000000000000")

    assert fetched.json()["status"] == await status_of(engine, created["id"]) == "created"
    assert missing.status_code == 404
