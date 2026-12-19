from __future__ import annotations

import hashlib
from collections.abc import Mapping
from typing import Any
from uuid import UUID, uuid4

from pydantic import BaseModel, Field
from sqlalchemy import func, select
from sqlalchemy.dialects.postgresql import insert
from sqlalchemy.ext.asyncio import AsyncConnection

from orderflow.db import idempotency_keys, orders, products
from orderflow.events import Item, OrderCreated, enqueue

TRANSITIONS = {"created": {"paid", "failed"}, "paid": {"confirmed", "failed"}}


class NewOrder(BaseModel):
    customer_id: str = Field(min_length=1, max_length=64)
    items: list[Item] = Field(min_length=1, max_length=50)


class KeyReused(Exception):
    """The idempotency key was already used with a different request body."""


class UnknownProduct(Exception):
    pass


class StaleOrder(Exception):
    """Another transaction changed the order after this one read it."""


class InvalidTransition(Exception):
    pass


async def create_order(
    conn: AsyncConnection, key: str, request: NewOrder, events_topic: str
) -> tuple[dict[str, Any], bool]:
    """Return the order and whether this call created it.

    The key row is inserted first: a concurrent request with the same key waits
    on it until this transaction ends, then reads the stored response.
    """
    request_hash = hashlib.sha256(request.model_dump_json().encode()).hexdigest()
    claimed = await conn.scalar(
        insert(idempotency_keys)
        .values(key=key, request_hash=request_hash)
        .on_conflict_do_nothing()
        .returning(idempotency_keys.c.key)
    )
    if claimed is None:
        stored = (
            await conn.execute(select(idempotency_keys).where(idempotency_keys.c.key == key))
        ).one()
        if stored.request_hash != request_hash:
            raise KeyReused
        return stored.response, False

    amount = await _price(conn, request.items)
    order_id = uuid4()
    items = [item.model_dump() for item in request.items]
    await conn.execute(
        orders.insert().values(
            id=order_id,
            customer_id=request.customer_id,
            items=items,
            amount=amount,
            status="created",
        )
    )
    await enqueue(
        conn,
        events_topic,
        OrderCreated(
            order_id=order_id,
            customer_id=request.customer_id,
            items=request.items,
            amount=amount,
        ),
    )
    response = {
        "id": str(order_id),
        "customer_id": request.customer_id,
        "items": items,
        "amount": amount,
        "status": "created",
    }
    await conn.execute(
        idempotency_keys.update().where(idempotency_keys.c.key == key).values(response=response)
    )
    return response, True


async def _price(conn: AsyncConnection, items: list[Item]) -> int:
    skus = {item.sku for item in items}
    rows = await conn.execute(
        select(products.c.sku, products.c.price).where(products.c.sku.in_(skus))
    )
    prices: Mapping[str, int] = {row.sku: row.price for row in rows}
    if missing := skus - prices.keys():
        raise UnknownProduct(", ".join(sorted(missing)))
    return sum(prices[item.sku] * item.quantity for item in items)


async def advance(conn: AsyncConnection, order_id: UUID, to: str) -> None:
    """Move an order to its next status, unless someone else moved it first."""
    order = (
        await conn.execute(select(orders.c.status, orders.c.version).where(orders.c.id == order_id))
    ).one_or_none()
    if order is None:
        raise InvalidTransition(f"order {order_id} does not exist")
    if to not in TRANSITIONS.get(order.status, set()):
        raise InvalidTransition(f"{order.status} -> {to}")
    result = await conn.execute(
        orders.update()
        .where(orders.c.id == order_id, orders.c.version == order.version)
        .values(status=to, version=order.version + 1, updated_at=func.now())
    )
    if result.rowcount == 0:
        raise StaleOrder(str(order_id))
