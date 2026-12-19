"""What each consumer does with an event, inside the consumer's transaction."""

from __future__ import annotations

from collections import Counter
from collections.abc import Awaitable, Callable

from sqlalchemy import func
from sqlalchemy.ext.asyncio import AsyncConnection

from orderflow.db import payments, products
from orderflow.events import Event, Item, OrderCreated, OrderPaid, StockRejected, enqueue
from orderflow.orders import advance
from orderflow.provider import FakePaymentProvider, PaymentDeclined

Handler = Callable[[AsyncConnection, Event], Awaitable[None]]


class OutOfStock(Exception):
    pass


def payment_handlers(provider: FakePaymentProvider, events_topic: str) -> dict[type, Handler]:
    async def charge(conn: AsyncConnection, event: OrderCreated) -> None:
        try:
            # The order id is the key, so charging again after a lost response is harmless.
            await provider.charge(str(event.order_id), event.customer_id, event.amount)
        except PaymentDeclined:
            await advance(conn, event.order_id, "failed")
            return
        await conn.execute(payments.insert().values(order_id=event.order_id, amount=event.amount))
        await advance(conn, event.order_id, "paid")
        await enqueue(conn, events_topic, OrderPaid(order_id=event.order_id, items=event.items))

    async def refund(conn: AsyncConnection, event: StockRejected) -> None:
        await provider.refund(str(event.order_id))
        await conn.execute(
            payments.update()
            .where(payments.c.order_id == event.order_id)
            .values(refunded_at=func.now())
        )

    return {OrderCreated: charge, StockRejected: refund}


def inventory_handlers(events_topic: str) -> dict[type, Handler]:
    async def reserve(conn: AsyncConnection, event: OrderPaid) -> None:
        try:
            async with conn.begin_nested():
                await _reserve(conn, event.items)
        except OutOfStock:
            await advance(conn, event.order_id, "failed")
            await enqueue(conn, events_topic, StockRejected(order_id=event.order_id))
            return
        await advance(conn, event.order_id, "confirmed")

    return {OrderPaid: reserve}


async def _reserve(conn: AsyncConnection, items: list[Item]) -> None:
    wanted: Counter[str] = Counter()
    for item in items:
        wanted[item.sku] += item.quantity
    # Sorted, so two orders sharing products lock the rows in the same order.
    for sku, quantity in sorted(wanted.items()):
        result = await conn.execute(
            products.update()
            .where(products.c.sku == sku, products.c.available >= quantity)
            .values(
                available=products.c.available - quantity,
                reserved=products.c.reserved + quantity,
            )
        )
        if result.rowcount == 0:
            raise OutOfStock(sku)
