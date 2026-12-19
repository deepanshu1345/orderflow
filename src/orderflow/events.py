"""The versioned messages on the events topic, and how they enter the outbox."""

from __future__ import annotations

from datetime import UTC, datetime
from typing import Annotated, Literal
from uuid import UUID, uuid4

from pydantic import BaseModel, Field, TypeAdapter
from sqlalchemy.ext.asyncio import AsyncConnection

from orderflow.db import outbox


class Item(BaseModel):
    sku: str = Field(min_length=1, max_length=64)
    quantity: int = Field(ge=1, le=1000)


class _Envelope(BaseModel):
    event_id: UUID = Field(default_factory=uuid4)
    version: Literal[1] = 1
    order_id: UUID
    occurred_at: datetime = Field(default_factory=lambda: datetime.now(UTC))


class OrderCreated(_Envelope):
    type: Literal["OrderCreated"] = "OrderCreated"
    customer_id: str
    items: list[Item]
    amount: int


class OrderPaid(_Envelope):
    type: Literal["OrderPaid"] = "OrderPaid"
    items: list[Item]


class StockRejected(_Envelope):
    type: Literal["StockRejected"] = "StockRejected"


Event = Annotated[OrderCreated | OrderPaid | StockRejected, Field(discriminator="type")]
_adapter: TypeAdapter[Event] = TypeAdapter(Event)


def parse_event(raw: str) -> Event:
    return _adapter.validate_json(raw)


async def enqueue(conn: AsyncConnection, topic: str, event: Event) -> None:
    """Record an event in the caller's transaction. The relay publishes it later."""
    await conn.execute(
        outbox.insert().values(
            topic=topic, key=str(event.order_id), payload=event.model_dump_json()
        )
    )
