"""A fake payment company that times out, sometimes after taking the money."""

from __future__ import annotations

import asyncio
import random

from sqlalchemy.dialects.postgresql import insert
from sqlalchemy.ext.asyncio import AsyncEngine

from orderflow.db import provider_charges

DECLINED_CUSTOMER = "test-declined"


class ProviderTimeout(Exception):
    """No answer arrived. The operation may or may not have happened."""


class PaymentDeclined(Exception):
    pass


class FakePaymentProvider:
    """Needs its own engine: its writes commit even when the caller's roll back."""

    def __init__(self, engine: AsyncEngine, failure_rate: float, latency_seconds: float):
        self._engine = engine
        self._failure_rate = failure_rate
        self._latency_seconds = latency_seconds

    async def charge(self, idempotency_key: str, customer_id: str, amount: int) -> None:
        if customer_id == DECLINED_CUSTOMER:
            raise PaymentDeclined
        await self._call(
            insert(provider_charges)
            .values(idempotency_key=idempotency_key, amount=amount)
            .on_conflict_do_update(
                index_elements=["idempotency_key"],
                set_={"charge_requests": provider_charges.c.charge_requests + 1},
            )
        )

    async def refund(self, idempotency_key: str) -> None:
        await self._call(
            provider_charges.update()
            .where(provider_charges.c.idempotency_key == idempotency_key)
            .values(refunded=provider_charges.c.amount)
        )

    async def _call(self, statement) -> None:
        await asyncio.sleep(self._latency_seconds)
        roll = random.random()
        if roll < self._failure_rate / 2:
            raise ProviderTimeout("request lost")
        async with self._engine.begin() as conn:
            await conn.execute(statement)
        if roll < self._failure_rate:
            raise ProviderTimeout("response lost")
