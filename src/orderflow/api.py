from __future__ import annotations

import asyncio
from contextlib import asynccontextmanager
from typing import Annotated, Any
from uuid import UUID

from fastapi import FastAPI, Header, HTTPException, Response
from prometheus_client import CONTENT_TYPE_LATEST, generate_latest
from sqlalchemy import func, select, text

from orderflow.config import Settings
from orderflow.db import dlq_messages, make_engine, orders, outbox, payments, products
from orderflow.metrics import DLQ_OPEN, OUTBOX_PENDING
from orderflow.orders import KeyReused, NewOrder, UnknownProduct, create_order


def create_app(settings: Settings | None = None) -> FastAPI:
    settings = settings or Settings()
    engine = make_engine(settings.database_url)

    @asynccontextmanager
    async def lifespan(app: FastAPI):
        yield
        await engine.dispose()

    app = FastAPI(title="OrderFlow", lifespan=lifespan)

    @app.post("/orders", status_code=201)
    async def post_order(
        request: NewOrder,
        response: Response,
        idempotency_key: Annotated[str, Header(min_length=1, max_length=200)],
    ) -> dict[str, Any]:
        try:
            async with engine.begin() as conn:
                order, created = await create_order(
                    conn, idempotency_key, request, settings.events_topic
                )
        except KeyReused:
            raise HTTPException(
                422, "This Idempotency-Key was already used with a different request"
            ) from None
        except UnknownProduct as exc:
            raise HTTPException(422, f"Unknown product: {exc}") from None
        if not created:
            response.headers["Idempotent-Replay"] = "true"
        return order

    @app.get("/orders/{order_id}")
    async def get_order(order_id: UUID) -> dict[str, Any]:
        async with engine.connect() as conn:
            order = (
                await conn.execute(select(orders).where(orders.c.id == order_id))
            ).one_or_none()
            payment = (
                await conn.execute(select(payments).where(payments.c.order_id == order_id))
            ).one_or_none()
        if order is None:
            raise HTTPException(404, "Order not found")
        state = None
        if payment is not None:
            state = "refunded" if payment.refunded_at else "charged"
        return {**order._mapping, "payment": state}

    @app.get("/products")
    async def get_products() -> list[dict[str, Any]]:
        async with engine.connect() as conn:
            rows = await conn.execute(select(products).order_by(products.c.sku))
            return [dict(row._mapping) for row in rows]

    @app.get("/dlq")
    async def get_dlq(limit: int = 100) -> list[dict[str, Any]]:
        async with engine.connect() as conn:
            rows = await conn.execute(
                select(dlq_messages)
                .where(dlq_messages.c.replayed_at.is_(None))
                .order_by(dlq_messages.c.id)
                .limit(limit)
            )
            return [dict(row._mapping) for row in rows]

    @app.post("/dlq/{message_id}/replay", status_code=202)
    async def replay(message_id: int) -> dict[str, str]:
        async with engine.begin() as conn:
            message = (
                await conn.execute(
                    dlq_messages.update()
                    .where(dlq_messages.c.id == message_id, dlq_messages.c.replayed_at.is_(None))
                    .values(replayed_at=func.now())
                    .returning(dlq_messages.c.key, dlq_messages.c.payload)
                )
            ).one_or_none()
            if message is None:
                raise HTTPException(404, "No open dead-lettered message with this id")
            await conn.execute(
                outbox.insert().values(
                    topic=settings.events_topic, key=message.key, payload=message.payload
                )
            )
        return {"status": "queued"}

    @app.get("/health")
    async def health(response: Response) -> dict[str, str]:
        checks = {"database": _check_database(engine), "kafka": _check_kafka(settings)}
        results = dict(zip(checks, await asyncio.gather(*checks.values()), strict=True))
        if "down" in results.values():
            response.status_code = 503
        return results

    @app.get("/metrics")
    async def metrics() -> Response:
        async with engine.connect() as conn:
            OUTBOX_PENDING.set(await _count(conn, outbox, outbox.c.published_at))
            DLQ_OPEN.set(await _count(conn, dlq_messages, dlq_messages.c.replayed_at))
        return Response(generate_latest(), media_type=CONTENT_TYPE_LATEST)

    return app


async def _count(conn, table, unset_column) -> int:
    return await conn.scalar(select(func.count()).select_from(table).where(unset_column.is_(None)))


async def _check_database(engine) -> str:
    try:
        async with asyncio.timeout(2), engine.connect() as conn:
            await conn.execute(text("SELECT 1"))
        return "ok"
    except Exception:
        return "down"


async def _check_kafka(settings: Settings) -> str:
    host, port = settings.kafka_bootstrap.split(",")[0].rsplit(":", 1)
    try:
        async with asyncio.timeout(2):
            _, writer = await asyncio.open_connection(host, int(port))
        writer.close()
        return "ok"
    except OSError:
        return "down"
