"""Kill every process at random while orders flow, then check nothing was lost or doubled.

Needs `docker compose up -d --wait db kafka`. Uses its own database and topics.
"""

from __future__ import annotations

import argparse
import asyncio
import os
import random
import signal
import socket
import subprocess
import sys
import time
from collections import Counter
from dataclasses import dataclass, field
from pathlib import Path

import httpx
from sqlalchemy import text
from sqlalchemy.engine import make_url
from sqlalchemy.ext.asyncio import create_async_engine

from orderflow.config import Settings
from orderflow.db import make_engine, metadata, products

DATABASE = "orderflow_chaos"
LOGS = Path("chaos-logs")
STOCK = {"keyboard": 1_000_000, "mouse": 1_000_000, "rare": 50}
# Longer than the slowest retry delay plus a consumer group's recovery after a kill.
STUCK_SECONDS = 60
SETTLED = "status IN ('confirmed', 'failed')"
# Work the system still owes: unpublished rows, unfinished orders, unpaid refunds.
OUTSTANDING = {
    "unpublished events": "SELECT count(*) FROM outbox WHERE published_at IS NULL",
    "unfinished orders": f"SELECT count(*) FROM orders WHERE NOT {SETTLED}",
    "refunds owed": """SELECT count(*) FROM orders JOIN payments ON order_id = orders.id
        WHERE status = 'failed' AND refunded_at IS NULL""",
}
OPEN_DLQ = "SELECT count(*) FROM dlq_messages WHERE replayed_at IS NULL"


def free_port() -> int:
    with socket.socket() as probe:
        probe.bind(("127.0.0.1", 0))
        return probe.getsockname()[1]


@dataclass
class Service:
    name: str
    command: list[str]
    env: dict[str, str]
    process: subprocess.Popen | None = None
    kills: int = 0

    def start(self) -> None:
        with (LOGS / f"{self.name}.log").open("ab") as log:
            self.process = subprocess.Popen(
                [sys.executable, "-m", *self.command], env=self.env, stdout=log, stderr=log
            )

    def kill(self) -> None:
        if self.process.poll() is None:
            self.process.send_signal(signal.SIGKILL)
        self.process.wait()


@dataclass
class Run:
    engine: object
    http: httpx.AsyncClient
    services: list[Service]
    order_ids: dict[str, set[str]] = field(default_factory=dict)
    client_retries: int = 0

    async def scalar(self, sql: str) -> int:
        async with self.engine.connect() as conn:
            return await conn.scalar(text(sql))

    async def outstanding(self) -> dict[str, int]:
        return {name: await self.scalar(sql) for name, sql in OUTSTANDING.items()}

    async def wait_for_api(self) -> None:
        async with asyncio.timeout(30):
            while True:
                try:
                    if (await self.http.get("/health")).is_success:
                        return
                except httpx.TransportError:
                    pass
                await asyncio.sleep(0.1)

    async def place(self, key: str, body: dict) -> None:
        """Retry with the same key until answered, as a careful client would."""
        while True:
            try:
                response = await self.http.post(
                    "/orders", json=body, headers={"Idempotency-Key": key}
                )
                if response.status_code == 201:
                    self.order_ids.setdefault(key, set()).add(response.json()["id"])
                    return
                if response.status_code < 500:
                    raise RuntimeError(f"{response.status_code}: {response.text}")
            except httpx.TransportError:
                pass
            self.client_retries += 1
            await asyncio.sleep(0.2)

    async def load(self, total: int, rate: int) -> None:
        async with asyncio.TaskGroup() as group:
            for number in range(total):
                sku = "rare" if number % 50 == 0 else random.choice(["keyboard", "mouse"])
                customer = "test-declined" if number % 100 == 1 else f"customer-{number}"
                body = {
                    "customer_id": customer,
                    "items": [
                        {"sku": "mouse", "quantity": 1},
                        {"sku": sku, "quantity": random.randint(1, 3)},
                    ],
                }
                # One request in ten is sent twice at the same time.
                for _ in range(2 if number % 10 == 0 else 1):
                    group.create_task(self.place(f"order-{number}", body))
                await asyncio.sleep(1 / rate)

    async def kill_randomly(self, kills_each: int) -> None:
        victims = self.services * kills_each
        random.shuffle(victims)
        for service in victims:
            await asyncio.sleep(random.uniform(1.0, 3.0))
            service.kill()
            service.kills += 1
            waiting = await self.outstanding()
            print(f"  killed {service.name:<10} while {waiting}", flush=True)
            await asyncio.sleep(random.uniform(0.2, 1.0))
            service.start()

    async def wait_until_idle(self) -> None:
        """Idle: every unfinished order or refund is parked in the DLQ, or nothing has moved."""
        last_change, last_seen = time.monotonic(), None
        while time.monotonic() - last_change < STUCK_SECONDS:
            waiting = await self.outstanding()
            dead = await self.scalar(OPEN_DLQ)
            unfinished = waiting["unfinished orders"] + waiting["refunds owed"]
            if not waiting["unpublished events"] and unfinished <= dead:
                return
            if (waiting, dead) != last_seen:
                last_change, last_seen = time.monotonic(), (waiting, dead)
            for service in self.services:
                if service.process.poll() is not None:
                    service.start()
            await asyncio.sleep(0.25)
        print(f"  no progress for {STUCK_SECONDS}s: {waiting}, {dead} in the DLQ", flush=True)

    async def replay_dlq(self) -> int:
        replayed = 0
        while messages := (await self.http.get("/dlq", params={"limit": 1000})).json():
            for message in messages:
                (await self.http.post(f"/dlq/{message['id']}/replay")).raise_for_status()
            replayed += len(messages)
            await self.wait_until_idle()
        return replayed


async def check(run: Run, total: int) -> dict[str, int]:
    """Every value is a count of violations, so all of them must be 0."""
    stock_drift = 0
    async with run.engine.connect() as conn:
        rows = await conn.execute(
            text("""SELECT p.sku, p.available, p.reserved, coalesce(sum(i.quantity), 0) AS sold
            FROM products p LEFT JOIN (
                SELECT item->>'sku' AS sku, (item->>'quantity')::int AS quantity
                FROM orders, jsonb_array_elements(items) AS item WHERE status = 'confirmed'
            ) i USING (sku) GROUP BY p.sku, p.available, p.reserved""")
        )
        for row in rows:
            if row.reserved != row.sold or row.available + row.reserved != STOCK[row.sku]:
                stock_drift += 1
    return {
        "orders lost": total - len(run.order_ids),
        "requests that created a second order": sum(len(ids) - 1 for ids in run.order_ids.values())
        + abs(await run.scalar("SELECT count(*) FROM orders") - total),
        "events never published": await run.scalar(OUTSTANDING["unpublished events"]),
        "orders never finished": await run.scalar(OUTSTANDING["unfinished orders"]),
        "confirmed orders not charged exactly their amount": await run.scalar(
            """SELECT count(*) FROM orders o
            LEFT JOIN provider_charges c ON c.idempotency_key = o.id::text
            WHERE o.status = 'confirmed'
            AND (c.amount IS DISTINCT FROM o.amount OR c.refunded <> 0)"""
        ),
        "failed orders that kept the customer's money": await run.scalar(
            """SELECT count(*) FROM orders o
            JOIN provider_charges c ON c.idempotency_key = o.id::text
            WHERE o.status = 'failed' AND c.refunded <> c.amount"""
        ),
        "products whose stock does not match confirmed orders": stock_drift,
    }


async def reset_database(settings: Settings) -> str:
    url = make_url(settings.database_url)
    admin = create_async_engine(url, isolation_level="AUTOCOMMIT")
    async with admin.connect() as conn:
        await conn.execute(text(f"DROP DATABASE IF EXISTS {DATABASE} WITH (FORCE)"))
        await conn.execute(text(f"CREATE DATABASE {DATABASE}"))
    await admin.dispose()
    return url.set(database=DATABASE).render_as_string(hide_password=False)


async def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--orders", type=int, default=5000)
    parser.add_argument("--rate", type=int, default=100, help="orders sent per second")
    parser.add_argument("--kills", type=int, default=3, help="kills per process")
    args = parser.parse_args()

    LOGS.mkdir(exist_ok=True)
    for old in LOGS.glob("*.log"):
        old.unlink()
    database_url = await reset_database(Settings())
    engine = make_engine(database_url)
    async with engine.begin() as conn:
        await conn.run_sync(metadata.create_all)
        await conn.execute(
            products.insert(),
            [{"sku": sku, "price": 1000, "available": stock} for sku, stock in STOCK.items()],
        )

    env = {
        **os.environ,
        "ORDERFLOW_DATABASE_URL": database_url,
        "ORDERFLOW_TOPIC_PREFIX": f"chaos-{os.urandom(4).hex()}",
    }
    port = free_port()
    uvicorn = ["uvicorn", "--factory", "orderflow.api:create_app", "--port", str(port)]
    services = [
        Service("api", [*uvicorn, "--no-access-log"], env),
        Service("relay", ["orderflow.relay"], env),
        Service("payments", ["orderflow.worker", "payments"], env),
        Service("inventory", ["orderflow.worker", "inventory"], env),
    ]
    http = httpx.AsyncClient(base_url=f"http://127.0.0.1:{port}", timeout=10)
    run = Run(engine, http, services)
    try:
        for service in services:
            service.start()
        await run.wait_for_api()
        print(f"Sending {args.orders} orders at {args.rate}/s, killing each process {args.kills}x")
        started = time.perf_counter()
        await asyncio.gather(run.load(args.orders, args.rate), run.kill_randomly(args.kills))
        await run.wait_until_idle()
        elapsed = time.perf_counter() - started
        dead = await run.scalar(OPEN_DLQ)
        replayed = await run.replay_dlq()

        async with engine.connect() as conn:
            statuses = dict(
                (await conn.execute(text("SELECT status, count(*) FROM orders GROUP BY 1"))).all()
            )
            latency = (
                await conn.execute(
                    text("""SELECT percentile_cont(ARRAY[0.5, 0.95]) WITHIN GROUP
                    (ORDER BY extract(epoch FROM updated_at - created_at))
                    FROM orders WHERE status = 'confirmed'""")
                )
            ).scalar_one()
        repeats = await run.scalar("SELECT sum(charge_requests - 1) FROM provider_charges")
        violations = await check(run, args.orders)
    finally:
        for service in services:
            service.kill()
        await http.aclose()
        await engine.dispose()

    results: Counter[str] = Counter()
    for name in ("payments", "inventory"):
        for line in (LOGS / f"{name}.log").read_text().splitlines():
            if line.startswith(name) and "offset=" in line:
                results[line.split()[1]] += 1

    print("\nWhat happened")
    print(f"  kills: {', '.join(f'{s.name} {s.kills}' for s in services)}")
    print(f"  orders: {statuses}")
    print(f"  finished in {elapsed:.0f}s, {args.orders / elapsed:.0f} orders/s")
    print(f"  order to confirmed: p50 {latency[0]:.2f}s, p95 {latency[1]:.2f}s")
    print(f"  client retries after a dropped connection: {run.client_retries}")
    print(f"  duplicate deliveries skipped: {results['duplicate']}")
    print(f"  repeat charge requests absorbed by the idempotency key: {repeats}")
    print(f"  sent to a retry topic: {results['retried']}")
    print(f"  dead-lettered: {dead}, replayed: {replayed}")
    print("\nViolations (all must be 0)")
    for name, number in violations.items():
        print(f"  {number:>4}  {name}")
    failed = any(violations.values())
    print("\nFAILED" if failed else "\nPASSED")
    return int(failed)


if __name__ == "__main__":
    sys.exit(asyncio.run(main()))
