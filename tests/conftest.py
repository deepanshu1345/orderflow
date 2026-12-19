import os

import pytest
from sqlalchemy import text
from sqlalchemy.engine import make_url
from sqlalchemy.ext.asyncio import create_async_engine

from orderflow.config import Settings
from orderflow.db import make_engine, metadata, products

TEST_DATABASE = "orderflow_test"


@pytest.fixture(scope="session")
async def settings():
    """A separate database, so running the tests never touches demo data."""
    base = Settings()
    url = make_url(base.database_url)
    admin = create_async_engine(url, isolation_level="AUTOCOMMIT")
    async with admin.connect() as conn:
        await conn.execute(text(f"DROP DATABASE IF EXISTS {TEST_DATABASE} WITH (FORCE)"))
        await conn.execute(text(f"CREATE DATABASE {TEST_DATABASE}"))
    await admin.dispose()
    return base.model_copy(
        update={
            "database_url": url.set(database=TEST_DATABASE).render_as_string(hide_password=False),
            "topic_prefix": f"test-{os.urandom(4).hex()}",
            "partitions": 2,
            "retry_delays_seconds": [0.2, 0.4],
            "payment_failure_rate": 0.0,
            "payment_latency_seconds": 0.0,
        }
    )


@pytest.fixture(scope="session")
async def shared_engine(settings):
    engine = make_engine(settings.database_url)
    async with engine.begin() as conn:
        await conn.run_sync(metadata.create_all)
    yield engine
    await engine.dispose()


@pytest.fixture
async def engine(shared_engine):
    tables = ", ".join(table.name for table in metadata.sorted_tables)
    async with shared_engine.begin() as conn:
        await conn.execute(text(f"TRUNCATE {tables} RESTART IDENTITY"))
        await conn.execute(
            products.insert(),
            [
                {"sku": "book", "price": 500, "available": 10},
                {"sku": "pen", "price": 20, "available": 10},
            ],
        )
    return shared_engine
