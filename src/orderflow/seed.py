"""Add demo products. Existing products keep their stock."""

import asyncio

from sqlalchemy.dialects.postgresql import insert

from orderflow.config import Settings
from orderflow.db import make_engine, products

DEMO_PRODUCTS = [
    {"sku": "keyboard", "price": 249900, "available": 1000},
    {"sku": "mouse", "price": 99900, "available": 1000},
    {"sku": "last-one", "price": 500000, "available": 1},
]


async def seed(settings: Settings) -> None:
    engine = make_engine(settings.database_url)
    async with engine.begin() as conn:
        await conn.execute(insert(products).values(DEMO_PRODUCTS).on_conflict_do_nothing())
    await engine.dispose()


if __name__ == "__main__":
    asyncio.run(seed(Settings()))
