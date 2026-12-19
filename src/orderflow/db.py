from sqlalchemy import (
    BigInteger,
    CheckConstraint,
    Column,
    DateTime,
    Index,
    Integer,
    MetaData,
    Table,
    Text,
    UniqueConstraint,
    Uuid,
    func,
    text,
)
from sqlalchemy.dialects.postgresql import JSONB
from sqlalchemy.ext.asyncio import AsyncEngine, create_async_engine

metadata = MetaData(
    naming_convention={
        "pk": "pk_%(table_name)s",
        "uq": "uq_%(table_name)s_%(column_0_N_name)s",
        "ck": "ck_%(table_name)s_%(constraint_name)s",
        "ix": "ix_%(table_name)s_%(column_0_N_name)s",
    }
)


def _created_at(name: str = "created_at") -> Column:
    return Column(name, DateTime(timezone=True), nullable=False, server_default=func.now())


# Money is stored in the smallest unit (paise), so amounts are exact integers.
products = Table(
    "products",
    metadata,
    Column("sku", Text, primary_key=True),
    Column("price", Integer, nullable=False),
    Column("available", Integer, nullable=False),
    Column("reserved", Integer, nullable=False, server_default="0"),
    CheckConstraint("available >= 0", name="available_not_negative"),
)

orders = Table(
    "orders",
    metadata,
    Column("id", Uuid, primary_key=True),
    Column("customer_id", Text, nullable=False),
    Column("items", JSONB, nullable=False),
    Column("amount", BigInteger, nullable=False),
    Column("status", Text, nullable=False),
    Column("version", Integer, nullable=False, server_default="1"),
    _created_at(),
    _created_at("updated_at"),
    CheckConstraint("status IN ('created', 'paid', 'confirmed', 'failed')", name="known_status"),
)

idempotency_keys = Table(
    "idempotency_keys",
    metadata,
    Column("key", Text, primary_key=True),
    Column("request_hash", Text, nullable=False),
    Column("response", JSONB),
    _created_at(),
)

outbox = Table(
    "outbox",
    metadata,
    Column("id", BigInteger, primary_key=True),
    Column("topic", Text, nullable=False),
    Column("key", Text),
    Column("payload", Text, nullable=False),
    _created_at(),
    Column("published_at", DateTime(timezone=True)),
    Index("ix_outbox_unpublished", "id", postgresql_where=text("published_at IS NULL")),
)

processed_events = Table(
    "processed_events",
    metadata,
    Column("consumer", Text, primary_key=True),
    Column("event_id", Uuid, primary_key=True),
    _created_at("processed_at"),
)

payments = Table(
    "payments",
    metadata,
    Column("order_id", Uuid, primary_key=True),
    Column("amount", BigInteger, nullable=False),
    _created_at("charged_at"),
    Column("refunded_at", DateTime(timezone=True)),
)

dlq_messages = Table(
    "dlq_messages",
    metadata,
    Column("id", BigInteger, primary_key=True),
    Column("consumer", Text, nullable=False),
    Column("event_id", Uuid, nullable=False),
    Column("key", Text),
    Column("payload", Text, nullable=False),
    Column("error", Text, nullable=False),
    Column("attempts", Integer, nullable=False),
    _created_at("failed_at"),
    Column("replayed_at", DateTime(timezone=True)),
    UniqueConstraint("consumer", "event_id"),
)

# Stands in for the payment company's own records. Nothing in the order
# transaction may touch it: a real provider would not roll back with us.
provider_charges = Table(
    "provider_charges",
    metadata,
    Column("idempotency_key", Text, primary_key=True),
    Column("amount", BigInteger, nullable=False),
    Column("charge_requests", Integer, nullable=False, server_default="1"),
    Column("refunded", BigInteger, nullable=False, server_default="0"),
)


def make_engine(url: str) -> AsyncEngine:
    return create_async_engine(url, pool_size=10, max_overflow=0, pool_pre_ping=True)
