from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    model_config = SettingsConfigDict(env_prefix="ORDERFLOW_", env_file=".env", extra="ignore")

    database_url: str = "postgresql+asyncpg://orderflow:orderflow@localhost:55434/orderflow"
    kafka_bootstrap: str = "localhost:29092"
    topic_prefix: str = "orders"
    partitions: int = 6
    # One retry topic per delay; after the last one a message goes to the DLQ.
    retry_delays_seconds: list[float] = [5, 30]
    payment_failure_rate: float = 0.2
    payment_latency_seconds: float = 0.02
    metrics_port: int | None = None

    @property
    def events_topic(self) -> str:
        return f"{self.topic_prefix}.events"

    @property
    def dlq_topic(self) -> str:
        return f"{self.topic_prefix}.dlq"

    def retry_topic(self, consumer: str, attempt: int) -> str:
        delay = self.retry_delays_seconds[attempt - 1]
        return f"{self.topic_prefix}.{consumer}.retry.{delay:g}s"
