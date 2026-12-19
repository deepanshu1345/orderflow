from __future__ import annotations

from aiokafka import AIOKafkaProducer
from aiokafka.admin import AIOKafkaAdminClient, NewTopic
from aiokafka.errors import TopicAlreadyExistsError, for_code

from orderflow.config import Settings

CONSUMERS = ("payments", "inventory")


def all_topics(settings: Settings) -> list[str]:
    retries = [
        settings.retry_topic(consumer, attempt)
        for consumer in CONSUMERS
        for attempt in range(1, len(settings.retry_delays_seconds) + 1)
    ]
    return [settings.events_topic, settings.dlq_topic, *retries]


async def ensure_topics(settings: Settings) -> None:
    admin = AIOKafkaAdminClient(bootstrap_servers=settings.kafka_bootstrap)
    await admin.start()
    try:
        response = await admin.create_topics(
            [NewTopic(name, settings.partitions, 1) for name in all_topics(settings)]
        )
    finally:
        await admin.close()
    for topic, code, *_ in response.topic_errors:
        error = for_code(code)
        if code != 0 and error is not TopicAlreadyExistsError:
            raise error(topic)


def make_producer(settings: Settings) -> AIOKafkaProducer:
    return AIOKafkaProducer(
        bootstrap_servers=settings.kafka_bootstrap, acks="all", enable_idempotence=True
    )
