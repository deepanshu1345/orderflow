from prometheus_client import Counter, Gauge

EVENTS = Counter("orderflow_events_total", "Messages handled, by result", ["consumer", "result"])
PUBLISHED = Counter("orderflow_outbox_published_total", "Outbox rows published to Kafka")
LAG = Gauge("orderflow_consumer_lag", "Messages not yet read", ["topic", "partition"])
OUTBOX_PENDING = Gauge("orderflow_outbox_pending", "Outbox rows waiting to be published")
DLQ_OPEN = Gauge("orderflow_dlq_open", "Dead-lettered messages not yet replayed")
