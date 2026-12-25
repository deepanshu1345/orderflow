# OrderFlow

An order service that does not lose orders, charge twice or oversell when its processes crash. Built with FastAPI, PostgreSQL and Kafka.

Event-driven systems have two common and expensive bugs: an order is saved but its event is never published, or a message arrives twice and the customer pays twice. OrderFlow is a small design that prevents both, with a crash test that checks it.

**Result:** 5,000 orders with every process killed three times at random. 205 duplicate deliveries and 611 repeated charge requests occurred, with 0 orders lost, 0 charged incorrectly and 0 oversold. See [docs/results.md](docs/results.md).

## Demo

You need Docker and [uv](https://docs.astral.sh/uv/).

```sh
docker compose up -d --build
uv run --extra dev python scripts/demo.py
```

The script shows a normal order, a repeated request that creates nothing, two customers paying for the last item, and a declined card:

```text
3. Two customers pay for the last item
  asha
    0.0s  created    payment: None
    0.2s  paid       payment: charged
    0.2s  confirmed  payment: charged
  ravi
    0.0s  created    payment: None
    5.2s  paid       payment: charged
    5.2s  failed     payment: charged
    5.3s  failed     payment: refunded
```

Ravi's payment timed out once and was retried after 5 seconds. The payment provider is a fake that times out 20% of the time, half of those after taking the money. Now and then a payment times out on all three attempts; the demo then finds the order in the dead-letter queue and replays it, as an operator would.

The API documentation is at http://127.0.0.1:8000/docs. `docker compose down -v` removes everything, including the data.

### See a dead letter and replay it

```sh
# Make every payment fail, then place an order.
ORDERFLOW_PAYMENT_FAILURE_RATE=1 docker compose up -d payments
curl -s localhost:8000/orders -H 'Content-Type: application/json' -H 'Idempotency-Key: dlq-demo' \
  -d '{"customer_id":"asha","items":[{"sku":"mouse","quantity":1}]}'

# About 40 seconds later, after two retries, it is here:
curl -s localhost:8000/dlq

# Fix the provider and replay the message by its id.
docker compose up -d payments
curl -s -X POST localhost:8000/dlq/1/replay
```

## How it works

```mermaid
flowchart LR
  C[Client] -->|POST /orders + Idempotency-Key| API
  API -->|one transaction| DB[(orders + outbox)]
  R[Relay] -->|reads unpublished rows| DB
  R -->|publishes| E[orders.events]
  E --> P[payments]
  E --> I[inventory]
  P & I -->|failed| RT[retry after 5s, then 30s]
  RT --> P & I
  P & I -->|still failing| DLQ[(dead letters)]
  DLQ -->|replay| DB
```

- **No lost events.** An order and its event are saved in one database transaction. A separate relay publishes the event afterwards.
- **No duplicate effects.** Kafka can deliver a message twice, so each consumer records the event id in the same transaction as its work and skips ids it has seen.
- **No double charges.** The order id is the payment provider's idempotency key, so retrying after a lost response is safe.
- **No stuck queue.** A failing message moves to a retry topic, so the orders behind it carry on.

[docs/architecture.md](docs/architecture.md) explains the decisions and what happens at each point a process can crash.

## API

| Endpoint | Purpose |
|---|---|
| `POST /orders` | Create an order. The `Idempotency-Key` header is required. |
| `GET /orders/{id}` | Order status and payment state |
| `GET /products` | Prices and stock. Amounts are in paise. |
| `GET /dlq`, `POST /dlq/{id}/replay` | List dead letters, send one through again |
| `GET /health`, `GET /metrics` | Dependency checks, Prometheus metrics |

## Development

```sh
uv sync --extra dev
docker compose up -d --wait db kafka
uv run pytest -q
uv run python scripts/chaos.py                       # the full crash test, about 3 minutes
uv run python scripts/chaos.py --orders 500 --rate 50 --kills 1
```

The tests and the crash test each use their own database.

## Limitations

- One Kafka broker and one database, so it survives their restarts but not the loss of their disks.
- The payment provider is simulated.
- There is no authentication. The ports are only open on localhost.
- Old rows in `outbox`, `processed_events` and `idempotency_keys` are never cleaned up.

## What I would do next

1. Delete old `outbox`, `processed_events` and `idempotency_keys` rows on a schedule, with a retention window longer than Kafka's, so a redelivered message is still recognised as a duplicate.
2. Run three Kafka brokers with replication and repeat the crash test with a broker's disk lost, not just restarted.
3. Replace the fake provider with a payment sandbox (for example Razorpay or Stripe test mode) and check that its idempotency keys behave the way the fake assumes.
4. Add authentication and rate limits to the API before it is reachable from anywhere but localhost.
