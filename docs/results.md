# Results

Measured on 2026-12-19 on an Apple M1 laptop, with PostgreSQL 16 and Kafka 3.8 in Docker and one process per service.

## Crash test

```sh
docker compose up -d --wait db kafka
uv run python scripts/chaos.py --orders 5000 --rate 100 --kills 3
```

The script sends 5,000 orders, one in ten of them twice at the same moment. Meanwhile it kills the API, relay, payments and inventory processes with `SIGKILL`, three times each, in random order, and restarts them. The fake payment provider times out on 20% of calls. When everything has settled it replays the dead letters and checks the database.

```text
What happened
  kills: api 3, relay 3, payments 3, inventory 3
  orders: {'failed': 124, 'confirmed': 4876}
  finished in 120s, 42 orders/s
  order to confirmed: p50 28.24s, p95 35.86s
  client retries after a dropped connection: 2306
  duplicate deliveries skipped: 205
  repeat charge requests absorbed by the idempotency key: 611
  sent to a retry topic: 1225
  dead-lettered: 36, replayed: 37

Violations (all must be 0)
     0  orders lost
     0  requests that created a second order
     0  events never published
     0  orders never finished
     0  confirmed orders not charged exactly their amount
     0  failed orders that kept the customer's money
     0  products whose stock does not match confirmed orders

PASSED
```

The run is random, so the counts differ each time.

### Can the test fail?

A test that always passes proves nothing, so it was also run against three deliberately broken versions (1,500 orders, 2 kills each):

| Broken on purpose | Reported |
|---|---|
| Offsets committed before the work is done | 76 orders never finished |
| Outbox rows marked as published before sending, with 0.2s added in between to widen the gap | 3 orders never finished |
| Duplicate check removed and repeat confirmations allowed | Stock does not match confirmed orders |

### Restarting PostgreSQL and Kafka

In a separate run of 2,500 orders, both containers were restarted while orders were being sent. All checks passed.

## Speed

Time from order to confirmed, without kills:

| Load | Median | 95th percentile |
|---|---|---|
| 50 orders/s (2,000 orders) | 0.35s | 5.72s |

The 95th percentile is mostly payments that timed out and waited 5 seconds for their retry.

At 100 orders/s this setup falls behind and a queue builds up, which is why the crash test's times are much longer. The "finished in" figure also includes waiting for the last 30-second retries, so it is not a maximum throughput.
