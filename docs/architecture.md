# Architecture

## An order's life

```mermaid
stateDiagram-v2
  [*] --> created
  created --> paid: payments charges the card
  created --> failed: card declined
  paid --> confirmed: inventory reserves the stock
  paid --> failed: out of stock, payment refunded
```

`payments` handles `OrderCreated` and `StockRejected` (which triggers the refund). `inventory` handles `OrderPaid`. Each publishes its next event through the outbox, the same way the API does.

## What happens if a process dies

| It dies | Result |
|---|---|
| API, before the commit | Nothing was saved. The client retries with the same key. |
| API, after the commit but before responding | The client retries with the same key and gets the stored response. |
| Relay, after Kafka accepts a message but before marking it | The message is published again and consumers skip it. |
| Consumer, before its transaction commits | Nothing was saved and the offset was not committed, so the message is delivered again. |
| `payments`, after the provider charged but before its commit | The message is delivered again. The provider recognises the order id and does not charge twice. |
| Consumer, after its transaction but before the offset commit | The message is delivered again and skipped as already processed. |
| Consumer, after sending a message to a retry topic but before the offset commit | The message is in both places. Whichever copy succeeds first wins. |

There is no graceful shutdown code, because stopping and crashing are the same case.

## Decisions

**Why an outbox instead of publishing from the API?** A database commit and a Kafka send cannot be made atomic. Whichever goes first, a crash between them loses an event or announces an order that does not exist.

**What is guaranteed?** Delivery is at least once. Effects in our database happen exactly once, because the event id and the work commit together. The payment provider is outside that transaction, so it needs its own idempotency key.

**Concurrent requests with the same key.** The key is inserted first. A second request waits on that row until the first commits, then reads its stored response. A different body with the same key is rejected with 422.

**`FOR UPDATE SKIP LOCKED` in the relay.** Two relays can run at once without publishing the same rows or waiting for each other.

**The order id is the message key.** Events for one order go to one partition and are handled in order. Retries can break that order, so status changes also check the order's `version` and the allowed transitions.

**Retry topics, one per consumer and delay.** Waiting inside the main consumer would block every order behind the failing one. All messages in one topic have the same delay, so the oldest is always due first.

**What goes straight to the dead-letter queue?** Messages that cannot be read and status changes that are not allowed. Retrying cannot fix them. A declined card is a normal outcome, not an error, so it fails the order without retrying.

**A database outage is not a message failure.** If the database is unreachable the consumer exits without committing and is restarted. Otherwise a short outage would push healthy orders into the dead-letter queue.

**Dead letters go through the outbox too.** The `dlq_messages` row and the message for the `orders.dlq` topic are saved together.

## Lesson: one busy partition can starve the rest

An early version limited each Kafka read to 120 messages in total. One backed-up partition could fill that limit, so the six partitions were mostly handled one at a time. Limiting the batch per partition instead cut the median time to confirm from 34.9s to 3.8s in the same test (2,000 orders at 100/s, no kills).
