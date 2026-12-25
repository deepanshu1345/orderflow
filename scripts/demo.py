"""Walk through the main behaviours against the running stack.

Start it first with `docker compose up -d --build`.
"""

from __future__ import annotations

import time
from uuid import uuid4

import httpx

BASE = "http://127.0.0.1:8000"


def wait_for_api(http: httpx.Client) -> None:
    for _ in range(60):
        try:
            if http.get("/health").is_success:
                return
        except httpx.TransportError:
            pass
        time.sleep(1)
    raise SystemExit("The API is not healthy. Check `docker compose ps` and `docker compose logs`.")


def place(http: httpx.Client, sku: str, customer: str = "asha", key: str | None = None):
    response = http.post(
        "/orders",
        json={"customer_id": customer, "items": [{"sku": sku, "quantity": 1}]},
        headers={"Idempotency-Key": key or str(uuid4())},
    )
    response.raise_for_status()
    return response


def dead_letter_for(http: httpx.Client, order_id: str) -> int | None:
    """The id of an open dead letter for this order, if there is one."""
    for message in http.get("/dlq").json():
        if message["key"] == order_id:
            return message["id"]
    return None


def follow(http: httpx.Client, order_id: str) -> None:
    """Print each status change until the order is finished and any refund is paid.

    At a 20% timeout rate, about 1 order in 125 times out on all three attempts and
    lands in the dead-letter queue. When that happens, replay it as an operator would.
    """
    seen, started, last_check = None, time.monotonic(), 0.0
    while time.monotonic() - started < 120:
        elapsed = time.monotonic() - started
        order = http.get(f"/orders/{order_id}").json()
        state = (order["status"], order["payment"])
        if state != seen:
            print(f"  {elapsed:5.1f}s  {state[0]:<10} payment: {state[1]}")
            seen = state
        if state[0] == "confirmed" or (state[0] == "failed" and state[1] != "charged"):
            return
        if elapsed - last_check >= 1:
            last_check = elapsed
            if (message_id := dead_letter_for(http, order_id)) is not None:
                print(f"  {elapsed:5.1f}s  payment timed out 3 times; in the dead-letter queue")
                http.post(f"/dlq/{message_id}/replay").raise_for_status()
                print(f"  {elapsed:5.1f}s  replayed it with POST /dlq/{message_id}/replay")
        time.sleep(0.05)
    print("  not finished after 120s, see GET /dlq and `docker compose logs payments`")


def main() -> None:
    with httpx.Client(base_url=BASE, timeout=10) as http:
        wait_for_api(http)

        print("1. An order moves through payment and stock")
        follow(http, place(http, "keyboard").json()["id"])

        print("\n2. The client sends the same request twice")
        key = str(uuid4())
        first, second = place(http, "mouse", key=key), place(http, "mouse", key=key)
        print(f"  first:  {first.json()['id']}")
        print(
            f"  second: {second.json()['id']}  (replayed: {'idempotent-replay' in second.headers})"
        )

        print("\n3. Two customers pay for the last item")
        for customer in ("asha", "ravi"):
            print(f"  {customer}")
            follow(http, place(http, "last-one", customer).json()["id"])

        print("\n4. A declined card")
        follow(http, place(http, "mouse", "test-declined").json()["id"])

        print(f"\nOpen dead letters: {len(http.get('/dlq').json())}")
        print("A payment times out 20% of the time, so a step that takes 5s or 35s was a retry.")


if __name__ == "__main__":
    main()
