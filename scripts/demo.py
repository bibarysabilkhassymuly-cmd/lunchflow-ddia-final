"""End-to-end demo script for LunchFlow Final (Happy Path + Idempotency + Saga Compensation)."""
from __future__ import annotations

import json
import time
import urllib.request

ORDER_URL = "http://localhost:18001"


def request_json(method: str, url: str, payload: dict | None = None, headers: dict | None = None):
    data = json.dumps(payload).encode("utf-8") if payload is not None else None
    req = urllib.request.Request(
        url,
        data=data,
        headers={"Content-Type": "application/json", **(headers or {})},
        method=method,
    )
    with urllib.request.urlopen(req, timeout=5) as resp:
        return json.loads(resp.read().decode("utf-8"))


def main() -> None:
    print("1) Creating happy-path order with Idempotency-Key...")
    idem = f"demo-{int(time.time())}"
    res1 = request_json("POST", f"{ORDER_URL}/orders", {
        "customer_name": "Aruzhan",
        "event_name": "DDIA Final Exam",
        "meal": "Plov Combo",
        "quantity": 2,
        "unit_price": 2500,
        "payment_method": "KASPI",
    }, headers={"Idempotency-Key": idem})
    print("   Created:", res1["order_id"], "Protobuf bytes:", res1["protobuf_bytes"])

    print("2) Replaying exact same Idempotency-Key...")
    res2 = request_json("POST", f"{ORDER_URL}/orders", {
        "customer_name": "Aruzhan",
        "event_name": "DDIA Final Exam",
        "meal": "Plov Combo",
        "quantity": 2,
        "unit_price": 2500,
        "payment_method": "KASPI",
    }, headers={"Idempotency-Key": idem})
    print("   idempotent_replay =", res2["idempotent_replay"])

    print("3) Creating Saga Compensation order (TEST_KITCHEN_FAIL)...")
    res3 = request_json("POST", f"{ORDER_URL}/orders", {
        "customer_name": "Dias",
        "event_name": "DDIA Final Exam",
        "meal": "TEST_KITCHEN_FAIL",
        "quantity": 1,
        "unit_price": 1500,
        "payment_method": "CARD",
    })
    print("   Saga order:", res3["order_id"])

    time.sleep(3)
    orders = request_json("GET", f"{ORDER_URL}/orders?limit=10&read_your_own_writes=true")
    print("4) Served by:", orders["served_by"])
    for o in orders["orders"][:4]:
        print(f"   - {o['order_id']} | {o['meal']} | status={o['status']} | shard={o['shard_id']}")


if __name__ == "__main__":
    main()
