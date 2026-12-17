"""Kafka Consumer & Producer for Payment Service — charges orders and handles Saga refunds."""
from __future__ import annotations

import logging
import uuid
from typing import Any

from shared.db import with_transaction
from shared.kafka_consumer import event_already_processed, utc_now
from shared.kafka_producer import enqueue_outbox
from shared.patterns import CircuitBreaker, LamportClock
from shared.proto_codec import decode_kitchen_event, decode_order_created, encode_payment_event
from shared.redis_locks import acquire_lease_with_fencing

CONSUMER_GROUP = "payment-service-events"


def make_payment_event_handler(
    lamport: LamportClock,
    gateway_breaker: CircuitBreaker,
    chaos_state: dict[str, Any],
    stats: dict[str, Any],
    logger: logging.Logger,
):
    def _simulate_gateway_charge(method: str) -> bool:
        if chaos_state["gateway_outage"]:
            raise RuntimeError("Simulated external payment gateway outage")
        return method != "TEST_DECLINED"

    def handle_payment_or_compensation(raw: bytes, topic: str, headers: dict[str, str]) -> None:
        if topic == "orders.events":
            order = decode_order_created(raw)
            lamport.update(int(order.get("lamport_clock", 0)))

            msg_event_id = headers.get("event_id") or order["event_id"]
            if msg_event_id in chaos_state["poison_event_ids"]:
                raise RuntimeError(f"Simulated poison fault in payment-service for order {order['order_id']}")
            if chaos_state["fail_next"] > 0:
                chaos_state["fail_next"] -= 1
                chaos_state["poison_event_ids"].add(msg_event_id)
                raise RuntimeError(f"Simulated poison fault in payment-service for order {order['order_id']}")

            order_id = order["order_id"]
            acquired, fencing_token, release = acquire_lease_with_fencing(f"payment:{order_id}")
            if not acquired:
                raise RuntimeError(f"Could not acquire Redis lease for {order_id}")

            try:
                amount = float(order["total"])
                method = order["payment_method"]

                gateway_ok = True
                try:
                    gateway_breaker.execute(lambda: _simulate_gateway_charge(method))
                except Exception as exc:
                    logger.warning("Gateway check degraded (%s)", exc)
                    gateway_ok = False

                status = "FAILED" if (method == "TEST_DECLINED" or amount <= 0 or not gateway_ok) else "APPROVED"
                event_type = "PaymentFailed" if status == "FAILED" else "PaymentSucceeded"
                payment_id = str(uuid.uuid4())

                with with_transaction("REPEATABLE READ") as conn:
                    if event_already_processed(conn, order["event_id"], CONSUMER_GROUP, order_id):
                        return

                    clock = lamport.tick()
                    conn.execute(
                        """INSERT INTO payments (payment_id, order_id, amount, payment_method, status, fencing_token, lamport_clock)
                           VALUES (%s, %s, %s, %s, %s, %s, %s)
                           ON CONFLICT (order_id) DO UPDATE
                           SET status = EXCLUDED.status, fencing_token = EXCLUDED.fencing_token, updated_at = NOW()
                           WHERE payments.fencing_token < EXCLUDED.fencing_token""",
                        (payment_id, order_id, amount, method, status, fencing_token, clock),
                    )

                    if status == "FAILED":
                        conn.execute(
                            "UPDATE menu_inventory SET stock_qty = stock_qty + %s, version = version + 1 WHERE meal_name = %s",
                            (int(order["quantity"]), order["meal"]),
                        )

                    pay_event_id = str(uuid.uuid4())
                    pay_payload = {
                        "event_id": pay_event_id,
                        "schema_version": 1,
                        "event_type": event_type,
                        "payment_id": payment_id,
                        "order_id": order_id,
                        "customer_name": order["customer_name"],
                        "event_name": order["event_name"],
                        "meal": order["meal"],
                        "quantity": int(order["quantity"]),
                        "amount": amount,
                        "payment_method": method,
                        "payment_status": status,
                        "fencing_token": fencing_token,
                        "lamport_clock": clock,
                        "occurred_at": utc_now(),
                    }
                    enqueue_outbox(
                        conn=conn,
                        aggregate_id=order_id,
                        partition_key=order_id,
                        topic="payments.events",
                        event_type=event_type,
                        proto_bytes=encode_payment_event(pay_payload),
                        payload_json=pay_payload,
                        event_id=pay_event_id,
                    )
                stats["processed"] += 1
                logger.info("Payment %s for order %s: %s (fencing=%s)", payment_id, order_id, status, fencing_token)
            finally:
                release()

        elif topic == "kitchen.events":
            kitchen_evt = decode_kitchen_event(raw)
            if kitchen_evt.get("event_type") != "KitchenRejected":
                return
            lamport.update(int(kitchen_evt.get("lamport_clock", 0)))
            order_id = kitchen_evt["order_id"]

            acquired, fencing_token, release = acquire_lease_with_fencing(f"payment-refund:{order_id}")
            if not acquired:
                raise RuntimeError(f"Could not acquire refund lease for {order_id}")
            try:
                with with_transaction("REPEATABLE READ") as conn:
                    if event_already_processed(conn, kitchen_evt["event_id"], CONSUMER_GROUP, order_id):
                        return

                    clock = lamport.tick()
                    pay_row = conn.execute(
                        """UPDATE payments
                           SET status = 'REFUNDED', fencing_token = %s, lamport_clock = %s, updated_at = NOW()
                           WHERE order_id = %s AND fencing_token < %s
                           RETURNING payment_id, amount, payment_method""",
                        (fencing_token, clock, order_id, fencing_token),
                    ).fetchone()
                    if not pay_row:
                        return

                    conn.execute(
                        "UPDATE menu_inventory SET stock_qty = stock_qty + %s, version = version + 1 WHERE meal_name = %s",
                        (int(kitchen_evt["quantity"]), kitchen_evt["meal"]),
                    )

                    refund_eid = str(uuid.uuid4())
                    refund_payload = {
                        "event_id": refund_eid,
                        "schema_version": 1,
                        "event_type": "PaymentRefunded",
                        "payment_id": str(pay_row["payment_id"]),
                        "order_id": order_id,
                        "customer_name": "",
                        "event_name": kitchen_evt["event_name"],
                        "meal": kitchen_evt["meal"],
                        "quantity": int(kitchen_evt["quantity"]),
                        "amount": float(pay_row["amount"]),
                        "payment_method": pay_row["payment_method"],
                        "payment_status": "REFUNDED",
                        "fencing_token": fencing_token,
                        "lamport_clock": clock,
                        "occurred_at": utc_now(),
                    }
                    enqueue_outbox(
                        conn=conn,
                        aggregate_id=order_id,
                        partition_key=order_id,
                        topic="payments.events",
                        event_type="PaymentRefunded",
                        proto_bytes=encode_payment_event(refund_payload),
                        payload_json=refund_payload,
                        event_id=refund_eid,
                    )
                stats["refunded"] += 1
                logger.info("Saga Compensating Refund completed for order %s", order_id)
            finally:
                release()

    return handle_payment_or_compensation
