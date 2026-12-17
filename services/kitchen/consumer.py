"""Kafka Consumer & Producer for Kitchen Service — prepares meals or triggers Saga rejection."""
from __future__ import annotations

import logging
import time
import uuid
from typing import Any

from shared.db import with_transaction
from shared.kafka_consumer import event_already_processed, utc_now
from shared.kafka_producer import enqueue_outbox
from shared.patterns import LamportClock
from shared.proto_codec import decode_payment_event, encode_kitchen_event
from shared.redis_locks import acquire_lease_with_fencing

CONSUMER_GROUP = "kitchen-service-payments"


def make_kitchen_event_handler(
    lamport: LamportClock,
    prep_seconds: float,
    stats: dict[str, Any],
    logger: logging.Logger,
):
    def handle_payment_succeeded(raw: bytes, topic: str, headers: dict[str, str]) -> None:
        payment = decode_payment_event(raw)
        if payment.get("event_type") != "PaymentSucceeded":
            return

        lamport.update(int(payment.get("lamport_clock", 0)))
        order_id = payment["order_id"]
        meal = payment["meal"]

        acquired, fencing_token, release = acquire_lease_with_fencing(f"kitchen:{order_id}")
        if not acquired:
            raise RuntimeError(f"Could not acquire kitchen lease for {order_id}")

        try:
            ticket_id = str(uuid.uuid4())
            should_reject = meal == "TEST_KITCHEN_FAIL"

            with with_transaction("REPEATABLE READ") as conn:
                if event_already_processed(conn, payment["event_id"], CONSUMER_GROUP, order_id):
                    return

                clock = lamport.tick()
                conn.execute(
                    """INSERT INTO kitchen_tickets
                       (ticket_id, order_id, event_name, meal, quantity, status, fencing_token, lamport_clock)
                       VALUES (%s, %s, %s, %s, %s, %s, %s, %s)
                       ON CONFLICT (order_id) DO NOTHING""",
                    (
                        ticket_id,
                        order_id,
                        payment["event_name"],
                        meal,
                        int(payment.get("quantity", 1)),
                        "REJECTED" if should_reject else "PREPARING",
                        fencing_token,
                        clock,
                    ),
                )

                if should_reject:
                    rej_eid = str(uuid.uuid4())
                    rej_payload = {
                        "event_id": rej_eid,
                        "schema_version": 1,
                        "event_type": "KitchenRejected",
                        "ticket_id": ticket_id,
                        "order_id": order_id,
                        "event_name": payment["event_name"],
                        "meal": meal,
                        "quantity": int(payment.get("quantity", 1)),
                        "kitchen_status": "REJECTED",
                        "reason": "kitchen_out_of_ingredients",
                        "fencing_token": fencing_token,
                        "lamport_clock": clock,
                        "occurred_at": utc_now(),
                    }
                    enqueue_outbox(
                        conn=conn,
                        aggregate_id=order_id,
                        partition_key=order_id,
                        topic="kitchen.events",
                        event_type="KitchenRejected",
                        proto_bytes=encode_kitchen_event(rej_payload),
                        payload_json=rej_payload,
                        event_id=rej_eid,
                    )
                    stats["rejected"] += 1
                    logger.info("Kitchen REJECTED %s -> emitting KitchenRejected for Saga compensation", order_id)
                    return

            time.sleep(prep_seconds)

            with with_transaction("READ COMMITTED") as conn:
                clock = lamport.tick()
                conn.execute(
                    "UPDATE kitchen_tickets SET status = 'READY', ready_at = NOW(), lamport_clock = %s WHERE order_id = %s",
                    (clock, order_id),
                )
                ready_eid = str(uuid.uuid4())
                ready_payload = {
                    "event_id": ready_eid,
                    "schema_version": 1,
                    "event_type": "MealPrepared",
                    "ticket_id": ticket_id,
                    "order_id": order_id,
                    "event_name": payment["event_name"],
                    "meal": meal,
                    "quantity": int(payment.get("quantity", 1)),
                    "kitchen_status": "READY",
                    "reason": "",
                    "fencing_token": fencing_token,
                    "lamport_clock": clock,
                    "occurred_at": utc_now(),
                }
                enqueue_outbox(
                    conn=conn,
                    aggregate_id=order_id,
                    partition_key=order_id,
                    topic="kitchen.events",
                    event_type="MealPrepared",
                    proto_bytes=encode_kitchen_event(ready_payload),
                    payload_json=ready_payload,
                    event_id=ready_eid,
                )
            stats["prepared"] += 1
            logger.info("Order %s is READY; MealPrepared queued in outbox", order_id)
        finally:
            release()

    return handle_payment_succeeded
