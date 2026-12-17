"""Kafka Consumer for Order Service — updates order status from Payment and Kitchen events."""
from __future__ import annotations

import logging

from shared.db import with_transaction
from shared.kafka_consumer import event_already_processed
from shared.patterns import LamportClock
from shared.proto_codec import decode_kitchen_event, decode_payment_event

CONSUMER_GROUP = "order-service-updates"


def make_order_event_handler(lamport: LamportClock, logger: logging.Logger):
    """Returns the Kafka message handler that keeps order status in sync with Saga events."""

    def handle_order_updates(raw: bytes, topic: str, headers: dict[str, str]) -> None:
        if topic == "payments.events":
            event = decode_payment_event(raw)
            event_type = event.get("event_type")
            lamport.update(int(event.get("lamport_clock", 0)))
            status_map = {
                "PaymentSucceeded": "CONFIRMED",
                "PaymentFailed": "PAYMENT_FAILED",
                "PaymentRefunded": "COMPENSATED",
            }
            new_status = status_map.get(event_type)
            if not new_status:
                return
            order_id = event["order_id"]
            fencing = int(event.get("fencing_token", 0))
        elif topic == "kitchen.events":
            event = decode_kitchen_event(raw)
            lamport.update(int(event.get("lamport_clock", 0)))
            if event.get("event_type") != "MealPrepared":
                return
            new_status = "READY"
            order_id = event["order_id"]
            fencing = int(event.get("fencing_token", 0))
        else:
            return

        with with_transaction("READ COMMITTED") as conn:
            if event_already_processed(conn, event["event_id"], CONSUMER_GROUP, order_id):
                return
            clock = lamport.tick()
            conn.execute(
                """UPDATE orders
                   SET status = %s,
                       lamport_clock = GREATEST(lamport_clock, %s),
                       fencing_token = GREATEST(fencing_token, %s),
                       updated_at = NOW()
                   WHERE order_id = %s""",
                (new_status, clock, fencing, order_id),
            )
        logger.info("Updated order %s -> %s", order_id, new_status)

    return handle_order_updates
