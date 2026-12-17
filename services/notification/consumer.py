"""Kafka Consumer for Notification Service — idempotent alert persistence with Lamport ordering."""
from __future__ import annotations

import logging
import uuid

from shared.db import with_transaction
from shared.kafka_consumer import event_already_processed
from shared.patterns import LamportClock
from shared.proto_codec import decode_kitchen_event, decode_payment_event

CONSUMER_GROUP = "notification-service-events"


def make_notification_event_handler(lamport: LamportClock, logger: logging.Logger):
    def handle_notification_event(raw: bytes, topic: str, headers: dict[str, str]) -> None:
        if topic == "payments.events":
            event = decode_payment_event(raw)
            event_type = event.get("event_type")
            if event_type == "PaymentSucceeded":
                message = f"Payment received: {event.get('amount')} KZT for {event.get('event_name')}. Order confirmed."
            elif event_type == "PaymentFailed":
                message = f"Payment failed for order {event.get('order_id')}. Please try another method."
            elif event_type == "PaymentRefunded":
                message = f"Saga refund issued: {event.get('amount')} KZT returned for order {event.get('order_id')}."
            else:
                return
        elif topic == "kitchen.events":
            event = decode_kitchen_event(raw)
            event_type = event.get("event_type")
            if event_type == "MealPrepared":
                message = f"Your meal ({event.get('meal')}) for {event.get('event_name')} is READY for pickup."
            elif event_type == "KitchenRejected":
                message = f"Kitchen out of {event.get('meal')}; initiating automatic payment refund."
            else:
                return
        else:
            return

        lamport.update(int(event.get("lamport_clock", 0)))
        order_id = event["order_id"]

        with with_transaction("READ COMMITTED") as conn:
            if event_already_processed(conn, event["event_id"], CONSUMER_GROUP, order_id):
                return
            clock = lamport.tick()
            conn.execute(
                """INSERT INTO notifications (notification_id, order_id, event_type, message, lamport_clock)
                   VALUES (%s, %s, %s, %s, %s)""",
                (str(uuid.uuid4()), order_id, event_type, message, clock),
            )
        logger.info("Stored notification for order %s (%s)", order_id, event_type)

    return handle_notification_event
