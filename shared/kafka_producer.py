"""Kafka Producer + Transactional Outbox Relay (FOR UPDATE SKIP LOCKED)."""
from __future__ import annotations

import json
import logging
import os
import threading
import uuid
from typing import Any

import psycopg
from confluent_kafka import Producer

from shared.db import with_transaction


def make_producer() -> Producer:
    return Producer({
        "bootstrap.servers": os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:9092"),
        "client.id": os.getenv("SERVICE_NAME", "lunchflow-service"),
        "enable.idempotence": True,
        "acks": "all",
        "message.timeout.ms": 10000,
    })


def enqueue_outbox(
    conn: psycopg.Connection,
    aggregate_id: str,
    partition_key: str,
    topic: str,
    event_type: str,
    proto_bytes: bytes,
    payload_json: dict[str, Any],
    event_id: str | None = None,
) -> str:
    """Inserts a Protobuf event into outbox_events inside the caller's ACID transaction."""
    eid = event_id or str(uuid.uuid4())
    conn.execute(
        """INSERT INTO outbox_events (id, aggregate_id, partition_key, topic, event_type, payload, payload_json, status)
           VALUES (%s, %s, %s, %s, %s, %s, %s::jsonb, 'PENDING')""",
        (eid, aggregate_id, partition_key, topic, event_type, proto_bytes, json.dumps(payload_json)),
    )
    return eid


def start_outbox_relay(
    logger: logging.Logger,
    stats: dict[str, Any] | None = None,
) -> tuple[threading.Event, threading.Thread]:
    """Polls outbox_events using SELECT ... FOR UPDATE SKIP LOCKED and publishes Protobuf to Kafka."""
    stop_event = threading.Event()
    producer = make_producer()

    def run() -> None:
        logger.info("Outbox relay producer thread started (FOR UPDATE SKIP LOCKED)")
        while not stop_event.is_set():
            try:
                with with_transaction("READ COMMITTED") as conn:
                    rows = conn.execute(
                        """SELECT id, aggregate_id, partition_key, topic, event_type, payload
                           FROM outbox_events
                           WHERE status = 'PENDING'
                           ORDER BY created_at ASC
                           LIMIT 50
                           FOR UPDATE SKIP LOCKED"""
                    ).fetchall()

                    if rows:
                        for row in rows:
                            producer.produce(
                                row["topic"],
                                key=str(row["partition_key"]).encode("utf-8"),
                                value=bytes(row["payload"]),
                                headers={
                                    "event_id": str(row["id"]),
                                    "order_id": str(row["aggregate_id"]),
                                    "event_type": row["event_type"],
                                    "encoding": "application/x-protobuf",
                                },
                            )
                        remaining = producer.flush(10)
                        if remaining:
                            raise TimeoutError("Kafka did not flush outbox batch in time")

                        ids = [row["id"] for row in rows]
                        conn.execute(
                            "UPDATE outbox_events SET status = 'PUBLISHED', published_at = NOW() WHERE id = ANY(%s)",
                            (ids,),
                        )
                        if stats is not None:
                            stats["outbox_published"] = stats.get("outbox_published", 0) + len(rows)
            except Exception:
                logger.exception("Outbox relay batch failed")
            stop_event.wait(0.15)

    thread = threading.Thread(target=run, name="outbox-relay", daemon=True)
    thread.start()
    return stop_event, thread
