"""Kafka Consumer + Idempotent Deduplication + Exponential Backoff Retries + DLQ."""
from __future__ import annotations

import logging
import os
import threading
import uuid
from datetime import datetime, timezone
from typing import Callable, Iterable

import psycopg
from confluent_kafka import Consumer

from shared.db import get_primary_pool
from shared.kafka_producer import make_producer
from shared.patterns import retry_with_backoff
from shared.proto_codec import encode_dlq


def utc_now() -> str:
    return datetime.now(timezone.utc).isoformat(timespec="seconds")


def event_already_processed(
    conn: psycopg.Connection,
    event_id: str,
    consumer_group: str,
    order_id: str,
) -> bool:
    """Idempotent consumer check using ON CONFLICT DO NOTHING inside the same ACID commit."""
    row = conn.execute(
        """INSERT INTO processed_events (event_id, consumer_group, order_id)
           VALUES (%s, %s, %s)
           ON CONFLICT (event_id, consumer_group) DO NOTHING
           RETURNING event_id""",
        (event_id, consumer_group, order_id),
    ).fetchone()
    return row is None


def start_consumer(
    *,
    topics: Iterable[str],
    group_id: str,
    handler: Callable[[bytes, str, dict[str, str]], None],
    logger: logging.Logger,
    max_retries: int = 2,
) -> tuple[threading.Event, threading.Thread]:
    """Kafka consumer with exponential-backoff retries and Dead Letter Queue (DLQ) fallback."""
    stop_event = threading.Event()
    dlq_producer = make_producer()

    def send_to_dlq(topic: str, raw: bytes, headers: dict[str, str], err: Exception) -> None:
        eid = headers.get("event_id") or str(uuid.uuid4())
        oid = headers.get("order_id")
        etype = headers.get("event_type") or "Unknown"
        dlq_id = str(uuid.uuid4())
        now = utc_now()

        try:
            with get_primary_pool().connection() as conn:
                conn.execute(
                    """INSERT INTO dead_letter_events
                       (id, event_id, source_topic, consumer_group, order_id, event_type, error_message, retry_count, raw_payload)
                       VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s)""",
                    (dlq_id, eid, topic, group_id, oid, etype, str(err), max_retries, raw),
                )
                conn.commit()
        except Exception:
            logger.exception("Failed inserting into dead_letter_events")

        try:
            dlq_bytes = encode_dlq({
                "event_id": eid,
                "source_topic": topic,
                "consumer_group": group_id,
                "order_id": oid or "",
                "event_type": etype,
                "error_message": str(err),
                "retry_count": max_retries,
                "raw_payload": raw,
                "failed_at": now,
            })
            dlq_producer.produce("orders.dlq", key=eid.encode("utf-8"), value=dlq_bytes)
            dlq_producer.flush(5)
        except Exception:
            logger.exception("Failed publishing to orders.dlq")

    def run() -> None:
        consumer = Consumer({
            "bootstrap.servers": os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:9092"),
            "group.id": group_id,
            "auto.offset.reset": "earliest",
            "enable.auto.commit": False,
            "max.poll.interval.ms": 300000,
        })
        consumer.subscribe(list(topics))
        logger.info("Kafka consumer started. topics=%s group=%s", list(topics), group_id)
        try:
            while not stop_event.is_set():
                msg = consumer.poll(1.0)
                if msg is None:
                    continue
                if msg.error():
                    logger.error("Kafka consumer error: %s", msg.error())
                    continue

                raw = msg.value() or b""
                hdrs: dict[str, str] = {}
                for k, v in (msg.headers() or []):
                    if v is not None:
                        hdrs[k] = v.decode("utf-8", errors="ignore")

                try:
                    retry_with_backoff(
                        lambda: handler(raw, msg.topic(), hdrs),
                        max_retries=max_retries,
                        base_delay_sec=0.1,
                        max_delay_sec=0.6,
                    )
                    consumer.commit(message=msg, asynchronous=False)
                except Exception as exc:
                    logger.exception("Retries exhausted; routing message from %s to DLQ", msg.topic())
                    send_to_dlq(msg.topic(), raw, hdrs, exc)
                    consumer.commit(message=msg, asynchronous=False)
        finally:
            consumer.close()
            logger.info("Kafka consumer stopped")

    thread = threading.Thread(target=run, name=f"{group_id}-consumer", daemon=True)
    thread.start()
    return stop_event, thread
