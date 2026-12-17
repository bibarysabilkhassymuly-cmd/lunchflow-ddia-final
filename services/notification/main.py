"""LunchFlow Notification Service — FastAPI Endpoints + Lifecycle for Consumer."""
from __future__ import annotations

import threading
from typing import Any

from fastapi import FastAPI

from services.notification.consumer import make_notification_event_handler
from shared.db import get_primary_pool
from shared.eda import configure_logging
from shared.kafka_consumer import start_consumer
from shared.patterns import LamportClock

SERVICE = "notification-service"
logger = configure_logging(SERVICE)
lamport = LamportClock()

consumer_stop: threading.Event | None = None
consumer_thread: threading.Thread | None = None

app = FastAPI(title="LunchFlow Final — Notification Service", version="2.0.0")


@app.on_event("startup")
def startup() -> None:
    global consumer_stop, consumer_thread
    consumer_stop, consumer_thread = start_consumer(
        topics=["payments.events", "kitchen.events"],
        group_id="notification-service-events",
        handler=make_notification_event_handler(lamport, logger),
        logger=logger,
    )


@app.on_event("shutdown")
def shutdown() -> None:
    if consumer_stop:
        consumer_stop.set()
    if consumer_thread:
        consumer_thread.join(timeout=5)


@app.get("/health")
def health() -> dict[str, Any]:
    return {"service": SERVICE, "status": "ok", "lamport_clock": lamport.current()}


@app.get("/notifications")
def list_notifications() -> list[dict[str, Any]]:
    with get_primary_pool().connection() as conn:
        return conn.execute("SELECT * FROM notifications ORDER BY created_at DESC LIMIT 50").fetchall()
