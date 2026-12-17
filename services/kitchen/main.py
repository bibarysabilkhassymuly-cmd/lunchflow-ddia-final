"""LunchFlow Kitchen Service — FastAPI Endpoints + Lifecycle for Consumer & Outbox Producer."""
from __future__ import annotations

import os
import threading
from typing import Any

from fastapi import FastAPI

from services.kitchen.consumer import make_kitchen_event_handler
from shared.db import get_primary_pool
from shared.eda import configure_logging
from shared.kafka_consumer import start_consumer
from shared.kafka_producer import start_outbox_relay
from shared.patterns import LamportClock

SERVICE = "kitchen-service"
PREPARATION_SECONDS = float(os.getenv("PREPARATION_SECONDS", "1"))

logger = configure_logging(SERVICE)
lamport = LamportClock()
stats: dict[str, Any] = {"prepared": 0, "rejected": 0, "outbox_published": 0}

consumer_stop: threading.Event | None = None
consumer_thread: threading.Thread | None = None
relay_stop: threading.Event | None = None
relay_thread: threading.Thread | None = None

app = FastAPI(title="LunchFlow Final — Kitchen Service", version="2.0.0")


@app.on_event("startup")
def startup() -> None:
    global consumer_stop, consumer_thread, relay_stop, relay_thread
    relay_stop, relay_thread = start_outbox_relay(logger, stats)
    consumer_stop, consumer_thread = start_consumer(
        topics=["payments.events"],
        group_id="kitchen-service-payments",
        handler=make_kitchen_event_handler(lamport, PREPARATION_SECONDS, stats, logger),
        logger=logger,
    )


@app.on_event("shutdown")
def shutdown() -> None:
    for ev in (relay_stop, consumer_stop):
        if ev:
            ev.set()
    for th in (relay_thread, consumer_thread):
        if th:
            th.join(timeout=5)


@app.get("/health")
def health() -> dict[str, Any]:
    return {"service": SERVICE, "status": "ok", **stats}


@app.get("/tickets")
def list_tickets() -> list[dict[str, Any]]:
    with get_primary_pool().connection() as conn:
        return conn.execute("SELECT * FROM kitchen_tickets ORDER BY created_at DESC LIMIT 50").fetchall()
