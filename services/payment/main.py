"""LunchFlow Payment Service — FastAPI Endpoints + Lifecycle for Consumer & Outbox Producer."""
from __future__ import annotations

import threading
from typing import Any

from fastapi import FastAPI, HTTPException

from services.payment.consumer import make_payment_event_handler
from shared.db import get_primary_pool
from shared.eda import configure_logging
from shared.kafka_consumer import start_consumer
from shared.kafka_producer import start_outbox_relay
from shared.patterns import CircuitBreaker, LamportClock

SERVICE = "payment-service"
logger = configure_logging(SERVICE)
lamport = LamportClock()
gateway_breaker = CircuitBreaker("external-kaspi-gateway", failure_threshold=3, reset_timeout_sec=10.0)

chaos_state: dict[str, Any] = {"fail_next": 0, "gateway_outage": False, "poison_event_ids": set()}
stats: dict[str, Any] = {"outbox_published": 0, "processed": 0, "refunded": 0}

consumer_stop: threading.Event | None = None
consumer_thread: threading.Thread | None = None
relay_stop: threading.Event | None = None
relay_thread: threading.Thread | None = None

app = FastAPI(title="LunchFlow Final — Payment Service", version="2.0.0")


@app.on_event("startup")
def startup() -> None:
    global consumer_stop, consumer_thread, relay_stop, relay_thread
    relay_stop, relay_thread = start_outbox_relay(logger, stats)
    consumer_stop, consumer_thread = start_consumer(
        topics=["orders.events", "kitchen.events"],
        group_id="payment-service-events",
        handler=make_payment_event_handler(lamport, gateway_breaker, chaos_state, stats, logger),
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
    return {
        "service": SERVICE,
        "status": "degraded" if chaos_state["gateway_outage"] else "ok",
        "processed": stats["processed"],
        "refunded": stats["refunded"],
        "gateway_breaker": gateway_breaker.snapshot(),
        "chaos": {
            "fail_next": chaos_state["fail_next"],
            "gateway_outage": chaos_state["gateway_outage"],
            "poison_events_tracked": len(chaos_state["poison_event_ids"]),
        },
    }


@app.get("/ping")
def ping() -> dict[str, str]:
    if chaos_state["gateway_outage"]:
        raise HTTPException(status_code=503, detail="payment-service simulated outage active")
    return {"status": "ok"}


@app.post("/chaos")
def set_chaos(body: dict[str, Any]) -> dict[str, Any]:
    if "fail_next" in body:
        chaos_state["fail_next"] = max(0, int(body["fail_next"]))
    if "gateway_outage" in body:
        chaos_state["gateway_outage"] = bool(body["gateway_outage"])
        if not chaos_state["gateway_outage"]:
            gateway_breaker.reset()
    return {
        "chaos": {
            "fail_next": chaos_state["fail_next"],
            "gateway_outage": chaos_state["gateway_outage"],
            "poison_events_tracked": len(chaos_state["poison_event_ids"]),
        },
        "gateway_breaker": gateway_breaker.snapshot(),
    }


@app.get("/payments")
def list_payments() -> list[dict[str, Any]]:
    with get_primary_pool().connection() as conn:
        return conn.execute("SELECT * FROM payments ORDER BY processed_at DESC LIMIT 50").fetchall()
