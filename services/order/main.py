"""LunchFlow Order Service — FastAPI REST API, Outbox Producer, CQRS Replica Reads & Diagnostics."""
from __future__ import annotations

import concurrent.futures
import hashlib
import json
import os
import threading
import time
import urllib.request
import uuid
from pathlib import Path
from typing import Any, Literal

from fastapi import FastAPI, Header, HTTPException, Query
from fastapi.responses import HTMLResponse
from pydantic import BaseModel, Field

from services.order.consumer import make_order_event_handler
from shared.db import get_primary_pool, get_replica_pool, query_replica, run_in_transaction, with_transaction
from shared.eda import configure_logging
from shared.kafka_consumer import start_consumer, utc_now
from shared.kafka_producer import enqueue_outbox, start_outbox_relay
from shared.patterns import CircuitBreaker, ConsistentHashRing, LamportClock
from shared.proto_codec import compare_json_vs_protobuf, encode_order_created
from shared.redis_locks import increment_sliding_window

SERVICE = "order-service"
PAYMENT_SERVICE_URL = os.getenv("PAYMENT_SERVICE_URL", "http://payment-service:8002")
STATIC_INDEX = Path(__file__).parent / "static" / "index.html"

logger = configure_logging(SERVICE)
lamport = LamportClock()
shard_ring = ConsistentHashRing(["shard-0", "shard-1", "shard-2", "shard-3"], virtual_nodes=64)
payment_breaker = CircuitBreaker("payment-service-http", failure_threshold=3, reset_timeout_sec=10.0)

stats: dict[str, Any] = {"outbox_published": 0, "orders_created": 0}
consumer_stop: threading.Event | None = None
consumer_thread: threading.Thread | None = None
relay_stop: threading.Event | None = None
relay_thread: threading.Thread | None = None


class OrderRequest(BaseModel):
    customer_name: str = Field(min_length=2, max_length=100)
    event_name: str = Field(min_length=2, max_length=120)
    meal: str = Field(min_length=2, max_length=100)
    quantity: int = Field(ge=1, le=500)
    unit_price: float = Field(gt=0, le=1_000_000)
    payment_method: Literal["CARD", "KASPI", "CASH", "TEST_DECLINED"] = "KASPI"
    isolation_mode: Literal["READ COMMITTED", "REPEATABLE READ", "SERIALIZABLE"] = "REPEATABLE READ"
    metadata: dict[str, Any] = Field(default_factory=dict)


app = FastAPI(title="LunchFlow Final — Order & DDIA Control Plane", version="2.0.0")


@app.on_event("startup")
def startup() -> None:
    global consumer_stop, consumer_thread, relay_stop, relay_thread
    relay_stop, relay_thread = start_outbox_relay(logger, stats)
    consumer_stop, consumer_thread = start_consumer(
        topics=["payments.events", "kitchen.events"],
        group_id="order-service-updates",
        handler=make_order_event_handler(lamport, logger),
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


@app.get("/", response_class=HTMLResponse)
def control_panel() -> str:
    if STATIC_INDEX.exists():
        return STATIC_INDEX.read_text(encoding="utf-8")
    return "<h1>LunchFlow API Running</h1><p>Open <a href='/docs'>/docs</a></p>"


@app.get("/health")
def health() -> dict[str, Any]:
    with get_primary_pool().connection() as conn:
        conn.execute("SELECT 1")
    return {
        "service": SERVICE,
        "status": "ok",
        "lamport_clock": lamport.current(),
        "outbox_published": stats["outbox_published"],
        "orders_created": stats["orders_created"],
        "payment_breaker": payment_breaker.snapshot(),
    }


@app.get("/menu")
def list_menu(halal: bool | None = None, read_your_own_writes: bool = False) -> dict[str, Any]:
    if halal is not None:
        rows, served_by = query_replica(
            "SELECT * FROM menu_inventory WHERE metadata @> %s::jsonb ORDER BY meal_name",
            (json.dumps({"halal": halal}),),
            read_your_own_writes=read_your_own_writes,
        )
    else:
        rows, served_by = query_replica(
            "SELECT * FROM menu_inventory ORDER BY meal_name",
            read_your_own_writes=read_your_own_writes,
        )
    return {"items": rows, "served_by": served_by}


@app.post("/orders", status_code=201)
def create_order(
    request: OrderRequest,
    idempotency_key: str | None = Header(default=None, alias="Idempotency-Key"),
) -> dict[str, Any]:
    increment_sliding_window("ratelimit:orders", window_seconds=10)
    idem_key = idempotency_key or str(uuid.uuid4())
    total = round(request.quantity * request.unit_price, 2)
    req_hash = hashlib.sha256(
        json.dumps(
            {
                "customer_name": request.customer_name,
                "event_name": request.event_name,
                "meal": request.meal,
                "quantity": request.quantity,
                "payment_method": request.payment_method,
            },
            sort_keys=True,
        ).encode("utf-8")
    ).hexdigest()

    def _tx(conn):
        existing = conn.execute(
            "SELECT request_hash, response_body FROM idempotency_keys WHERE key = %s FOR UPDATE",
            (idem_key,),
        ).fetchone()
        if existing:
            if existing["request_hash"] != req_hash:
                raise HTTPException(status_code=409, detail="Idempotency-Key reused with different payload")
            cached = dict(existing["response_body"])
            cached["idempotent_replay"] = True
            return cached

        inv = conn.execute(
            "SELECT meal_name, stock_qty, version FROM menu_inventory WHERE meal_name = %s FOR UPDATE",
            (request.meal,),
        ).fetchone()
        if inv is not None:
            if int(inv["stock_qty"]) < request.quantity:
                raise HTTPException(status_code=422, detail=f"Insufficient stock for {request.meal}")
            updated_inv = conn.execute(
                """UPDATE menu_inventory
                   SET stock_qty = stock_qty - %s, version = version + 1, updated_at = NOW()
                   WHERE meal_name = %s AND version = %s
                   RETURNING stock_qty""",
                (request.quantity, request.meal, int(inv["version"])),
            ).fetchone()
            if not updated_inv:
                raise HTTPException(status_code=409, detail="Optimistic concurrency conflict on inventory")

        order_id = str(uuid.uuid4())
        event_id = str(uuid.uuid4())
        clock = lamport.tick()
        shard_id = shard_ring.get_shard_id(request.customer_name)
        occurred_at = utc_now()

        conn.execute(
            """INSERT INTO orders
               (order_id, customer_name, event_name, meal, quantity, unit_price, total,
                payment_method, status, shard_id, lamport_clock, metadata)
               VALUES (%s, %s, %s, %s, %s, %s, %s, %s, 'WAITING_FOR_PAYMENT', %s, %s, %s::jsonb)""",
            (
                order_id,
                request.customer_name,
                request.event_name,
                request.meal,
                request.quantity,
                request.unit_price,
                total,
                request.payment_method,
                shard_id,
                clock,
                json.dumps(request.metadata),
            ),
        )

        event_payload = {
            "event_id": event_id,
            "schema_version": 1,
            "order_id": order_id,
            "customer_name": request.customer_name,
            "event_name": request.event_name,
            "meal": request.meal,
            "quantity": request.quantity,
            "unit_price": request.unit_price,
            "total": total,
            "payment_method": request.payment_method,
            "lamport_clock": clock,
            "occurred_at": occurred_at,
            "metadata_json": json.dumps(request.metadata),
        }
        proto_bytes = encode_order_created(event_payload)
        enqueue_outbox(
            conn=conn,
            aggregate_id=order_id,
            partition_key=order_id,
            topic="orders.events",
            event_type="OrderCreated",
            proto_bytes=proto_bytes,
            payload_json=event_payload,
            event_id=event_id,
        )

        lsn_row = conn.execute("SELECT pg_current_wal_lsn()::text AS lsn").fetchone()
        body = {
            "order_id": order_id,
            "status": "WAITING_FOR_PAYMENT",
            "total": total,
            "shard_id": shard_id,
            "lamport_clock": clock,
            "isolation_mode": request.isolation_mode,
            "protobuf_bytes": len(proto_bytes),
            "primary_lsn": lsn_row["lsn"] if lsn_row else None,
            "idempotency_key": idem_key,
            "idempotent_replay": False,
        }

        conn.execute(
            """INSERT INTO idempotency_keys (key, request_hash, order_id, status_code, response_body)
               VALUES (%s, %s, %s, 201, %s::jsonb)""",
            (idem_key, req_hash, order_id, json.dumps(body)),
        )
        return body

    response_body = run_in_transaction(_tx, request.isolation_mode)

    stats["orders_created"] += 1
    return response_body


@app.get("/orders")
def list_orders(
    limit: int = Query(default=40, ge=1, le=200),
    read_your_own_writes: bool = False,
) -> dict[str, Any]:
    rows, served_by = query_replica(
        "SELECT * FROM orders ORDER BY created_at DESC LIMIT %s",
        (limit,),
        read_your_own_writes=read_your_own_writes,
    )
    return {"orders": rows, "served_by": served_by, "read_your_own_writes": read_your_own_writes}


@app.get("/orders/{order_id}")
def get_order(order_id: str, read_your_own_writes: bool = False) -> dict[str, Any]:
    rows, served_by = query_replica(
        "SELECT * FROM orders WHERE order_id = %s",
        (order_id,),
        read_your_own_writes=read_your_own_writes,
    )
    if not rows:
        raise HTTPException(status_code=404, detail="Order not found")
    return {"order": rows[0], "served_by": served_by}


@app.get("/diagnostics/replication")
def diagnostics_replication() -> dict[str, Any]:
    with get_primary_pool().connection() as conn:
        primary_info = conn.execute(
            "SELECT pg_current_wal_lsn()::text AS primary_lsn, pg_is_in_recovery() AS in_recovery"
        ).fetchone()
        replicas = conn.execute(
            """SELECT client_addr::text, state, sync_state,
                      sent_lsn::text, write_lsn::text, replay_lsn::text,
                      COALESCE(pg_wal_lsn_diff(sent_lsn, replay_lsn), 0)::bigint AS lag_bytes
               FROM pg_stat_replication"""
        ).fetchall()

    replica_probe: dict[str, Any] = {"status": "offline"}
    try:
        with get_replica_pool().connection() as rconn:
            rep = rconn.execute(
                """SELECT pg_is_in_recovery() AS in_recovery,
                          pg_last_wal_replay_lsn()::text AS replay_lsn,
                          pg_last_wal_receive_lsn()::text AS receive_lsn"""
            ).fetchone()
            replica_probe = {"status": "online", **(rep or {})}
    except Exception as exc:
        replica_probe = {"status": "offline", "error": str(exc)}

    return {
        "primary": primary_info,
        "streaming_replicas": replicas,
        "replica_probe": replica_probe,
    }


@app.get("/diagnostics/storage")
def diagnostics_storage() -> dict[str, Any]:
    with get_primary_pool().connection() as conn:
        tables = conn.execute(
            """SELECT relname AS table_name, n_live_tup::bigint AS live_rows,
                      pg_size_pretty(pg_total_relation_size(relid)) AS total_size
               FROM pg_stat_user_tables
               WHERE relname LIKE 'orders%'
                  OR relname IN ('menu_inventory', 'payments', 'kitchen_tickets', 'outbox_events', 'processed_events', 'dead_letter_events')
               ORDER BY relname"""
        ).fetchall()

        explain_partition = conn.execute(
            """EXPLAIN (ANALYZE, BUFFERS, FORMAT JSON)
               SELECT * FROM orders WHERE customer_name = 'Aruzhan' ORDER BY created_at DESC LIMIT 10"""
        ).fetchone()

        explain_gin = conn.execute(
            """EXPLAIN (ANALYZE, BUFFERS, FORMAT JSON)
               SELECT * FROM menu_inventory WHERE metadata @> '{"halal": true}'::jsonb"""
        ).fetchone()

        outbox_counts = conn.execute(
            "SELECT status, COUNT(*)::int AS count FROM outbox_events GROUP BY status"
        ).fetchall()

    return {
        "tables_and_partitions": tables,
        "outbox_counts": outbox_counts,
        "explain_partition_pruning": explain_partition["QUERY PLAN"] if explain_partition else None,
        "explain_jsonb_gin": explain_gin["QUERY PLAN"] if explain_gin else None,
    }


@app.get("/benchmarks/encoding")
def benchmark_encoding() -> dict[str, Any]:
    sample = {
        "event_id": str(uuid.uuid4()),
        "schema_version": 1,
        "order_id": str(uuid.uuid4()),
        "customer_name": "Aruzhan K.",
        "event_name": "DDIA Final Defense Lunch",
        "meal": "Plov Combo",
        "quantity": 3,
        "unit_price": 2500.0,
        "total": 7500.0,
        "payment_method": "KASPI",
        "lamport_clock": lamport.current() + 1,
        "occurred_at": utc_now(),
        "metadata_json": '{"table":"A-12","halal":true}',
    }
    return compare_json_vs_protobuf(sample, iterations=500)


@app.get("/partitioning/ring")
def partitioning_ring(nodes: int = Query(default=4, ge=2, le=10)) -> dict[str, Any]:
    node_names = [f"shard-{i}" for i in range(nodes)]
    ring = ConsistentHashRing(node_names, virtual_nodes=64)
    sample_keys = [f"customer-{i}" for i in range(400)]
    dist = ring.get_distribution(sample_keys)

    expanded = ConsistentHashRing(node_names + [f"shard-{nodes}"], virtual_nodes=64)
    moved = sum(1 for k in sample_keys if ring.get_node(k) != expanded.get_node(k))
    return {
        "nodes": node_names,
        "virtual_nodes_per_shard": 64,
        "sample_keys": len(sample_keys),
        "distribution": dist,
        "rebalance_on_add_shard": {
            "moved_keys": moved,
            "moved_percent": round((moved / len(sample_keys)) * 100, 1),
            "ideal_percent": round(100 / (nodes + 1), 1),
        },
    }


@app.post("/diagnostics/fencing-demo")
def fencing_demo() -> dict[str, Any]:
    with get_primary_pool().connection() as conn:
        latest = conn.execute(
            "SELECT payment_id, order_id, fencing_token FROM payments ORDER BY processed_at DESC LIMIT 1"
        ).fetchone()
        if not latest:
            return {"message": "Create at least one order first so a payment exists."}

        cur = int(latest["fencing_token"])
        stale_tok = max(0, cur - 1)
        fresh_tok = cur + 1

        stale_res = conn.execute(
            "UPDATE payments SET fencing_token = %s WHERE payment_id = %s AND fencing_token < %s",
            (stale_tok, latest["payment_id"], stale_tok),
        )
        fresh_res = conn.execute(
            "UPDATE payments SET fencing_token = %s WHERE payment_id = %s AND fencing_token < %s",
            (fresh_tok, latest["payment_id"], fresh_tok),
        )
        conn.commit()

    return {
        "order_id": str(latest["order_id"]),
        "previous_token": cur,
        "stale_worker_attempt": {"token": stale_tok, "rows_updated": stale_res.rowcount, "accepted": stale_res.rowcount > 0},
        "fresh_worker_attempt": {"token": fresh_tok, "rows_updated": fresh_res.rowcount, "accepted": fresh_res.rowcount > 0},
    }


@app.get("/dlq")
def list_dlq() -> dict[str, Any]:
    with get_primary_pool().connection() as conn:
        rows = conn.execute(
            """SELECT id, event_id, source_topic, consumer_group, order_id, event_type,
                      error_message, retry_count, replayed, created_at, replayed_at
               FROM dead_letter_events
               ORDER BY created_at DESC LIMIT 50"""
        ).fetchall()
    return {"events": rows}


@app.post("/dlq/{dlq_id}/replay")
def replay_dlq(dlq_id: str) -> dict[str, Any]:
    with with_transaction("READ COMMITTED") as conn:
        row = conn.execute("SELECT * FROM dead_letter_events WHERE id = %s FOR UPDATE", (dlq_id,)).fetchone()
        if not row:
            raise HTTPException(status_code=404, detail="DLQ record not found")

        new_event_id = str(uuid.uuid4())
        raw = bytes(row["raw_payload"])
        oid = str(row["order_id"] or new_event_id)
        enqueue_outbox(
            conn=conn,
            aggregate_id=oid,
            partition_key=oid,
            topic=row["source_topic"],
            event_type=row["event_type"],
            proto_bytes=raw,
            payload_json={"replayed_from_dlq": dlq_id},
            event_id=new_event_id,
        )
        conn.execute(
            "UPDATE dead_letter_events SET replayed = TRUE, replayed_at = NOW() WHERE id = %s",
            (dlq_id,),
        )
    return {"replayed": True, "dlq_id": dlq_id, "new_outbox_event_id": new_event_id}


@app.post("/chaos/circuit-breaker-test")
def test_payment_circuit_breaker() -> dict[str, Any]:
    def call_ping() -> dict:
        with urllib.request.urlopen(f"{PAYMENT_SERVICE_URL}/ping", timeout=1.5) as resp:
            return json.loads(resp.read().decode("utf-8"))

    try:
        res = payment_breaker.execute(call_ping)
        return {"ok": True, "response": res, "circuit_breaker": payment_breaker.snapshot()}
    except Exception as exc:
        return {"ok": False, "error": str(exc), "circuit_breaker": payment_breaker.snapshot()}


@app.post("/chaos/payment")
def proxy_payment_chaos(body: dict[str, Any]) -> dict[str, Any]:
    req = urllib.request.Request(
        f"{PAYMENT_SERVICE_URL}/chaos",
        data=json.dumps(body).encode("utf-8"),
        headers={"Content-Type": "application/json"},
        method="POST",
    )
    with urllib.request.urlopen(req, timeout=3) as resp:
        data = json.loads(resp.read().decode("utf-8"))
    if body.get("gateway_outage") is False:
        payment_breaker.reset()
    return {"payment_chaos": data, "order_payment_breaker": payment_breaker.snapshot()}


@app.post("/loadtest")
def run_loadtest(total_requests: int = 50, concurrency: int = 10) -> dict[str, Any]:
    total = min(200, max(5, total_requests))
    conc = min(25, max(1, concurrency))
    meals = ["Plov Combo", "Chicken Bento", "Vegan Bowl", "Pasta Alfredo"]
    latencies: list[float] = []
    ok = 0
    failed = 0

    def send_one(idx: int) -> tuple[bool, float]:
        t0 = time.perf_counter()
        payload = json.dumps({
            "customer_name": f"Student-{idx % 12}",
            "event_name": "Exam Load Test",
            "meal": meals[idx % len(meals)],
            "quantity": 1,
            "unit_price": 2200.0,
            "payment_method": "KASPI",
        }).encode("utf-8")
        req = urllib.request.Request(
            "http://127.0.0.1:8001/orders",
            data=payload,
            headers={"Content-Type": "application/json", "Idempotency-Key": f"load-{time.time_ns()}-{idx}"},
            method="POST",
        )
        try:
            with urllib.request.urlopen(req, timeout=5) as resp:
                return resp.status in (200, 201), (time.perf_counter() - t0) * 1000
        except Exception:
            return False, (time.perf_counter() - t0) * 1000

    t_start = time.perf_counter()
    with concurrent.futures.ThreadPoolExecutor(max_workers=conc) as pool:
        for success, ms in pool.map(send_one, range(total)):
            latencies.append(ms)
            if success:
                ok += 1
            else:
                failed += 1
    duration_ms = (time.perf_counter() - t_start) * 1000
    latencies.sort()

    def pct(p: int) -> float:
        i = min(len(latencies) - 1, int((p / 100) * len(latencies)))
        return round(latencies[i], 2)

    return {
        "total_requests": total,
        "concurrency": conc,
        "succeeded": ok,
        "failed": failed,
        "duration_ms": round(duration_ms, 1),
        "rps": round((total / duration_ms) * 1000, 1),
        "p50_ms": pct(50),
        "p95_ms": pct(95),
        "p99_ms": pct(99),
    }
