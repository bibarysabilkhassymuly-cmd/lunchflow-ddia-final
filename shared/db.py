"""PostgreSQL Primary & Streaming Replica connection pools, ACID transactions, and CQRS reads."""
from __future__ import annotations

import os
import random
import time
from contextlib import contextmanager
from typing import Any, Callable, Iterator, TypeVar

import psycopg
from psycopg.rows import dict_row
from psycopg_pool import ConnectionPool

T = TypeVar("T")

PRIMARY_DSN = os.getenv(
    "PG_PRIMARY_DSN",
    "postgresql://lunchflow:lunchflow_secret@localhost:15432/lunchflow",
)
REPLICA_DSN = os.getenv("PG_REPLICA_DSN", PRIMARY_DSN)

_primary_pool: ConnectionPool | None = None
_replica_pool: ConnectionPool | None = None


def get_primary_pool() -> ConnectionPool:
    global _primary_pool
    if _primary_pool is None:
        _primary_pool = ConnectionPool(
            PRIMARY_DSN, min_size=2, max_size=20, kwargs={"row_factory": dict_row}
        )
    return _primary_pool


def get_replica_pool() -> ConnectionPool:
    global _replica_pool
    if _replica_pool is None:
        _replica_pool = ConnectionPool(
            REPLICA_DSN, min_size=2, max_size=20, kwargs={"row_factory": dict_row}
        )
    return _replica_pool


@contextmanager
def with_transaction(isolation: str = "REPEATABLE READ") -> Iterator[psycopg.Connection]:
    """Single-attempt ACID PostgreSQL transaction context manager."""
    allowed = {"READ COMMITTED", "REPEATABLE READ", "SERIALIZABLE"}
    iso = isolation if isolation in allowed else "REPEATABLE READ"
    with get_primary_pool().connection() as conn:
        try:
            conn.execute(f"BEGIN ISOLATION LEVEL {iso}")
            yield conn
            conn.commit()
        except Exception:
            conn.rollback()
            raise


def run_in_transaction(fn: Callable[[psycopg.Connection], T], isolation: str = "REPEATABLE READ") -> T:
    """Runs fn(conn) in an ACID transaction with automatic retry on SQLSTATE 40001."""
    allowed = {"READ COMMITTED", "REPEATABLE READ", "SERIALIZABLE"}
    iso = isolation if isolation in allowed else "REPEATABLE READ"
    max_attempts = 8 if iso in {"REPEATABLE READ", "SERIALIZABLE"} else 1

    last_err: Exception | None = None
    for attempt in range(1, max_attempts + 1):
        try:
            with with_transaction(iso) as conn:
                return fn(conn)
        except psycopg.Error as exc:
            last_err = exc
            if exc.sqlstate == "40001" and attempt < max_attempts:
                time.sleep(random.uniform(0.01, 0.03 * attempt))
                continue
            raise
    assert last_err is not None
    raise last_err


def query_replica(
    sql: str,
    params: tuple[Any, ...] = (),
    read_your_own_writes: bool = False,
) -> tuple[list[dict[str, Any]], str]:
    """CQRS Read helper: routes reads to Streaming Replica, or falls back to Primary if LSN lags."""
    try:
        if read_your_own_writes:
            with get_primary_pool().connection() as pconn:
                lsn_row = pconn.execute("SELECT pg_current_wal_lsn()::text AS lsn").fetchone()
                target_lsn = lsn_row["lsn"] if lsn_row else None

            if target_lsn:
                with get_replica_pool().connection() as rconn:
                    check = rconn.execute(
                        "SELECT pg_is_in_recovery() AND pg_last_wal_replay_lsn() >= %s::pg_lsn AS ok",
                        (target_lsn,),
                    ).fetchone()
                    if not check or not check["ok"]:
                        with get_primary_pool().connection() as pconn2:
                            return pconn2.execute(sql, params).fetchall(), "primary"

        with get_replica_pool().connection() as rconn:
            return rconn.execute(sql, params).fetchall(), "replica"
    except Exception:
        with get_primary_pool().connection() as pconn:
            return pconn.execute(sql, params).fetchall(), "primary"
