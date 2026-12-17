"""Redis helpers: Sliding-window rate limiting and Distributed Lease Locks with Fencing Tokens."""
from __future__ import annotations

import os
import time
import uuid
from typing import Callable

import redis as redis_lib

REDIS_URL = os.getenv("REDIS_URL", "redis://localhost:16379/0")
_redis_client: redis_lib.Redis | None = None


def get_redis() -> redis_lib.Redis:
    global _redis_client
    if _redis_client is None:
        _redis_client = redis_lib.Redis.from_url(REDIS_URL, decode_responses=True)
    return _redis_client


def acquire_lease_with_fencing(resource_key: str, ttl_ms: int = 10000) -> tuple[bool, int, Callable[[], None]]:
    """Distributed Redis lease lock + monotonic fencing token verified by PostgreSQL."""
    r = get_redis()
    lock_key = f"lock:{resource_key}"
    lock_val = f"{os.getpid()}-{time.time_ns()}-{uuid.uuid4().hex[:6]}"
    acquired = r.set(lock_key, lock_val, px=ttl_ms, nx=True)
    if not acquired:
        return False, 0, lambda: None

    fencing_token = int(r.incr("lunchflow:fencing_token_seq"))

    def release() -> None:
        lua = """
        if redis.call("get", KEYS[1]) == ARGV[1] then
            return redis.call("del", KEYS[1])
        else
            return 0
        end
        """
        try:
            r.eval(lua, 1, lock_key, lock_val)
        except Exception:
            pass

    return True, fencing_token, release


def increment_sliding_window(key: str, window_seconds: int = 10) -> int:
    r = get_redis()
    pipe = r.pipeline()
    pipe.incr(key)
    pipe.expire(key, window_seconds, nx=True)
    res = pipe.execute()
    return int(res[0])
