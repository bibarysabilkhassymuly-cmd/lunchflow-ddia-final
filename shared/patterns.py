"""Core distributed systems patterns: Lamport Clock, Consistent Hashing, Circuit Breaker, Retry."""
from __future__ import annotations

import bisect
import hashlib
import random
import threading
import time
from typing import Callable, TypeVar

T = TypeVar("T")


class LamportClock:
    """Thread-safe Lamport logical clock for causal event ordering across services."""

    def __init__(self, initial: int = 0) -> None:
        self._lock = threading.Lock()
        self._counter = initial

    def tick(self) -> int:
        with self._lock:
            self._counter += 1
            return self._counter

    def update(self, remote_clock: int) -> int:
        with self._lock:
            self._counter = max(self._counter, int(remote_clock)) + 1
            return self._counter

    def current(self) -> int:
        with self._lock:
            return self._counter


class ConsistentHashRing:
    """Consistent Hashing Ring with virtual nodes to minimize key movement on shard scaling."""

    def __init__(self, nodes: list[str] | None = None, virtual_nodes: int = 64) -> None:
        self.virtual_nodes = virtual_nodes
        self._nodes: set[str] = set()
        self._hashes: list[int] = []
        self._ring: dict[int, str] = {}
        for node in (nodes or []):
            self.add_node(node)

    @staticmethod
    def _hash(key: str) -> int:
        return int.from_bytes(hashlib.sha256(key.encode("utf-8")).digest()[:4], "big")

    def add_node(self, node: str) -> None:
        if node in self._nodes:
            return
        self._nodes.add(node)
        for i in range(self.virtual_nodes):
            h = self._hash(f"{node}#vnode-{i}")
            if h not in self._ring:
                self._ring[h] = node
                bisect.insort(self._hashes, h)

    def remove_node(self, node: str) -> None:
        if node not in self._nodes:
            return
        self._nodes.remove(node)
        self._ring = {h: n for h, n in self._ring.items() if n != node}
        self._hashes = sorted(self._ring.keys())

    def get_node(self, key: str) -> str:
        if not self._hashes:
            raise ValueError("ConsistentHashRing is empty")
        h = self._hash(key)
        idx = bisect.bisect_left(self._hashes, h)
        if idx == len(self._hashes):
            idx = 0
        return self._ring[self._hashes[idx]]

    def get_shard_id(self, key: str) -> int:
        node = self.get_node(key)
        ordered = sorted(self._nodes)
        return ordered.index(node)

    def get_distribution(self, keys: list[str]) -> dict[str, int]:
        counts = {n: 0 for n in sorted(self._nodes)}
        for k in keys:
            target = self.get_node(k)
            counts[target] = counts.get(target, 0) + 1
        return counts


class CircuitBreaker:
    """Thread-safe Circuit Breaker (CLOSED -> OPEN -> HALF_OPEN) to stop cascading failures."""

    def __init__(
        self,
        name: str,
        failure_threshold: int = 3,
        reset_timeout_sec: float = 10.0,
        half_open_successes: int = 2,
    ) -> None:
        self.name = name
        self.failure_threshold = failure_threshold
        self.reset_timeout_sec = reset_timeout_sec
        self.half_open_successes = half_open_successes

        self._lock = threading.Lock()
        self.state = "CLOSED"
        self.failure_count = 0
        self.half_open_ok = 0
        self.total_failures = 0
        self.total_successes = 0
        self.total_rejected = 0
        self.opened_at = 0.0

    def execute(self, fn: Callable[[], T]) -> T:
        with self._lock:
            if self.state == "OPEN":
                if (time.monotonic() - self.opened_at) >= self.reset_timeout_sec:
                    self.state = "HALF_OPEN"
                    self.half_open_ok = 0
                else:
                    self.total_rejected += 1
                    raise RuntimeError(f"CircuitBreaker[{self.name}] is OPEN; failing fast")

        try:
            result = fn()
        except Exception:
            self._on_failure()
            raise
        self._on_success()
        return result

    def _on_success(self) -> None:
        with self._lock:
            self.total_successes += 1
            if self.state == "HALF_OPEN":
                self.half_open_ok += 1
                if self.half_open_ok >= self.half_open_successes:
                    self.state = "CLOSED"
                    self.failure_count = 0
                    self.half_open_ok = 0
            else:
                self.failure_count = 0

    def _on_failure(self) -> None:
        with self._lock:
            self.total_failures += 1
            self.failure_count += 1
            if self.state == "HALF_OPEN" or self.failure_count >= self.failure_threshold:
                self.state = "OPEN"
                self.opened_at = time.monotonic()
                self.half_open_ok = 0

    def reset(self) -> None:
        with self._lock:
            self.state = "CLOSED"
            self.failure_count = 0
            self.half_open_ok = 0
            self.opened_at = 0.0

    def snapshot(self) -> dict:
        with self._lock:
            return {
                "name": self.name,
                "state": self.state,
                "failure_count": self.failure_count,
                "total_successes": self.total_successes,
                "total_failures": self.total_failures,
                "total_rejected": self.total_rejected,
            }


def retry_with_backoff(
    fn: Callable[[], T],
    max_retries: int = 2,
    base_delay_sec: float = 0.15,
    max_delay_sec: float = 1.5,
) -> T:
    """Retries transient failures using exponential backoff + full jitter."""
    last_err: Exception | None = None
    for attempt in range(max_retries + 1):
        try:
            return fn()
        except Exception as exc:
            last_err = exc
            if attempt == max_retries:
                break
            cap = min(max_delay_sec, base_delay_sec * (2 ** attempt))
            time.sleep(random.uniform(0, cap))
    assert last_err is not None
    raise last_err
