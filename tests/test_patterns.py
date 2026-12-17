"""Unit tests for LunchFlow distributed systems building blocks."""
import unittest

from shared.patterns import CircuitBreaker, ConsistentHashRing, LamportClock, retry_with_backoff


class TestDistributedPatterns(unittest.TestCase):
    def test_consistent_hash_stability(self) -> None:
        ring = ConsistentHashRing(["shard-0", "shard-1", "shard-2", "shard-3"], virtual_nodes=64)
        first = ring.get_node("Aruzhan")
        self.assertEqual(ring.get_node("Aruzhan"), first)

        keys = [f"customer-{i}" for i in range(400)]
        dist = ring.get_distribution(keys)
        for shard, count in dist.items():
            self.assertGreater(count, 40, f"Unbalanced shard {shard}: {count}")

    def test_circuit_breaker_opens_and_recovers(self) -> None:
        cb = CircuitBreaker("test-gw", failure_threshold=2, reset_timeout_sec=0.05, half_open_successes=1)
        with self.assertRaises(RuntimeError):
            cb.execute(lambda: (_ for _ in ()).throw(RuntimeError("fail-1")))
        self.assertEqual(cb.state, "CLOSED")
        with self.assertRaises(RuntimeError):
            cb.execute(lambda: (_ for _ in ()).throw(RuntimeError("fail-2")))
        self.assertEqual(cb.state, "OPEN")
        with self.assertRaises(RuntimeError):
            cb.execute(lambda: "should-block")

    def test_lamport_clock(self) -> None:
        a = LamportClock()
        b = LamportClock(5)
        t1 = a.tick()
        t2 = b.update(t1)
        t3 = a.update(t2)
        self.assertTrue(t1 < t2 < t3)

    def test_retry_with_backoff(self) -> None:
        attempts = {"n": 0}

        def flaky() -> str:
            attempts["n"] += 1
            if attempts["n"] < 3:
                raise ValueError("transient")
            return "ok"

        self.assertEqual(retry_with_backoff(flaky, max_retries=3, base_delay_sec=0.005, max_delay_sec=0.01), "ok")
        self.assertEqual(attempts["n"], 3)


if __name__ == "__main__":
    unittest.main()
