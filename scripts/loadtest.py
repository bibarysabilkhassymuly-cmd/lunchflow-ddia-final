"""Standalone concurrent load test script for LunchFlow."""
from __future__ import annotations

import concurrent.futures
import json
import sys
import time
import urllib.request

BASE_URL = sys.argv[1] if len(sys.argv) > 1 else "http://localhost:18001"
TOTAL = int(sys.argv[2]) if len(sys.argv) > 2 else 60
CONCURRENCY = int(sys.argv[3]) if len(sys.argv) > 3 else 12


def main() -> None:
    print(f"Running load test on {BASE_URL} | total={TOTAL} concurrency={CONCURRENCY}")
    res = urllib.request.Request(
        f"{BASE_URL}/loadtest?total_requests={TOTAL}&concurrency={CONCURRENCY}",
        data=b"{}",
        headers={"Content-Type": "application/json"},
        method="POST",
    )
    t0 = time.perf_counter()
    with urllib.request.urlopen(res, timeout=60) as resp:
        data = json.loads(resp.read().decode("utf-8"))
    print(json.dumps(data, indent=2))
    print(f"Wall time: {round((time.perf_counter() - t0) * 1000, 1)} ms")


if __name__ == "__main__":
    main()
