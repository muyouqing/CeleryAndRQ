"""Enqueues N moving-average jobs via Celery and times completion.

Usage:
    python -m celery_app.producer --n 200 --points 2000 --window 20
"""
import argparse
import os
import sys
import time
from collections import Counter

sys.path.insert(0, os.path.abspath(os.path.join(os.path.dirname(__file__), "..")))

from celery_app.tasks import analyze_symbol_task
from common.data_gen import generate_symbols


def run(n: int, points: int, window: int) -> dict:
    symbols = generate_symbols(n, n_points=points)

    enqueue_start = time.perf_counter()
    async_results = [
        analyze_symbol_task.delay(symbol, prices, window) for symbol, prices in symbols
    ]
    enqueue_end = time.perf_counter()

    results = [r.get(timeout=120) for r in async_results]
    completion_end = time.perf_counter()

    workers = Counter(r["worker"] for r in results)
    total_time = completion_end - enqueue_start
    return {
        "framework": "celery",
        "n_jobs": n,
        "enqueue_seconds": round(enqueue_end - enqueue_start, 4),
        "total_seconds": round(total_time, 4),
        "jobs_per_sec": round(n / total_time, 2) if total_time > 0 else None,
        "workers_used": dict(workers),
    }


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--n", type=int, default=200)
    parser.add_argument("--points", type=int, default=2000)
    parser.add_argument("--window", type=int, default=20)
    args = parser.parse_args()

    stats = run(args.n, args.points, args.window)
    print(stats)
