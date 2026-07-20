"""Enqueues N moving-average jobs via RQ and times completion.

Usage:
    python -m rq_app.producer --n 200 --points 2000 --window 20
"""
import argparse
import os
import sys
import time
from collections import Counter

sys.path.insert(0, os.path.abspath(os.path.join(os.path.dirname(__file__), "..")))

from rq_app.rq_conn import queue
from rq_app.tasks import analyze_symbol_task
from common.data_gen import generate_symbols


def run(n: int, points: int, window: int, poll_interval: float = 0.05) -> dict:
    symbols = generate_symbols(n, n_points=points)

    enqueue_start = time.perf_counter()
    jobs = [
        queue.enqueue(analyze_symbol_task, symbol, prices, window)
        for symbol, prices in symbols
    ]
    enqueue_end = time.perf_counter()

    pending = set(job.id for job in jobs)
    results = []
    while pending:
        time.sleep(poll_interval)
        for job in list(jobs):
            if job.id not in pending:
                continue
            job.refresh()
            if job.is_finished:
                results.append(job.result)
                pending.discard(job.id)
            elif job.is_failed:
                raise RuntimeError(f"job {job.id} failed: {job.exc_info}")
    completion_end = time.perf_counter()

    workers = Counter(r["worker"] for r in results)
    total_time = completion_end - enqueue_start
    return {
        "framework": "rq",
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
