"""Benchmark harness: runs the same batch of jobs through Celery and RQ,
each under 1 worker and 4 workers, and records real measured throughput.

Usage:
    python -m benchmark.run_benchmark --n 200 --points 2000 --window 20
"""
import argparse
import os
import subprocess
import sys
import time

ROOT = os.path.abspath(os.path.join(os.path.dirname(__file__), ".."))
sys.path.insert(0, ROOT)

import redis as redis_lib


def flush_all_dbs():
    for db in (0, 1, 2):
        redis_lib.Redis(host="localhost", port=6379, db=db).flushdb()


def start_celery_workers(concurrency: int):
    proc = subprocess.Popen(
        [
            "celery", "-A", "celery_app.celery_app", "worker",
            "--loglevel=warning", f"--concurrency={concurrency}",
        ],
        cwd=ROOT,
        stdout=subprocess.DEVNULL,
        stderr=subprocess.DEVNULL,
    )
    time.sleep(4)
    return [proc]


def start_rq_workers(num_workers: int):
    procs = []
    for _ in range(num_workers):
        proc = subprocess.Popen(
            ["rq", "worker", "financial_analysis", "--url", "redis://localhost:6379/2"],
            cwd=ROOT,
            stdout=subprocess.DEVNULL,
            stderr=subprocess.DEVNULL,
        )
        procs.append(proc)
    time.sleep(3)
    return procs


def stop_workers(procs):
    for proc in procs:
        proc.terminate()
    for proc in procs:
        try:
            proc.wait(timeout=10)
        except subprocess.TimeoutExpired:
            proc.kill()
            proc.wait()


def run_celery(n, points, window, concurrency):
    from celery_app import producer as celery_producer
    flush_all_dbs()
    procs = start_celery_workers(concurrency)
    try:
        stats = celery_producer.run(n, points, window)
        stats["worker_count"] = concurrency
    finally:
        stop_workers(procs)
    return stats


def run_rq(n, points, window, num_workers):
    from rq_app import producer as rq_producer
    flush_all_dbs()
    procs = start_rq_workers(num_workers)
    try:
        stats = rq_producer.run(n, points, window)
        stats["worker_count"] = num_workers
    finally:
        stop_workers(procs)
    return stats


def format_results_md(rows: list) -> str:
    header = "| Framework | Workers | Jobs | Enqueue (s) | Total (s) | Jobs/sec |\n"
    header += "|---|---|---|---|---|---|\n"
    lines = [header]
    for r in rows:
        lines.append(
            f"| {r['framework']} | {r['worker_count']} | {r['n_jobs']} | "
            f"{r['enqueue_seconds']} | {r['total_seconds']} | {r['jobs_per_sec']} |\n"
        )
    return "".join(lines)


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--n", type=int, default=200)
    parser.add_argument("--points", type=int, default=2000)
    parser.add_argument("--window", type=int, default=20)
    args = parser.parse_args()

    all_results = []

    for concurrency in (1, 4):
        print(f"\n=== Celery, {concurrency} worker(s) ===", flush=True)
        stats = run_celery(args.n, args.points, args.window, concurrency)
        print(stats, flush=True)
        all_results.append(stats)

    for num_workers in (1, 4):
        print(f"\n=== RQ, {num_workers} worker(s) ===", flush=True)
        stats = run_rq(args.n, args.points, args.window, num_workers)
        print(stats, flush=True)
        all_results.append(stats)

    md = format_results_md(all_results)
    out_path = os.path.join(ROOT, "results", "benchmark_results.md")
    with open(out_path, "w") as f:
        f.write("# Benchmark Results\n\n")
        f.write(f"N={args.n} jobs, series length={args.points}, MA window={args.window}\n\n")
        f.write(md)
    print(f"\nWrote {out_path}")
