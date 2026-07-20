"""Reliability demo: a task that fails ~70% of the time per attempt, relying
on each framework's built-in retry mechanism to eventually succeed. Captures
real worker logs showing the retry attempts.

Usage:
    python -m benchmark.retry_demo
"""
import os
import subprocess
import sys
import time

ROOT = os.path.abspath(os.path.join(os.path.dirname(__file__), ".."))
sys.path.insert(0, ROOT)

import redis as redis_lib

FAIL_RATE = 0.7
LOG_DIR = os.path.join(ROOT, "results")


def flush_all_dbs():
    for db in (0, 1, 2):
        redis_lib.Redis(host="localhost", port=6379, db=db).flushdb()


def run_celery_retry_demo():
    from celery_app.tasks import flaky_analyze_symbol_task
    from common.data_gen import generate_price_series

    flush_all_dbs()
    log_path = os.path.join(LOG_DIR, "celery_retry_demo.log")
    log_file = open(log_path, "w")
    proc = subprocess.Popen(
        ["celery", "-A", "celery_app.celery_app", "worker", "--loglevel=info", "--concurrency=1"],
        cwd=ROOT, stdout=log_file, stderr=subprocess.STDOUT,
    )
    time.sleep(4)
    try:
        prices = generate_price_series("RETRY_SYM", 200)
        async_result = flaky_analyze_symbol_task.delay("RETRY_SYM", prices, 10, FAIL_RATE)
        try:
            result = async_result.get(timeout=30)
            outcome = f"SUCCESS after {result['attempts']} attempt(s): {result}"
        except Exception as e:
            outcome = f"FAILED permanently after retries exhausted: {e}"
        time.sleep(1)
    finally:
        proc.terminate()
        proc.wait(timeout=10)
        log_file.close()
    return outcome, log_path


def run_rq_retry_demo():
    from rq import Retry
    from rq_app.rq_conn import queue
    from rq_app.tasks import flaky_analyze_symbol_task
    from common.data_gen import generate_price_series

    flush_all_dbs()
    log_path = os.path.join(LOG_DIR, "rq_retry_demo.log")
    log_file = open(log_path, "w")
    # NOTE: --with-scheduler is required here. Without it, a worker executes
    # a delayed retry's *first* enqueue but nothing ever wakes up to run the
    # scheduled re-queue after the retry interval elapses -- discovered by
    # running this demo without the flag first (see README "Reliability"
    # section for details); the job just hangs forever as "scheduled".
    proc = subprocess.Popen(
        ["rq", "worker", "financial_analysis", "--with-scheduler", "--url", "redis://localhost:6379/2"],
        cwd=ROOT, stdout=log_file, stderr=subprocess.STDOUT,
    )
    time.sleep(3)
    try:
        prices = generate_price_series("RETRY_SYM", 200)
        job = queue.enqueue(
            flaky_analyze_symbol_task, "RETRY_SYM", prices, 10, FAIL_RATE,
            retry=Retry(max=3, interval=[1, 2, 4]),
        )
        deadline = time.time() + 30
        while time.time() < deadline:
            job.refresh()
            if job.is_finished:
                outcome = f"SUCCESS: {job.result}"
                break
            if job.is_failed:
                outcome = f"FAILED permanently after retries exhausted: {job.exc_info}"
                break
            time.sleep(0.2)
        else:
            outcome = "TIMED OUT waiting for job"
        time.sleep(1)
    finally:
        proc.terminate()
        proc.wait(timeout=10)
        log_file.close()
    return outcome, log_path


if __name__ == "__main__":
    print("=== Celery retry demo ===")
    outcome, log_path = run_celery_retry_demo()
    print(outcome)
    print(f"(worker log: {log_path})\n")

    print("=== RQ retry demo ===")
    outcome, log_path = run_rq_retry_demo()
    print(outcome)
    print(f"(worker log: {log_path})\n")
