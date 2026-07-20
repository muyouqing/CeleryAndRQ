"""Reliability demo: kill -9 a worker mid-task and observe whether the
in-flight job gets redelivered to a second worker.

Usage:
    python -m benchmark.crash_demo
"""
import os
import signal
import subprocess
import sys
import time

ROOT = os.path.abspath(os.path.join(os.path.dirname(__file__), ".."))
sys.path.insert(0, ROOT)

import redis as redis_lib

LOG_DIR = os.path.join(ROOT, "results")
SLEEP_SECONDS = 6


def flush_all_dbs():
    for db in (0, 1, 2):
        redis_lib.Redis(host="localhost", port=6379, db=db).flushdb()


def kill_worker_and_children(proc):
    """SIGKILL the worker process AND its direct child, not just the parent.

    Both Celery (prefork pool) and RQ execute the task in a *forked child*
    of the worker process. Killing only the parent PID leaves that child
    running as an orphan that finishes the job on its own -- which looks
    like a false "redelivery" success in this demo, but isn't a real crash.

    Naively killing the parent's process *group* (killpg) is not enough
    either: Celery's ForkPoolWorker child stays in the parent's group (so
    killpg works there), but RQ deliberately puts its work-horse child in
    its *own* new process group (verified by inspecting os.getpgid() of the
    horse mid-job) precisely so the worker and horse can be signaled
    independently -- so killpg on the RQ worker's group never touches the
    horse. Explicitly enumerating and killing child PIDs works for both.
    """
    children = subprocess.run(
        ["pgrep", "-P", str(proc.pid)], capture_output=True, text=True
    ).stdout.split()
    for pid in children:
        try:
            os.kill(int(pid), signal.SIGKILL)
        except ProcessLookupError:
            pass
    proc.kill()


def run_celery_crash_demo():
    from celery_app.tasks import slow_crash_demo_task

    flush_all_dbs()
    log_path = os.path.join(LOG_DIR, "celery_crash_demo.log")
    log_file = open(log_path, "w")
    # worker #1: will be killed mid-task
    proc1 = subprocess.Popen(
        ["celery", "-A", "celery_app.celery_app", "worker", "--loglevel=info",
         "--concurrency=1", "-n", "worker1@%h"],
        cwd=ROOT, stdout=log_file, stderr=subprocess.STDOUT,
        start_new_session=True,
    )
    time.sleep(4)

    async_result = slow_crash_demo_task.delay("CRASH_SYM", SLEEP_SECONDS)
    time.sleep(3)  # let worker1 pick it up and start sleeping
    kill_worker_and_children(proc1)  # SIGKILL parent + forked child: a real crash
    proc1.wait()

    # worker #2: should receive the redelivered task (acks_late=True)
    proc2 = subprocess.Popen(
        ["celery", "-A", "celery_app.celery_app", "worker", "--loglevel=info",
         "--concurrency=1", "-n", "worker2@%h"],
        cwd=ROOT, stdout=log_file, stderr=subprocess.STDOUT,
    )
    time.sleep(4)

    try:
        result = async_result.get(timeout=30)
        outcome = f"REDELIVERED and completed on: {result}"
    except Exception as e:
        outcome = f"LOST / never completed: {e}"
    finally:
        proc2.terminate()
        try:
            proc2.wait(timeout=10)
        except subprocess.TimeoutExpired:
            proc2.kill()
        log_file.close()
    return outcome, log_path


def run_rq_crash_demo():
    from rq_app.rq_conn import queue
    from rq_app.tasks import slow_crash_demo_task

    flush_all_dbs()
    log_path = os.path.join(LOG_DIR, "rq_crash_demo.log")
    log_file = open(log_path, "w")
    proc1 = subprocess.Popen(
        ["rq", "worker", "financial_analysis", "--url", "redis://localhost:6379/2",
         "--name", "worker1"],
        cwd=ROOT, stdout=log_file, stderr=subprocess.STDOUT,
        start_new_session=True,
    )
    time.sleep(3)

    job = queue.enqueue(slow_crash_demo_task, "CRASH_SYM", SLEEP_SECONDS)
    time.sleep(3)
    kill_worker_and_children(proc1)  # SIGKILL parent + forked work-horse: a real crash
    proc1.wait()

    proc2 = subprocess.Popen(
        ["rq", "worker", "financial_analysis", "--url", "redis://localhost:6379/2",
         "--name", "worker2"],
        cwd=ROOT, stdout=log_file, stderr=subprocess.STDOUT,
    )
    time.sleep(3)

    deadline = time.time() + 20
    outcome = None
    while time.time() < deadline:
        job.refresh()
        if job.is_finished:
            outcome = f"REDELIVERED and completed on: {job.result}"
            break
        if job.is_failed:
            outcome = f"marked FAILED: {job.exc_info}"
            break
        time.sleep(0.5)
    if outcome is None:
        outcome = f"LOST: job status stayed '{job.get_status()}' -- never redelivered to worker2"

    proc2.terminate()
    try:
        proc2.wait(timeout=10)
    except subprocess.TimeoutExpired:
        proc2.kill()
    log_file.close()
    return outcome, log_path


if __name__ == "__main__":
    print("=== Celery worker-crash demo (kill -9 mid-task) ===")
    outcome, log_path = run_celery_crash_demo()
    print(outcome)
    print(f"(worker log: {log_path})\n")

    print("=== RQ worker-crash demo (kill -9 mid-task) ===")
    outcome, log_path = run_rq_crash_demo()
    print(outcome)
    print(f"(worker log: {log_path})\n")
