import os
import socket
import sys
import time

sys.path.insert(0, os.path.abspath(os.path.join(os.path.dirname(__file__), "..")))

from celery_app.celery_app import app
from common.analysis import analyze_symbol, maybe_fail


@app.task(name="analyze_symbol_task")
def analyze_symbol_task(symbol: str, prices: list, window: int) -> dict:
    result = analyze_symbol(symbol, prices, window)
    result["worker"] = f"{socket.gethostname()}-{os.getpid()}"
    return result


@app.task(
    name="flaky_analyze_symbol_task",
    bind=True,
    autoretry_for=(RuntimeError,),
    retry_backoff=True,
    retry_backoff_max=4,
    retry_jitter=False,
    max_retries=3,
)
def flaky_analyze_symbol_task(self, symbol: str, prices: list, window: int, fail_rate: float) -> dict:
    print(f"[celery] attempt {self.request.retries + 1} for {symbol}", flush=True)
    maybe_fail(fail_rate, label=symbol)
    result = analyze_symbol(symbol, prices, window)
    result["worker"] = f"{socket.gethostname()}-{os.getpid()}"
    result["attempts"] = self.request.retries + 1
    return result


@app.task(name="slow_crash_demo_task")
def slow_crash_demo_task(symbol: str, seconds: float) -> dict:
    """Sleeps to give us a window to kill -9 the worker mid-task."""
    print(f"[celery] starting slow task for {symbol}, pid={os.getpid()}", flush=True)
    time.sleep(seconds)
    return {"symbol": symbol, "worker": f"{socket.gethostname()}-{os.getpid()}"}
