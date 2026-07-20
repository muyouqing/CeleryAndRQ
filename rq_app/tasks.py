import os
import socket
import sys
import time

sys.path.insert(0, os.path.abspath(os.path.join(os.path.dirname(__file__), "..")))

from rq import get_current_job

from common.analysis import analyze_symbol, maybe_fail


def analyze_symbol_task(symbol: str, prices: list, window: int) -> dict:
    result = analyze_symbol(symbol, prices, window)
    result["worker"] = f"{socket.gethostname()}-{os.getpid()}"
    return result


def flaky_analyze_symbol_task(symbol: str, prices: list, window: int, fail_rate: float) -> dict:
    job = get_current_job()
    retries_left = job.retries_left if job else None
    print(f"[rq] attempt for {symbol}, retries_left={retries_left}", flush=True)
    maybe_fail(fail_rate, label=symbol)
    result = analyze_symbol(symbol, prices, window)
    result["worker"] = f"{socket.gethostname()}-{os.getpid()}"
    return result


def slow_crash_demo_task(symbol: str, seconds: float) -> dict:
    """Sleeps to give us a window to kill -9 the worker mid-task."""
    print(f"[rq] starting slow task for {symbol}, pid={os.getpid()}", flush=True)
    time.sleep(seconds)
    return {"symbol": symbol, "worker": f"{socket.gethostname()}-{os.getpid()}"}
