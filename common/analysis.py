"""Pure-Python financial analysis functions shared by both prototypes.

Deliberately implemented as plain Python loops (not numpy-vectorized) so each
job represents a non-trivial, comparable amount of CPU work -- this keeps the
queueing-overhead-vs-compute-time ratio realistic for benchmarking.
"""
import random


def simple_moving_average(prices: list, window: int) -> list:
    if window <= 0 or window > len(prices):
        raise ValueError("window must be between 1 and len(prices)")
    result = []
    running_sum = sum(prices[:window])
    result.append(running_sum / window)
    for i in range(window, len(prices)):
        running_sum += prices[i] - prices[i - window]
        result.append(running_sum / window)
    return result


def exponential_moving_average(prices: list, window: int) -> list:
    if window <= 0 or window > len(prices):
        raise ValueError("window must be between 1 and len(prices)")
    alpha = 2.0 / (window + 1)
    ema = [prices[0]]
    for price in prices[1:]:
        ema.append(alpha * price + (1 - alpha) * ema[-1])
    return ema


def analyze_symbol(symbol: str, prices: list, window: int) -> dict:
    """The 'job body' both frameworks execute: SMA + EMA over a price series."""
    sma = simple_moving_average(prices, window)
    ema = exponential_moving_average(prices, window)
    return {
        "symbol": symbol,
        "n_points": len(prices),
        "window": window,
        "sma_last": sma[-1],
        "ema_last": ema[-1],
    }


def maybe_fail(fail_rate: float, label: str) -> None:
    """Raise a RuntimeError fail_rate of the time; used by the retry demo.

    Uses true randomness (not seeded) so repeated retries of the same job
    have independent odds of failing, letting the demo show eventual success.
    """
    if random.random() < fail_rate:
        raise RuntimeError(f"simulated transient failure for {label}")
