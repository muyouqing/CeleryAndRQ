"""Synthetic financial data generator.

Produces deterministic random-walk price series that stand in for a stock's
historical closing prices, so both the Celery and RQ prototypes can be
benchmarked against identical dummy workloads.
"""
import random


def generate_price_series(symbol: str, n_points: int, seed: int = 0) -> list:
    """Deterministic random-walk price series for a given symbol."""
    rng = random.Random(f"{symbol}-{seed}")
    price = 100.0
    series = [price]
    for _ in range(n_points - 1):
        price += rng.uniform(-1.0, 1.0)
        price = max(price, 0.01)
        series.append(price)
    return series


def generate_symbols(n: int, n_points: int = 2000, seed: int = 0) -> list:
    """Generate n fake ticker symbols, each with its own price series."""
    symbols = []
    for i in range(n):
        symbol = f"SYM{i:04d}"
        prices = generate_price_series(symbol, n_points, seed=seed)
        symbols.append((symbol, prices))
    return symbols
