"""Runtime checks for optional compute dependencies."""

import numpy as np
from numba import njit


@njit(cache=True)
def _sum_values(values: np.ndarray) -> float:
    total = 0.0
    for value in values:
        total += value
    return total


def numba_smoke() -> float:
    """Compile and execute a tiny Numba kernel; returns 45.0 on success."""
    return float(_sum_values(np.arange(10, dtype=np.float64)))
