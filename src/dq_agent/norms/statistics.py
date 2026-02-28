"""Statistical functions for computing data quality norm bounds."""

from __future__ import annotations

import math


def compute_row_count_bounds(
    mean: float,
    stddev: float,
    tolerance: float = 0.15,
) -> tuple[int, int]:
    """Compute min/max row count thresholds.

    Uses a hybrid approach:
    - If stddev is meaningful (> 0), use mean +/- (tolerance * mean + 1 stddev)
    - Otherwise fall back to a simple percentage tolerance

    Returns (min_threshold, max_threshold) as integers, clamped to >= 0.
    """
    if mean <= 0:
        return (0, 0)

    pct_margin = tolerance * mean

    if stddev > 0:
        margin = max(pct_margin, stddev)
    else:
        margin = pct_margin

    min_val = max(0, math.floor(mean - margin))
    max_val = math.ceil(mean + margin)

    return (min_val, max_val)


def compute_null_threshold(
    observed_max_rate: float,
    margin: float = 0.05,
) -> float:
    """Compute the null rate threshold.

    Allows observed_max_rate + margin, capped at 1.0.
    """
    if observed_max_rate < 0:
        observed_max_rate = 0.0

    threshold = min(1.0, observed_max_rate + margin)
    return round(threshold, 4)


def compute_freshness_bounds(
    mean_interval_seconds: float,
    tolerance: float = 1.5,
) -> float:
    """Compute the maximum acceptable freshness interval.

    Returns mean_interval * tolerance in seconds.
    """
    if mean_interval_seconds <= 0:
        return 0.0

    return round(mean_interval_seconds * tolerance, 1)


def compute_mean(values: list[float]) -> float:
    """Compute arithmetic mean."""
    if not values:
        return 0.0
    return sum(values) / len(values)


def compute_stddev(values: list[float]) -> float:
    """Compute sample standard deviation."""
    if len(values) < 2:
        return 0.0
    mean = compute_mean(values)
    variance = sum((x - mean) ** 2 for x in values) / (len(values) - 1)
    return math.sqrt(variance)


def assess_confidence(sample_count: int, min_samples: int = 7) -> float:
    """Assess confidence level based on sample count.

    Returns a value between 0.0 and 1.0:
    - < min_samples/2: 0.3 (low confidence)
    - < min_samples: 0.6 (medium confidence)
    - >= min_samples: 1.0 (high confidence)
    """
    if sample_count < min_samples // 2:
        return 0.3
    if sample_count < min_samples:
        return 0.6
    return 1.0
