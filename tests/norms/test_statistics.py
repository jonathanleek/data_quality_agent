"""Tests for statistical functions."""

from __future__ import annotations

import pytest

from dq_agent.norms.statistics import (
    assess_confidence,
    compute_freshness_bounds,
    compute_mean,
    compute_null_threshold,
    compute_row_count_bounds,
    compute_stddev,
)


class TestComputeRowCountBounds:
    def test_basic_bounds(self):
        min_t, max_t = compute_row_count_bounds(mean=10000, stddev=500, tolerance=0.15)
        assert min_t < 10000
        assert max_t > 10000
        assert min_t >= 0

    def test_zero_mean(self):
        min_t, max_t = compute_row_count_bounds(mean=0, stddev=0)
        assert min_t == 0
        assert max_t == 0

    def test_zero_stddev(self):
        min_t, max_t = compute_row_count_bounds(mean=1000, stddev=0, tolerance=0.10)
        assert min_t == 900
        assert max_t == 1100

    def test_high_variance(self):
        min_t, max_t = compute_row_count_bounds(mean=1000, stddev=500, tolerance=0.15)
        # With high stddev, margin should be at least stddev
        assert max_t - 1000 >= 500

    def test_min_never_negative(self):
        min_t, max_t = compute_row_count_bounds(mean=10, stddev=100, tolerance=0.5)
        assert min_t >= 0


class TestComputeNullThreshold:
    def test_basic_threshold(self):
        threshold = compute_null_threshold(observed_max_rate=0.02, margin=0.05)
        assert threshold == 0.07

    def test_zero_rate(self):
        threshold = compute_null_threshold(observed_max_rate=0.0, margin=0.05)
        assert threshold == 0.05

    def test_caps_at_one(self):
        threshold = compute_null_threshold(observed_max_rate=0.98, margin=0.05)
        assert threshold == 1.0

    def test_negative_rate_clamped(self):
        threshold = compute_null_threshold(observed_max_rate=-0.1, margin=0.05)
        assert threshold == 0.05


class TestComputeFreshnessBounds:
    def test_basic_freshness(self):
        threshold = compute_freshness_bounds(mean_interval_seconds=86400, tolerance=1.5)
        assert threshold == 129600.0

    def test_zero_interval(self):
        threshold = compute_freshness_bounds(mean_interval_seconds=0)
        assert threshold == 0.0


class TestComputeMean:
    def test_basic_mean(self):
        assert compute_mean([1, 2, 3, 4, 5]) == 3.0

    def test_empty_list(self):
        assert compute_mean([]) == 0.0

    def test_single_value(self):
        assert compute_mean([42]) == 42.0


class TestComputeStddev:
    def test_basic_stddev(self):
        stddev = compute_stddev([10, 10, 10, 10])
        assert stddev == 0.0

    def test_varied_data(self):
        stddev = compute_stddev([1, 2, 3, 4, 5])
        assert stddev > 0

    def test_single_value(self):
        assert compute_stddev([42]) == 0.0

    def test_empty_list(self):
        assert compute_stddev([]) == 0.0


class TestAssessConfidence:
    def test_high_confidence(self):
        assert assess_confidence(30) == 1.0

    def test_medium_confidence(self):
        assert assess_confidence(5) == 0.6

    def test_low_confidence(self):
        assert assess_confidence(2) == 0.3

    def test_zero_samples(self):
        assert assess_confidence(0) == 0.3
