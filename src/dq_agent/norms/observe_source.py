"""Astro Observe Asset Catalog data source for norm calculation."""

from __future__ import annotations

from typing import Any

from dq_agent.clients.http import AsyncHTTPClient
from dq_agent.models import ColumnProfile, NormSet, RowCountNorm, NullRateNorm, SchemaNorm
from dq_agent.norms.statistics import (
    compute_mean,
    compute_stddev,
    compute_row_count_bounds,
    compute_null_threshold,
    assess_confidence,
)


class ObserveSource:
    """Fetches historical metrics from Astro Observe Asset Catalog."""

    def __init__(self, http_client: AsyncHTTPClient) -> None:
        self._http = http_client

    async def fetch_norms(
        self,
        dataset_name: str,
        lookback_days: int = 30,
        row_count_tolerance: float = 0.15,
        null_tolerance: float = 0.05,
    ) -> NormSet | None:
        """Fetch dataset metrics from Observe and compute norms."""
        try:
            metrics = await self._fetch_dataset_metrics(dataset_name, lookback_days)
        except Exception:
            return None

        if not metrics:
            return None

        norm_set = NormSet(dataset=dataset_name, source="observe")

        # Row count norms
        row_counts = [m.get("row_count", 0) for m in metrics if "row_count" in m]
        if row_counts:
            mean = compute_mean([float(r) for r in row_counts])
            stddev = compute_stddev([float(r) for r in row_counts])
            min_t, max_t = compute_row_count_bounds(mean, stddev, row_count_tolerance)
            norm_set.row_count = RowCountNorm(
                mean=mean,
                stddev=stddev,
                min_threshold=min_t,
                max_threshold=max_t,
                sample_count=len(row_counts),
            )

        # Null rate norms
        null_rates_by_col: dict[str, list[float]] = {}
        for m in metrics:
            for col_name, rate in m.get("null_rates", {}).items():
                null_rates_by_col.setdefault(col_name, []).append(float(rate))

        for col_name, rates in null_rates_by_col.items():
            max_rate = max(rates)
            threshold = compute_null_threshold(max_rate, null_tolerance)
            norm_set.null_rates.append(NullRateNorm(
                column_name=col_name,
                observed_max_rate=max_rate,
                threshold=threshold,
                sample_count=len(rates),
            ))

        # Confidence assessment
        sample_counts = [len(row_counts)] + [len(r) for r in null_rates_by_col.values()]
        min_samples = min(sample_counts) if sample_counts else 0
        norm_set.confidence = assess_confidence(min_samples)

        if norm_set.confidence < 0.6:
            norm_set.warnings.append(
                f"Low sample count ({min_samples}) — norms may be unreliable"
            )

        return norm_set

    async def _fetch_dataset_metrics(
        self,
        dataset_name: str,
        lookback_days: int,
    ) -> list[dict[str, Any]]:
        """Fetch historical metrics for a dataset from the Observe API."""
        response = await self._http.get(
            "/v1alpha1/assets/metrics",
            params={
                "asset_name": dataset_name,
                "lookback_days": lookback_days,
            },
        )
        return response.get("metrics", []) if isinstance(response, dict) else []
