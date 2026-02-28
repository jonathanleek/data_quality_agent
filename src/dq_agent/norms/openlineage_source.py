"""OpenLineage facet data source for norm calculation."""

from __future__ import annotations

from typing import Any

from dq_agent.clients.http import AsyncHTTPClient
from dq_agent.models import NormSet, RowCountNorm, FreshnessNorm, NullRateNorm
from dq_agent.norms.statistics import (
    compute_mean,
    compute_stddev,
    compute_row_count_bounds,
    compute_null_threshold,
    compute_freshness_bounds,
    assess_confidence,
)


class OpenLineageSource:
    """Fetches historical metrics from OpenLineage run facets."""

    def __init__(self, http_client: AsyncHTTPClient) -> None:
        self._http = http_client

    async def fetch_norms(
        self,
        namespace: str,
        dataset_name: str,
        lookback_days: int = 30,
        row_count_tolerance: float = 0.15,
        null_tolerance: float = 0.05,
        freshness_tolerance: float = 1.5,
    ) -> NormSet | None:
        """Compute norms from OpenLineage dataset facets."""
        try:
            facets = await self._fetch_dataset_facets(namespace, dataset_name)
        except Exception:
            return None

        if not facets:
            return None

        norm_set = NormSet(dataset=dataset_name, source="openlineage")

        # Row count from dataQualityMetrics facets
        row_counts = self._extract_row_counts(facets)
        if row_counts:
            mean = compute_mean(row_counts)
            stddev = compute_stddev(row_counts)
            min_t, max_t = compute_row_count_bounds(mean, stddev, row_count_tolerance)
            norm_set.row_count = RowCountNorm(
                mean=mean,
                stddev=stddev,
                min_threshold=min_t,
                max_threshold=max_t,
                sample_count=len(row_counts),
            )

        # Null rates from column-level facets
        null_data = self._extract_null_rates(facets)
        for col_name, rates in null_data.items():
            max_rate = max(rates)
            threshold = compute_null_threshold(max_rate, null_tolerance)
            norm_set.null_rates.append(NullRateNorm(
                column_name=col_name,
                observed_max_rate=max_rate,
                threshold=threshold,
                sample_count=len(rates),
            ))

        # Freshness from run timestamps
        intervals = self._extract_run_intervals(facets)
        if intervals:
            mean_interval = compute_mean(intervals)
            max_threshold = compute_freshness_bounds(mean_interval, freshness_tolerance)
            norm_set.freshness = FreshnessNorm(
                mean_interval_seconds=mean_interval,
                max_threshold_seconds=max_threshold,
                sample_count=len(intervals),
            )

        sample_count = len(row_counts) if row_counts else 0
        norm_set.confidence = assess_confidence(sample_count)

        return norm_set

    async def _fetch_dataset_facets(
        self,
        namespace: str,
        dataset_name: str,
    ) -> list[dict[str, Any]]:
        """Fetch dataset version facets from OpenLineage API."""
        response = await self._http.get(
            f"/api/v1/namespaces/{namespace}/datasets/{dataset_name}/versions",
        )
        return response if isinstance(response, list) else response.get("versions", [])

    @staticmethod
    def _extract_row_counts(facets: list[dict[str, Any]]) -> list[float]:
        counts = []
        for version in facets:
            dq_facet = version.get("facets", {}).get("dataQualityMetrics", {})
            row_count = dq_facet.get("rowCount")
            if row_count is not None:
                counts.append(float(row_count))
        return counts

    @staticmethod
    def _extract_null_rates(facets: list[dict[str, Any]]) -> dict[str, list[float]]:
        null_data: dict[str, list[float]] = {}
        for version in facets:
            dq_facet = version.get("facets", {}).get("dataQualityMetrics", {})
            for col_metric in dq_facet.get("columnMetrics", {}).values():
                col_name = col_metric.get("name", "")
                null_count = col_metric.get("nullCount")
                total = col_metric.get("count")
                if col_name and null_count is not None and total and total > 0:
                    rate = float(null_count) / float(total)
                    null_data.setdefault(col_name, []).append(rate)
        return null_data

    @staticmethod
    def _extract_run_intervals(facets: list[dict[str, Any]]) -> list[float]:
        """Extract intervals between dataset version timestamps."""
        timestamps = []
        for version in facets:
            ts = version.get("createdAt")
            if ts:
                timestamps.append(ts)

        if len(timestamps) < 2:
            return []

        # Sort and compute intervals (assumes ISO format strings sort correctly)
        timestamps.sort()
        # This is approximate — for precise calculation we'd parse the timestamps
        # For now, return empty and let warehouse source handle freshness
        return []
