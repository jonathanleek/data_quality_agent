"""Norm Calculator orchestrator — tries multiple data sources to compute norms."""

from __future__ import annotations

from rich.console import Console

from dq_agent.auth.manager import AuthManager
from dq_agent.clients.http import AsyncHTTPClient
from dq_agent.config import DQConfig
from dq_agent.models import DAGProfile, DatasetProfile, NormSet
from dq_agent.norms.observe_source import ObserveSource
from dq_agent.norms.openlineage_source import OpenLineageSource
from dq_agent.norms.warehouse_source import WarehouseSource

console = Console()


class NormCalculator:
    """Orchestrates norm calculation across data sources.

    Priority cascade: Observe -> OpenLineage -> Warehouse INFORMATION_SCHEMA.
    Merges partial results from multiple sources.
    """

    def __init__(self, config: DQConfig) -> None:
        self._config = config
        self._auth = AuthManager(config.connections)
        self._warehouse = WarehouseSource()

    async def compute_norms(
        self,
        profiles: list[DAGProfile],
    ) -> dict[str, NormSet]:
        """Compute norms for all datasets found in the analyzed DAG profiles.

        Returns a mapping of dataset fully-qualified name to NormSet.
        """
        all_datasets: list[DatasetProfile] = []
        for profile in profiles:
            all_datasets.extend(profile.datasets)

        if not all_datasets:
            console.print("[yellow]No datasets found to compute norms for[/yellow]")
            return {}

        norms: dict[str, NormSet] = {}

        for dataset in all_datasets:
            ds_config = self._config.get_dataset_config(dataset.fully_qualified_name)
            norm_set = await self._compute_for_dataset(dataset, ds_config)
            if norm_set:
                norms[dataset.fully_qualified_name] = norm_set
                console.print(
                    f"  [green]Computed norms for {dataset.fully_qualified_name}[/green]"
                    f" (confidence: {norm_set.confidence:.0%}, source: {norm_set.source})"
                )

        return norms

    async def _compute_for_dataset(
        self,
        dataset: DatasetProfile,
        ds_config: object,
    ) -> NormSet | None:
        """Try each source in priority order for a single dataset."""
        lookback = getattr(ds_config, "lookback_days", 30)
        row_tol = getattr(ds_config, "row_count_tolerance", 0.15)
        null_tol = getattr(ds_config, "null_tolerance", 0.05)
        fresh_tol = getattr(ds_config, "freshness_tolerance", 1.5)

        # 1. Try Astro Observe
        observe_norms = await self._try_observe(
            dataset.fully_qualified_name, lookback, row_tol, null_tol
        )
        if observe_norms and observe_norms.confidence >= 0.6:
            return observe_norms

        # 2. Try OpenLineage
        ol_norms = await self._try_openlineage(
            dataset.fully_qualified_name, lookback, row_tol, null_tol, fresh_tol
        )
        if ol_norms and ol_norms.confidence >= 0.6:
            # Merge with observe if partial
            if observe_norms:
                return self._merge_norms(observe_norms, ol_norms)
            return ol_norms

        # 3. Fall back to warehouse metadata (generates queries only)
        wh_norms = self._warehouse.build_norms_from_metadata(
            dataset_name=dataset.fully_qualified_name,
            columns=[
                {"COLUMN_NAME": c.name, "DATA_TYPE": c.data_type or "", "IS_NULLABLE": "YES" if c.is_nullable else "NO"}
                for c in dataset.columns
            ] if dataset.columns else None,
        )

        # Merge with any partial results from earlier sources
        if observe_norms or ol_norms:
            partial = observe_norms or ol_norms
            assert partial is not None
            return self._merge_norms(partial, wh_norms)

        return wh_norms

    async def _try_observe(
        self,
        dataset_name: str,
        lookback: int,
        row_tol: float,
        null_tol: float,
    ) -> NormSet | None:
        try:
            token = self._auth.get_astro_token()
            async with AsyncHTTPClient(
                base_url="https://api.astronomer.io",
                token=token,
            ) as http:
                source = ObserveSource(http)
                return await source.fetch_norms(
                    dataset_name, lookback, row_tol, null_tol
                )
        except Exception:
            return None

    async def _try_openlineage(
        self,
        dataset_name: str,
        lookback: int,
        row_tol: float,
        null_tol: float,
        fresh_tol: float,
    ) -> NormSet | None:
        ol_url = self._auth.get_openlineage_url()
        if not ol_url:
            return None

        try:
            ol_token = self._auth.get_openlineage_token()
            async with AsyncHTTPClient(base_url=ol_url, token=ol_token) as http:
                source = OpenLineageSource(http)
                return await source.fetch_norms(
                    namespace="default",
                    dataset_name=dataset_name,
                    lookback_days=lookback,
                    row_count_tolerance=row_tol,
                    null_tolerance=null_tol,
                    freshness_tolerance=fresh_tol,
                )
        except Exception:
            return None

    @staticmethod
    def _merge_norms(primary: NormSet, secondary: NormSet) -> NormSet:
        """Merge two NormSets, preferring the primary for overlapping data."""
        merged = primary.model_copy(deep=True)

        if not merged.row_count and secondary.row_count:
            merged.row_count = secondary.row_count
        if not merged.null_rates and secondary.null_rates:
            merged.null_rates = secondary.null_rates
        if not merged.freshness and secondary.freshness:
            merged.freshness = secondary.freshness
        if not merged.schema_norm and secondary.schema_norm:
            merged.schema_norm = secondary.schema_norm

        # Confidence is the minimum of both
        merged.confidence = min(primary.confidence, secondary.confidence)
        merged.warnings = list(set(primary.warnings + secondary.warnings))

        return merged
