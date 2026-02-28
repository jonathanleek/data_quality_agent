"""OpenLineage data fetcher for dataset lineage information."""

from __future__ import annotations

from typing import Any

from dq_agent.clients.http import AsyncHTTPClient
from dq_agent.models import ColumnProfile, DatasetProfile, WarehouseType


class OpenLineageClient:
    """Fetches dataset lineage data from an OpenLineage-compatible API."""

    def __init__(self, http_client: AsyncHTTPClient) -> None:
        self._http = http_client

    async def get_lineage_events(
        self,
        namespace: str,
        job_name: str,
        limit: int = 100,
    ) -> list[dict[str, Any]]:
        """Fetch lineage events for a specific job."""
        params = {"limit": limit}
        response = await self._http.get(
            f"/api/v1/namespaces/{namespace}/jobs/{job_name}/runs",
            params=params,
        )
        return response if isinstance(response, list) else response.get("runs", [])

    async def get_datasets(self, namespace: str) -> list[dict[str, Any]]:
        """List datasets in a namespace."""
        response = await self._http.get(
            f"/api/v1/namespaces/{namespace}/datasets"
        )
        return response if isinstance(response, list) else response.get("datasets", [])

    async def get_dataset(self, namespace: str, dataset_name: str) -> dict[str, Any]:
        """Get details for a specific dataset."""
        return await self._http.get(
            f"/api/v1/namespaces/{namespace}/datasets/{dataset_name}"
        )

    def extract_datasets_from_events(
        self,
        events: list[dict[str, Any]],
    ) -> list[DatasetProfile]:
        """Extract dataset profiles from OpenLineage run events."""
        datasets: list[DatasetProfile] = []
        seen: set[str] = set()

        for event in events:
            for io_type in ("inputs", "outputs"):
                for ds in event.get(io_type, []):
                    fqn = self._dataset_fqn(ds)
                    if fqn in seen:
                        continue
                    seen.add(fqn)

                    columns = self._extract_columns(ds)
                    namespace = ds.get("namespace", "")
                    wh_type = self._infer_warehouse_type(namespace)

                    name_parts = ds.get("name", "").split(".")
                    table_name = name_parts[-1] if name_parts else ""
                    schema_name = name_parts[-2] if len(name_parts) >= 2 else None
                    database = name_parts[-3] if len(name_parts) >= 3 else None

                    datasets.append(DatasetProfile(
                        fully_qualified_name=fqn,
                        database=database,
                        schema_name=schema_name,
                        table_name=table_name,
                        warehouse_type=wh_type,
                        columns=columns,
                    ))

        return datasets

    @staticmethod
    def _dataset_fqn(ds: dict[str, Any]) -> str:
        namespace = ds.get("namespace", "")
        name = ds.get("name", "")
        return f"{namespace}:{name}" if namespace else name

    @staticmethod
    def _extract_columns(ds: dict[str, Any]) -> list[ColumnProfile]:
        facets = ds.get("facets", {})
        schema_facet = facets.get("schema", {})
        fields = schema_facet.get("fields", [])

        return [
            ColumnProfile(
                name=f.get("name", ""),
                data_type=f.get("type", None),
            )
            for f in fields
            if f.get("name")
        ]

    @staticmethod
    def _infer_warehouse_type(namespace: str) -> WarehouseType:
        ns_lower = namespace.lower()
        if "snowflake" in ns_lower:
            return WarehouseType.SNOWFLAKE
        if "bigquery" in ns_lower:
            return WarehouseType.BIGQUERY
        if "postgres" in ns_lower:
            return WarehouseType.POSTGRES
        if "redshift" in ns_lower:
            return WarehouseType.REDSHIFT
        if "databricks" in ns_lower:
            return WarehouseType.DATABRICKS
        return WarehouseType.UNKNOWN
