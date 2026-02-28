"""DAG Analyzer orchestrator — cascades through API, OpenLineage, and AST analysis."""

from __future__ import annotations

import asyncio
from pathlib import Path
from typing import Any

from rich.console import Console

from dq_agent.analysis.airflow_api import AirflowAPIClient
from dq_agent.analysis.ast_parser import DAGFileParser
from dq_agent.analysis.openlineage import OpenLineageClient
from dq_agent.auth.manager import AuthManager
from dq_agent.clients.http import AsyncHTTPClient
from dq_agent.config import DQConfig
from dq_agent.exceptions import AnalysisError
from dq_agent.models import DAGProfile, DatasetProfile

console = Console()


class DAGAnalyzer:
    """Orchestrates DAG analysis using a priority cascade: API -> OpenLineage -> AST."""

    def __init__(self, config: DQConfig) -> None:
        self._config = config
        self._auth = AuthManager(config.connections)

    async def analyze(
        self,
        dag_ids: list[str] | None = None,
        dags_path: str | None = None,
    ) -> list[DAGProfile]:
        """Analyze DAGs using the priority cascade.

        1. Try Airflow REST API for task metadata
        2. Enrich with OpenLineage dataset lineage
        3. Fall back to AST parsing of DAG files

        If dag_ids are provided, analyze only those DAGs.
        If dags_path is provided, scan that directory for DAG files.
        """
        profiles: list[DAGProfile] = []

        # Try API-based analysis first
        api_profiles = await self._analyze_via_api(dag_ids)
        if api_profiles:
            profiles.extend(api_profiles)
            console.print(f"[green]Discovered {len(api_profiles)} DAGs via Airflow API[/green]")

        # Enrich with OpenLineage data
        ol_datasets = await self._fetch_openlineage_datasets()
        if ol_datasets:
            self._merge_openlineage_data(profiles, ol_datasets)
            console.print(f"[green]Enriched with {len(ol_datasets)} datasets from OpenLineage[/green]")

        # Fall back to / supplement with AST parsing
        ast_path = dags_path or self._config.dags_path
        if ast_path:
            ast_profiles = self._analyze_via_ast(ast_path, dag_ids)
            if ast_profiles:
                profiles = self._merge_profiles(profiles, ast_profiles)
                console.print(f"[green]Parsed {len(ast_profiles)} DAG files via AST[/green]")

        if not profiles:
            raise AnalysisError(
                "No DAGs found. Provide a valid dags_path or configure Airflow API access."
            )

        return profiles

    async def _analyze_via_api(
        self,
        dag_ids: list[str] | None = None,
    ) -> list[DAGProfile]:
        """Fetch DAG info from the Airflow REST API."""
        try:
            url = self._auth.get_airflow_api_url()
            token = self._auth.get_airflow_token()
        except Exception:
            return []

        profiles: list[DAGProfile] = []
        try:
            async with AsyncHTTPClient(base_url=url, token=token) as http:
                client = AirflowAPIClient(http)

                if dag_ids:
                    all_dags = []
                    for dag_id in dag_ids:
                        try:
                            dag = await client.get_dag(dag_id)
                            all_dags.append(dag)
                        except Exception:
                            continue
                else:
                    all_dags = await client.list_dags()

                for dag_data in all_dags:
                    dag_id = dag_data.get("dag_id", "")
                    try:
                        tasks = await client.get_dag_tasks(dag_id)
                        task_profiles = client.tasks_to_profiles(dag_id, tasks)
                        profiles.append(DAGProfile(
                            dag_id=dag_id,
                            file_path=dag_data.get("fileloc"),
                            tasks=task_profiles,
                        ))
                    except Exception:
                        continue
        except Exception:
            pass

        return profiles

    async def _fetch_openlineage_datasets(self) -> list[DatasetProfile]:
        """Fetch dataset info from OpenLineage."""
        ol_url = self._auth.get_openlineage_url()
        if not ol_url:
            return []

        ol_token = self._auth.get_openlineage_token()

        try:
            async with AsyncHTTPClient(base_url=ol_url, token=ol_token) as http:
                client = OpenLineageClient(http)
                raw_datasets = await client.get_datasets("default")
                return client.extract_datasets_from_events(raw_datasets)
        except Exception:
            return []

    def _analyze_via_ast(
        self,
        dags_path: str,
        dag_ids: list[str] | None = None,
    ) -> list[DAGProfile]:
        """Parse DAG files using Python AST."""
        dags_dir = Path(dags_path)
        if not dags_dir.is_dir():
            return []

        profiles: list[DAGProfile] = []
        for py_file in sorted(dags_dir.glob("**/*.py")):
            if py_file.name.startswith("__"):
                continue

            try:
                parser = DAGFileParser(py_file)
                profile = parser.parse()

                if dag_ids and profile.dag_id not in dag_ids:
                    continue

                if profile.tasks:
                    profiles.append(profile)
            except Exception as e:
                console.print(f"[yellow]Warning: Could not parse {py_file}: {e}[/yellow]")

        return profiles

    @staticmethod
    def _merge_profiles(
        primary: list[DAGProfile],
        secondary: list[DAGProfile],
    ) -> list[DAGProfile]:
        """Merge secondary profiles into primary, avoiding duplicates."""
        existing_ids = {p.dag_id for p in primary}
        merged = list(primary)

        for profile in secondary:
            if profile.dag_id not in existing_ids:
                merged.append(profile)
            else:
                # Enrich existing profile with AST data
                for existing in merged:
                    if existing.dag_id == profile.dag_id:
                        if not existing.datasets and profile.datasets:
                            existing.datasets = profile.datasets
                        if not existing.file_path and profile.file_path:
                            existing.file_path = profile.file_path
                        break

        return merged

    @staticmethod
    def _merge_openlineage_data(
        profiles: list[DAGProfile],
        ol_datasets: list[DatasetProfile],
    ) -> None:
        """Merge OpenLineage dataset info into existing profiles."""
        for profile in profiles:
            for ds in ol_datasets:
                existing = next(
                    (d for d in profile.datasets if d.table_name == ds.table_name),
                    None,
                )
                if existing:
                    if not existing.columns and ds.columns:
                        existing.columns = ds.columns
                    if existing.warehouse_type.value == "unknown" and ds.warehouse_type.value != "unknown":
                        existing.warehouse_type = ds.warehouse_type
