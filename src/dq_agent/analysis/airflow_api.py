"""Airflow REST API client for DAG and task discovery."""

from __future__ import annotations

from typing import Any

from dq_agent.clients.http import AsyncHTTPClient
from dq_agent.exceptions import AirflowAPIError
from dq_agent.models import TaskProfile, WarehouseType
from dq_agent.analysis.operator_registry import lookup_operator


class AirflowAPIClient:
    """Client for the Airflow REST API (v1)."""

    def __init__(self, http_client: AsyncHTTPClient) -> None:
        self._http = http_client

    async def list_dags(
        self,
        limit: int = 100,
        offset: int = 0,
        only_active: bool = True,
    ) -> list[dict[str, Any]]:
        """List DAGs from the Airflow API with pagination."""
        all_dags: list[dict[str, Any]] = []
        current_offset = offset

        while True:
            params: dict[str, Any] = {
                "limit": limit,
                "offset": current_offset,
                "only_active": str(only_active).lower(),
            }
            response = await self._http.get("/api/v1/dags", params=params)
            dags = response.get("dags", [])
            all_dags.extend(dags)

            total = response.get("total_entries", 0)
            if current_offset + limit >= total:
                break
            current_offset += limit

        return all_dags

    async def get_dag(self, dag_id: str) -> dict[str, Any]:
        """Get details for a single DAG."""
        return await self._http.get(f"/api/v1/dags/{dag_id}")

    async def get_dag_tasks(self, dag_id: str) -> list[dict[str, Any]]:
        """Get all tasks for a DAG."""
        response = await self._http.get(f"/api/v1/dags/{dag_id}/tasks")
        return response.get("tasks", [])

    async def get_task_instances(
        self,
        dag_id: str,
        limit: int = 25,
    ) -> list[dict[str, Any]]:
        """Get recent task instances for monitoring."""
        params = {"limit": limit, "order_by": "-execution_date"}
        response = await self._http.get(
            f"/api/v1/dags/{dag_id}/dagRuns",
            params=params,
        )
        return response.get("dag_runs", [])

    def tasks_to_profiles(
        self,
        dag_id: str,
        tasks: list[dict[str, Any]],
    ) -> list[TaskProfile]:
        """Convert Airflow API task data to TaskProfile models."""
        profiles: list[TaskProfile] = []

        for task in tasks:
            class_name = task.get("class_ref", {}).get("class_name", "")
            op_info = lookup_operator(class_name)

            if not op_info:
                continue

            downstream = task.get("downstream_task_ids", [])
            upstream = task.get("upstream_task_ids", [])

            profiles.append(TaskProfile(
                task_id=task.get("task_id", ""),
                operator_class=class_name,
                conn_id=None,
                warehouse_type=op_info.warehouse_type,
                upstream_task_ids=upstream,
                downstream_task_ids=downstream,
            ))

        return profiles
