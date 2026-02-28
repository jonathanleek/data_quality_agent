"""Tests for the Airflow API client."""

from __future__ import annotations

import json
from pathlib import Path

import pytest

from dq_agent.analysis.airflow_api import AirflowAPIClient
from dq_agent.models import WarehouseType

API_RESPONSES_DIR = Path(__file__).parent.parent / "fixtures" / "api_responses"


class TestAirflowAPIClient:
    def test_tasks_to_profiles(self):
        with open(API_RESPONSES_DIR / "dag_tasks.json") as f:
            data = json.load(f)

        # Create a mock client (we only test the non-async conversion method)
        client = AirflowAPIClient.__new__(AirflowAPIClient)
        profiles = client.tasks_to_profiles("simple_etl", data["tasks"])

        assert len(profiles) == 3

        extract = next(p for p in profiles if p.task_id == "extract_data")
        assert extract.operator_class == "SnowflakeOperator"
        assert extract.warehouse_type == WarehouseType.SNOWFLAKE
        assert "transform_data" in extract.downstream_task_ids

        transform = next(p for p in profiles if p.task_id == "transform_data")
        assert "extract_data" in transform.upstream_task_ids

    def test_tasks_to_profiles_filters_unknown_operators(self):
        tasks = [
            {
                "task_id": "unknown_task",
                "class_ref": {"class_name": "UnknownOperator", "module_path": "some.module"},
                "downstream_task_ids": [],
                "upstream_task_ids": [],
            }
        ]

        client = AirflowAPIClient.__new__(AirflowAPIClient)
        profiles = client.tasks_to_profiles("test_dag", tasks)
        assert len(profiles) == 0
