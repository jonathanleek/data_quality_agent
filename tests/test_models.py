"""Tests for Pydantic models."""

from __future__ import annotations

import pytest

from dq_agent.models import (
    CheckArtifact,
    CheckType,
    ColumnProfile,
    DAGProfile,
    DatasetProfile,
    FailureBehavior,
    NormSet,
    NullRateNorm,
    RowCountNorm,
    TaskProfile,
    WarehouseType,
)


class TestTaskProfile:
    def test_basic_creation(self):
        task = TaskProfile(
            task_id="my_task",
            operator_class="SnowflakeOperator",
        )
        assert task.task_id == "my_task"
        assert task.warehouse_type == WarehouseType.UNKNOWN
        assert task.upstream_task_ids == []

    def test_with_sql(self):
        task = TaskProfile(
            task_id="my_task",
            operator_class="SnowflakeOperator",
            sql="SELECT * FROM table",
            conn_id="snowflake_default",
            warehouse_type=WarehouseType.SNOWFLAKE,
        )
        assert task.sql == "SELECT * FROM table"
        assert task.conn_id == "snowflake_default"


class TestDatasetProfile:
    def test_basic_creation(self):
        ds = DatasetProfile(
            fully_qualified_name="db.schema.table",
            table_name="table",
        )
        assert ds.table_name == "table"
        assert ds.columns == []

    def test_with_columns(self):
        ds = DatasetProfile(
            fully_qualified_name="db.schema.table",
            table_name="table",
            columns=[
                ColumnProfile(name="id", data_type="INT", is_nullable=False),
                ColumnProfile(name="name", data_type="VARCHAR"),
            ],
        )
        assert len(ds.columns) == 2
        assert ds.columns[0].is_nullable is False


class TestNormSet:
    def test_basic_creation(self):
        norms = NormSet(dataset="test.table")
        assert norms.confidence == 1.0
        assert norms.row_count is None
        assert norms.null_rates == []

    def test_with_all_norms(self, sample_norm_set):
        assert sample_norm_set.row_count is not None
        assert sample_norm_set.row_count.min_threshold == 9000
        assert len(sample_norm_set.null_rates) == 2
        assert sample_norm_set.freshness is not None
        assert sample_norm_set.schema_norm is not None
        assert sample_norm_set.schema_norm.expected_column_count == 4

    def test_confidence_bounds(self):
        with pytest.raises(Exception):
            NormSet(dataset="test", confidence=1.5)

        with pytest.raises(Exception):
            NormSet(dataset="test", confidence=-0.1)


class TestCheckArtifact:
    def test_basic_creation(self):
        check = CheckArtifact(
            check_type=CheckType.ROW_COUNT,
            task_id="dq_row_count_test",
            target_dataset="test.table",
            upstream_task_id="load_data",
            operator_class="SQLThresholdCheckOperator",
        )
        assert check.check_type == CheckType.ROW_COUNT
        assert check.imports_required == []
        assert check.generated_code == ""


class TestDAGProfile:
    def test_basic_creation(self):
        profile = DAGProfile(dag_id="test_dag")
        assert profile.tasks == []
        assert profile.datasets == []
        assert profile.is_dynamic is False

    def test_serialization_roundtrip(self, sample_dag_profile):
        data = sample_dag_profile.model_dump()
        restored = DAGProfile.model_validate(data)
        assert restored.dag_id == sample_dag_profile.dag_id
        assert len(restored.tasks) == len(sample_dag_profile.tasks)
        assert len(restored.datasets) == len(sample_dag_profile.datasets)
