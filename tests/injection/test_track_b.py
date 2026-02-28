"""Tests for Track B (DAG code injection) orchestrator."""

from __future__ import annotations

import ast
from pathlib import Path

import pytest

from dq_agent.config import DQConfig
from dq_agent.injection.track_b import TrackBInjector
from dq_agent.models import (
    DAGProfile,
    DatasetProfile,
    NormSet,
    RowCountNorm,
    TaskProfile,
    WarehouseType,
)

DAGS_DIR = Path(__file__).parent.parent / "fixtures" / "dags"


@pytest.fixture
def injector():
    return TrackBInjector(DQConfig())


class TestTrackBInjector:
    def test_generate_checks(self, injector, sample_norm_set):
        checks = injector.generate_checks(
            dataset="warehouse.sales_fact",
            norms=sample_norm_set,
            config=DQConfig(),
            upstream_task_id="transform_data",
            conn_id="snowflake_default",
        )

        assert len(checks) > 0
        assert all(c.upstream_task_id == "transform_data" for c in checks)

    def test_generate_all_checks(self, injector, sample_dag_profile, sample_norm_set):
        norms = {"warehouse.sales_fact": sample_norm_set}
        artifacts_by_file = injector.generate_all_checks(
            [sample_dag_profile],
            norms,
        )

        assert len(artifacts_by_file) > 0
        file_path = list(artifacts_by_file.keys())[0]
        assert len(artifacts_by_file[file_path]) > 0

    def test_apply_dry_run(self, injector, sample_dag_profile, sample_norm_set):
        norms = {"warehouse.sales_fact": sample_norm_set}
        artifacts_by_file = injector.generate_all_checks(
            [sample_dag_profile],
            norms,
        )

        results = injector.apply(artifacts_by_file, dry_run=True)
        assert len(results) > 0
        assert all(r.dry_run for r in results)
        assert all(r.success for r in results)
        assert all(r.diff for r in results)

        # Verify original file is unchanged
        original = Path(sample_dag_profile.file_path).read_text()
        assert "dq_row_count" not in original

    def test_apply_writes_file(self, injector, tmp_path, sample_norm_set):
        # Copy a fixture DAG to tmp
        src = DAGS_DIR / "simple_etl.py"
        dst = tmp_path / "simple_etl.py"
        dst.write_text(src.read_text())

        profile = DAGProfile(
            dag_id="simple_etl",
            file_path=str(dst),
            tasks=[
                TaskProfile(
                    task_id="transform_data",
                    operator_class="SnowflakeOperator",
                    conn_id="snowflake_default",
                    warehouse_type=WarehouseType.SNOWFLAKE,
                ),
            ],
            datasets=[
                DatasetProfile(
                    fully_qualified_name="warehouse.sales_fact",
                    table_name="sales_fact",
                    warehouse_type=WarehouseType.SNOWFLAKE,
                    source_task_ids=["transform_data"],
                ),
            ],
        )

        norms = {"warehouse.sales_fact": sample_norm_set}
        artifacts_by_file = injector.generate_all_checks([profile], norms)
        results = injector.apply(artifacts_by_file, dry_run=False)

        assert all(r.success for r in results)
        modified = dst.read_text()
        assert "dq_row_count" in modified
        # Verify the modified file is valid Python
        ast.parse(modified)

    def test_validate_valid_project(self, injector, tmp_path):
        dags_dir = tmp_path / "dags"
        dags_dir.mkdir()
        (dags_dir / "good.py").write_text("x = 1")
        injector._config.dags_path = "dags"

        results = injector.validate(str(tmp_path))
        assert all(r.is_valid for r in results)

    def test_validate_invalid_dag(self, injector, tmp_path):
        dags_dir = tmp_path / "dags"
        dags_dir.mkdir()
        (dags_dir / "bad.py").write_text("def broken(:\n  pass")
        injector._config.dags_path = "dags"

        results = injector.validate(str(tmp_path))
        assert any(not r.is_valid for r in results)
