"""Tests for AST-guided code injection."""

from __future__ import annotations

import ast
from pathlib import Path

import pytest

from dq_agent.injection.ast_injector import ASTInjector
from dq_agent.models import CheckArtifact, CheckType


DAGS_DIR = Path(__file__).parent.parent / "fixtures" / "dags"


@pytest.fixture
def injector():
    return ASTInjector()


@pytest.fixture
def sample_artifacts():
    return [
        CheckArtifact(
            check_type=CheckType.ROW_COUNT,
            task_id="dq_row_count_warehouse_sales_fact",
            target_dataset="warehouse.sales_fact",
            upstream_task_id="transform_data",
            operator_class="SQLThresholdCheckOperator",
            imports_required=[
                "from airflow.providers.common.sql.operators.sql import SQLThresholdCheckOperator",
            ],
            generated_code=(
                'SQLThresholdCheckOperator(\n'
                '    task_id="dq_row_count_warehouse_sales_fact",\n'
                '    sql="SELECT COUNT(*) FROM warehouse.sales_fact",\n'
                '    min_threshold=9000,\n'
                '    max_threshold=11000,\n'
                '    conn_id="snowflake_default",\n'
                ')'
            ),
            conn_id="snowflake_default",
        ),
    ]


class TestASTInjector:
    def test_inject_produces_valid_python(self, injector, sample_artifacts):
        result = injector.inject(DAGS_DIR / "simple_etl.py", sample_artifacts)

        # The modified source should be valid Python
        ast.parse(result.modified_source)

    def test_inject_adds_imports(self, injector, sample_artifacts):
        result = injector.inject(DAGS_DIR / "simple_etl.py", sample_artifacts)

        assert "SQLThresholdCheckOperator" in result.modified_source

    def test_inject_adds_task_definition(self, injector, sample_artifacts):
        result = injector.inject(DAGS_DIR / "simple_etl.py", sample_artifacts)

        assert "dq_row_count_warehouse_sales_fact" in result.modified_source

    def test_inject_adds_dependency(self, injector, sample_artifacts):
        result = injector.inject(DAGS_DIR / "simple_etl.py", sample_artifacts)

        assert "transform_data >> dq_row_count_warehouse_sales_fact" in result.modified_source

    def test_inject_generates_diff(self, injector, sample_artifacts):
        result = injector.inject(DAGS_DIR / "simple_etl.py", sample_artifacts)

        assert result.diff != ""
        assert "+++" in result.diff or "---" in result.diff

    def test_inject_preserves_original(self, injector, sample_artifacts):
        original = (DAGS_DIR / "simple_etl.py").read_text()
        result = injector.inject(DAGS_DIR / "simple_etl.py", sample_artifacts)

        assert result.original_source == original

    def test_inject_deduplicates_imports(self, injector):
        artifacts = [
            CheckArtifact(
                check_type=CheckType.ROW_COUNT,
                task_id="dq_check_1",
                target_dataset="t1",
                upstream_task_id="task1",
                operator_class="SQLThresholdCheckOperator",
                imports_required=[
                    "from airflow.providers.common.sql.operators.sql import SQLThresholdCheckOperator",
                ],
                generated_code='SQLThresholdCheckOperator(task_id="dq_check_1")',
            ),
            CheckArtifact(
                check_type=CheckType.ROW_COUNT,
                task_id="dq_check_2",
                target_dataset="t2",
                upstream_task_id="task2",
                operator_class="SQLThresholdCheckOperator",
                imports_required=[
                    "from airflow.providers.common.sql.operators.sql import SQLThresholdCheckOperator",
                ],
                generated_code='SQLThresholdCheckOperator(task_id="dq_check_2")',
            ),
        ]

        result = injector.inject(DAGS_DIR / "simple_etl.py", artifacts)

        # Import should appear only once
        count = result.modified_source.count(
            "from airflow.providers.common.sql.operators.sql import SQLThresholdCheckOperator"
        )
        assert count == 1

    def test_inject_multi_table_dag(self, injector, sample_artifacts):
        result = injector.inject(DAGS_DIR / "multi_table_dag.py", sample_artifacts)
        ast.parse(result.modified_source)

    def test_inject_nonexistent_file_raises(self, injector, sample_artifacts):
        from dq_agent.exceptions import ASTInjectionError

        with pytest.raises(ASTInjectionError, match="Cannot read"):
            injector.inject("/nonexistent/file.py", sample_artifacts)
