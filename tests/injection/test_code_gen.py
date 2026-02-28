"""Tests for check code generation."""

from __future__ import annotations

import pytest

from dq_agent.injection.code_gen import CheckCodeGenerator
from dq_agent.models import (
    CheckType,
    ColumnProfile,
    FailureBehavior,
    FreshnessNorm,
    NormSet,
    NullRateNorm,
    RowCountNorm,
    SchemaNorm,
    WarehouseType,
)


@pytest.fixture
def generator():
    return CheckCodeGenerator()


class TestCheckCodeGenerator:
    def test_generate_row_count(self, generator, sample_norm_set):
        checks = generator.generate(
            dataset="warehouse.sales_fact",
            norms=sample_norm_set,
            upstream_task_id="transform_data",
            conn_id="snowflake_default",
            enabled_checks=["row_count"],
        )

        assert len(checks) == 1
        check = checks[0]
        assert check.check_type == CheckType.ROW_COUNT
        assert check.operator_class == "SQLThresholdCheckOperator"
        assert "SQLThresholdCheckOperator" in check.generated_code
        assert "min_threshold" in check.generated_code
        assert "max_threshold" in check.generated_code
        assert check.conn_id == "snowflake_default"

    def test_generate_null_check(self, generator, sample_norm_set):
        checks = generator.generate(
            dataset="warehouse.sales_fact",
            norms=sample_norm_set,
            upstream_task_id="transform_data",
            enabled_checks=["null_check"],
        )

        assert len(checks) == 1
        check = checks[0]
        assert check.check_type == CheckType.NULL_CHECK
        assert check.operator_class == "SQLColumnCheckOperator"
        assert "column_mapping" in check.generated_code

    def test_generate_schema_drift(self, generator, sample_norm_set):
        checks = generator.generate(
            dataset="warehouse.sales_fact",
            norms=sample_norm_set,
            upstream_task_id="transform_data",
            enabled_checks=["schema_drift"],
        )

        assert len(checks) == 1
        check = checks[0]
        assert check.check_type == CheckType.SCHEMA_DRIFT
        assert "INFORMATION_SCHEMA.COLUMNS" in check.generated_code

    def test_generate_freshness(self, generator, sample_norm_set):
        checks = generator.generate(
            dataset="warehouse.sales_fact",
            norms=sample_norm_set,
            upstream_task_id="transform_data",
            enabled_checks=["freshness"],
        )

        assert len(checks) == 1
        check = checks[0]
        assert check.check_type == CheckType.FRESHNESS
        assert "DATEDIFF" in check.generated_code

    def test_generate_all_checks(self, generator, sample_norm_set):
        checks = generator.generate(
            dataset="warehouse.sales_fact",
            norms=sample_norm_set,
            upstream_task_id="transform_data",
        )

        check_types = {c.check_type for c in checks}
        assert CheckType.ROW_COUNT in check_types
        assert CheckType.NULL_CHECK in check_types
        assert CheckType.SCHEMA_DRIFT in check_types
        assert CheckType.FRESHNESS in check_types

    def test_soft_fail_mode(self, generator, sample_norm_set):
        checks = generator.generate(
            dataset="warehouse.sales_fact",
            norms=sample_norm_set,
            upstream_task_id="transform_data",
            failure_behavior=FailureBehavior.WARN,
            enabled_checks=["row_count"],
        )

        assert "soft_fail" in checks[0].generated_code

    def test_bigquery_formatting(self, generator, sample_norm_set):
        checks = generator.generate(
            dataset="project.dataset.table",
            norms=sample_norm_set,
            upstream_task_id="load_data",
            warehouse_type=WarehouseType.BIGQUERY,
            enabled_checks=["freshness"],
        )

        assert "TIMESTAMP_DIFF" in checks[0].generated_code

    def test_no_checks_when_no_norms(self, generator):
        norms = NormSet(dataset="test.table")
        checks = generator.generate(
            dataset="test.table",
            norms=norms,
            upstream_task_id="load_data",
        )
        assert len(checks) == 0

    def test_imports_included(self, generator, sample_norm_set):
        checks = generator.generate(
            dataset="test.table",
            norms=sample_norm_set,
            upstream_task_id="load_data",
            enabled_checks=["row_count"],
        )

        assert len(checks[0].imports_required) > 0
        assert any("SQLThresholdCheckOperator" in imp for imp in checks[0].imports_required)
