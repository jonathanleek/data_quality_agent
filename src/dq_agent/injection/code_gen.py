"""Generates Python source for Airflow data quality check tasks."""

from __future__ import annotations

from dq_agent.exceptions import CodeGenError
from dq_agent.models import (
    CheckArtifact,
    CheckType,
    FailureBehavior,
    NormSet,
    WarehouseType,
)


class CheckCodeGenerator:
    """Generates Python source strings for each check type."""

    def generate(
        self,
        dataset: str,
        norms: NormSet,
        upstream_task_id: str,
        conn_id: str | None = None,
        failure_behavior: FailureBehavior = FailureBehavior.BLOCK,
        enabled_checks: list[str] | None = None,
        warehouse_type: WarehouseType = WarehouseType.SNOWFLAKE,
    ) -> list[CheckArtifact]:
        """Generate all applicable check artifacts for a dataset."""
        checks: list[CheckArtifact] = []
        enabled = set(enabled_checks or ["row_count", "null_check", "schema_drift", "freshness"])

        if "row_count" in enabled and norms.row_count:
            checks.append(self._gen_row_count(
                dataset, norms, upstream_task_id, conn_id, failure_behavior, warehouse_type,
            ))

        if "null_check" in enabled and norms.null_rates:
            checks.append(self._gen_null_check(
                dataset, norms, upstream_task_id, conn_id, failure_behavior,
            ))

        if "schema_drift" in enabled and norms.schema_norm:
            checks.append(self._gen_schema_drift(
                dataset, norms, upstream_task_id, conn_id, failure_behavior, warehouse_type,
            ))

        if "freshness" in enabled and norms.freshness:
            checks.append(self._gen_freshness(
                dataset, norms, upstream_task_id, conn_id, failure_behavior, warehouse_type,
            ))

        return checks

    def _gen_row_count(
        self,
        dataset: str,
        norms: NormSet,
        upstream_task_id: str,
        conn_id: str | None,
        failure_behavior: FailureBehavior,
        warehouse_type: WarehouseType,
    ) -> CheckArtifact:
        assert norms.row_count is not None
        task_id = f"dq_row_count_{_sanitize(dataset)}"
        table_ref = _format_table_ref(dataset, warehouse_type)

        sql = f"SELECT COUNT(*) FROM {table_ref}"
        kwargs = {
            "task_id": task_id,
            "sql": sql,
            "min_threshold": norms.row_count.min_threshold,
            "max_threshold": norms.row_count.max_threshold,
        }
        if conn_id:
            kwargs["conn_id"] = conn_id
        if failure_behavior == FailureBehavior.WARN:
            kwargs["soft_fail"] = True

        code = _render_operator(
            "SQLThresholdCheckOperator",
            kwargs,
        )

        return CheckArtifact(
            check_type=CheckType.ROW_COUNT,
            task_id=task_id,
            target_dataset=dataset,
            upstream_task_id=upstream_task_id,
            operator_class="SQLThresholdCheckOperator",
            operator_kwargs=kwargs,
            imports_required=[
                "from airflow.providers.common.sql.operators.sql import SQLThresholdCheckOperator",
            ],
            generated_code=code,
            conn_id=conn_id,
        )

    def _gen_null_check(
        self,
        dataset: str,
        norms: NormSet,
        upstream_task_id: str,
        conn_id: str | None,
        failure_behavior: FailureBehavior,
    ) -> CheckArtifact:
        task_id = f"dq_null_check_{_sanitize(dataset)}"

        column_mapping = {}
        for nr in norms.null_rates:
            column_mapping[nr.column_name] = {
                "null_check": {"leq_to": nr.threshold}
            }

        kwargs: dict = {
            "task_id": task_id,
            "table": dataset,
            "column_mapping": column_mapping,
        }
        if conn_id:
            kwargs["conn_id"] = conn_id
        if failure_behavior == FailureBehavior.WARN:
            kwargs["soft_fail"] = True

        code = _render_operator("SQLColumnCheckOperator", kwargs)

        return CheckArtifact(
            check_type=CheckType.NULL_CHECK,
            task_id=task_id,
            target_dataset=dataset,
            upstream_task_id=upstream_task_id,
            operator_class="SQLColumnCheckOperator",
            operator_kwargs=kwargs,
            imports_required=[
                "from airflow.providers.common.sql.operators.sql import SQLColumnCheckOperator",
            ],
            generated_code=code,
            conn_id=conn_id,
        )

    def _gen_schema_drift(
        self,
        dataset: str,
        norms: NormSet,
        upstream_task_id: str,
        conn_id: str | None,
        failure_behavior: FailureBehavior,
        warehouse_type: WarehouseType,
    ) -> CheckArtifact:
        assert norms.schema_norm is not None
        task_id = f"dq_schema_{_sanitize(dataset)}"

        parts = dataset.split(".")
        table_name = parts[-1]
        conditions = [f"TABLE_NAME = '{table_name}'"]
        if len(parts) >= 2:
            conditions.append(f"TABLE_SCHEMA = '{parts[-2]}'")
        if len(parts) >= 3:
            conditions.append(f"TABLE_CATALOG = '{parts[-3]}'")
        where = " AND ".join(conditions)

        expected_count = norms.schema_norm.expected_column_count
        sql = (
            f"SELECT COUNT(*) = {expected_count} "
            f"FROM INFORMATION_SCHEMA.COLUMNS "
            f"WHERE {where}"
        )

        kwargs: dict = {
            "task_id": task_id,
            "sql": sql,
        }
        if conn_id:
            kwargs["conn_id"] = conn_id
        if failure_behavior == FailureBehavior.WARN:
            kwargs["soft_fail"] = True

        code = _render_operator("SQLCheckOperator", kwargs)

        return CheckArtifact(
            check_type=CheckType.SCHEMA_DRIFT,
            task_id=task_id,
            target_dataset=dataset,
            upstream_task_id=upstream_task_id,
            operator_class="SQLCheckOperator",
            operator_kwargs=kwargs,
            imports_required=[
                "from airflow.providers.common.sql.operators.sql import SQLCheckOperator",
            ],
            generated_code=code,
            conn_id=conn_id,
        )

    def _gen_freshness(
        self,
        dataset: str,
        norms: NormSet,
        upstream_task_id: str,
        conn_id: str | None,
        failure_behavior: FailureBehavior,
        warehouse_type: WarehouseType,
    ) -> CheckArtifact:
        assert norms.freshness is not None
        task_id = f"dq_freshness_{_sanitize(dataset)}"
        table_ref = _format_table_ref(dataset, warehouse_type)

        # Use a generic timestamp column — user can customize
        ts_col = "updated_at"

        if warehouse_type == WarehouseType.SNOWFLAKE:
            sql = (
                f"SELECT DATEDIFF('second', MAX({ts_col}), CURRENT_TIMESTAMP()) "
                f"FROM {table_ref}"
            )
        elif warehouse_type == WarehouseType.BIGQUERY:
            sql = (
                f"SELECT TIMESTAMP_DIFF(CURRENT_TIMESTAMP(), MAX({ts_col}), SECOND) "
                f"FROM `{table_ref}`"
            )
        else:
            sql = (
                f"SELECT EXTRACT(EPOCH FROM (CURRENT_TIMESTAMP - MAX({ts_col}))) "
                f"FROM {table_ref}"
            )

        kwargs: dict = {
            "task_id": task_id,
            "sql": sql,
            "min_threshold": 0,
            "max_threshold": int(norms.freshness.max_threshold_seconds),
        }
        if conn_id:
            kwargs["conn_id"] = conn_id
        if failure_behavior == FailureBehavior.WARN:
            kwargs["soft_fail"] = True

        code = _render_operator("SQLThresholdCheckOperator", kwargs)

        return CheckArtifact(
            check_type=CheckType.FRESHNESS,
            task_id=task_id,
            target_dataset=dataset,
            upstream_task_id=upstream_task_id,
            operator_class="SQLThresholdCheckOperator",
            operator_kwargs=kwargs,
            imports_required=[
                "from airflow.providers.common.sql.operators.sql import SQLThresholdCheckOperator",
            ],
            generated_code=code,
            conn_id=conn_id,
        )


def _sanitize(name: str) -> str:
    """Sanitize a dataset name for use as a task_id component."""
    return name.replace(".", "_").replace("-", "_").lower()


def _format_table_ref(dataset: str, warehouse_type: WarehouseType) -> str:
    """Format a table reference for the target warehouse."""
    if warehouse_type == WarehouseType.BIGQUERY:
        return f"`{dataset}`"
    return dataset


def _render_operator(class_name: str, kwargs: dict) -> str:
    """Render an operator instantiation as a Python source string."""
    lines = [f"{class_name}("]
    for key, value in kwargs.items():
        lines.append(f"    {key}={_format_value(value)},")
    lines.append(")")
    return "\n".join(lines)


def _format_value(value: object) -> str:
    """Format a Python value as source code."""
    if isinstance(value, str):
        # Use double quotes, escape any internal quotes
        escaped = value.replace("\\", "\\\\").replace('"', '\\"')
        return f'"{escaped}"'
    if isinstance(value, bool):
        return "True" if value else "False"
    if isinstance(value, dict):
        if not value:
            return "{}"
        items = []
        for k, v in value.items():
            items.append(f"    {_format_value(k)}: {_format_value(v)}")
        return "{\n" + ",\n".join(items) + ",\n}"
    return repr(value)
