"""Direct warehouse INFORMATION_SCHEMA queries for norm calculation."""

from __future__ import annotations

from dq_agent.models import (
    ColumnProfile,
    NormSet,
    RowCountNorm,
    SchemaNorm,
    WarehouseType,
)
from dq_agent.norms.statistics import assess_confidence


class WarehouseSource:
    """Generates SQL queries for direct warehouse metadata interrogation.

    This source doesn't execute queries itself — it produces SQL that the
    agent can run via an existing Airflow connection or direct warehouse access.
    """

    def generate_row_count_query(
        self,
        table: str,
        warehouse_type: WarehouseType = WarehouseType.SNOWFLAKE,
    ) -> str:
        """Generate a query to get the current row count of a table."""
        return f"SELECT COUNT(*) AS row_count FROM {table}"

    def generate_column_metadata_query(
        self,
        table: str,
        warehouse_type: WarehouseType = WarehouseType.SNOWFLAKE,
    ) -> str:
        """Generate a query to get column metadata from INFORMATION_SCHEMA."""
        parts = table.split(".")
        table_name = parts[-1]

        conditions = [f"TABLE_NAME = '{table_name}'"]

        if len(parts) >= 2:
            conditions.append(f"TABLE_SCHEMA = '{parts[-2]}'")
        if len(parts) >= 3:
            conditions.append(f"TABLE_CATALOG = '{parts[-3]}'")

        where = " AND ".join(conditions)

        if warehouse_type == WarehouseType.BIGQUERY:
            schema_ref = ".".join(parts[:-1]) + ".INFORMATION_SCHEMA.COLUMNS" if len(parts) >= 2 else "INFORMATION_SCHEMA.COLUMNS"
            return (
                f"SELECT COLUMN_NAME, DATA_TYPE, IS_NULLABLE "
                f"FROM `{schema_ref}` "
                f"WHERE TABLE_NAME = '{table_name}'"
            )

        return (
            f"SELECT COLUMN_NAME, DATA_TYPE, IS_NULLABLE "
            f"FROM INFORMATION_SCHEMA.COLUMNS "
            f"WHERE {where} "
            f"ORDER BY ORDINAL_POSITION"
        )

    def generate_null_rate_query(
        self,
        table: str,
        columns: list[str],
        warehouse_type: WarehouseType = WarehouseType.SNOWFLAKE,
    ) -> str:
        """Generate a query to compute null rates for specified columns."""
        null_exprs = []
        for col in columns:
            null_exprs.append(
                f"SUM(CASE WHEN {col} IS NULL THEN 1 ELSE 0 END)::FLOAT / COUNT(*) AS {col}_null_rate"
            )

        select_clause = ", ".join(null_exprs)
        return f"SELECT COUNT(*) AS total_rows, {select_clause} FROM {table}"

    def generate_freshness_query(
        self,
        table: str,
        timestamp_column: str,
        warehouse_type: WarehouseType = WarehouseType.SNOWFLAKE,
    ) -> str:
        """Generate a query to check data freshness."""
        if warehouse_type == WarehouseType.SNOWFLAKE:
            return (
                f"SELECT DATEDIFF('second', MAX({timestamp_column}), CURRENT_TIMESTAMP()) "
                f"AS seconds_since_last_update FROM {table}"
            )
        if warehouse_type == WarehouseType.BIGQUERY:
            return (
                f"SELECT TIMESTAMP_DIFF(CURRENT_TIMESTAMP(), MAX({timestamp_column}), SECOND) "
                f"AS seconds_since_last_update FROM `{table}`"
            )
        # Generic SQL
        return (
            f"SELECT EXTRACT(EPOCH FROM (CURRENT_TIMESTAMP - MAX({timestamp_column}))) "
            f"AS seconds_since_last_update FROM {table}"
        )

    def generate_schema_check_query(
        self,
        table: str,
        expected_column_count: int,
        warehouse_type: WarehouseType = WarehouseType.SNOWFLAKE,
    ) -> str:
        """Generate a query to verify schema hasn't drifted."""
        parts = table.split(".")
        table_name = parts[-1]

        conditions = [f"TABLE_NAME = '{table_name}'"]
        if len(parts) >= 2:
            conditions.append(f"TABLE_SCHEMA = '{parts[-2]}'")
        if len(parts) >= 3:
            conditions.append(f"TABLE_CATALOG = '{parts[-3]}'")

        where = " AND ".join(conditions)

        return (
            f"SELECT COUNT(*) = {expected_column_count} AS schema_ok "
            f"FROM INFORMATION_SCHEMA.COLUMNS "
            f"WHERE {where}"
        )

    def build_norms_from_metadata(
        self,
        dataset_name: str,
        row_count: int | None = None,
        columns: list[dict[str, str]] | None = None,
    ) -> NormSet:
        """Build a NormSet from direct warehouse query results."""
        norm_set = NormSet(dataset=dataset_name, source="warehouse")

        if row_count is not None:
            norm_set.row_count = RowCountNorm(
                mean=float(row_count),
                stddev=0.0,
                min_threshold=max(0, int(row_count * 0.85)),
                max_threshold=int(row_count * 1.15),
                sample_count=1,
            )
            norm_set.confidence = assess_confidence(1)
            norm_set.warnings.append(
                "Row count norms based on single snapshot — consider using Observe for historical data"
            )

        if columns:
            col_profiles = [
                ColumnProfile(
                    name=c.get("COLUMN_NAME", c.get("column_name", "")),
                    data_type=c.get("DATA_TYPE", c.get("data_type")),
                    is_nullable=c.get("IS_NULLABLE", c.get("is_nullable", "YES")) == "YES",
                )
                for c in columns
            ]
            norm_set.schema_norm = SchemaNorm(
                expected_columns=col_profiles,
                expected_column_count=len(col_profiles),
            )

        return norm_set
