"""Static registry of known Airflow operator classes and their metadata."""

from __future__ import annotations

from dq_agent.models import OperatorInfo, WarehouseType

# Maps operator class name -> metadata about how it handles SQL/data
OPERATOR_REGISTRY: dict[str, OperatorInfo] = {
    # --- Snowflake ---
    "SnowflakeOperator": OperatorInfo(
        class_name="SnowflakeOperator",
        module_path="airflow.providers.snowflake.operators.snowflake",
        sql_param="sql",
        conn_id_param="snowflake_conn_id",
        warehouse_type=WarehouseType.SNOWFLAKE,
    ),
    "SnowflakeSqlApiOperator": OperatorInfo(
        class_name="SnowflakeSqlApiOperator",
        module_path="airflow.providers.snowflake.operators.snowflake",
        sql_param="sql",
        conn_id_param="snowflake_conn_id",
        warehouse_type=WarehouseType.SNOWFLAKE,
    ),
    "S3ToSnowflakeOperator": OperatorInfo(
        class_name="S3ToSnowflakeOperator",
        module_path="airflow.providers.snowflake.transfers.s3_to_snowflake",
        sql_param=None,
        conn_id_param="snowflake_conn_id",
        warehouse_type=WarehouseType.SNOWFLAKE,
    ),
    # --- BigQuery ---
    "BigQueryInsertJobOperator": OperatorInfo(
        class_name="BigQueryInsertJobOperator",
        module_path="airflow.providers.google.cloud.operators.bigquery",
        sql_param="configuration",
        conn_id_param="gcp_conn_id",
        warehouse_type=WarehouseType.BIGQUERY,
    ),
    "BigQueryExecuteQueryOperator": OperatorInfo(
        class_name="BigQueryExecuteQueryOperator",
        module_path="airflow.providers.google.cloud.operators.bigquery",
        sql_param="sql",
        conn_id_param="gcp_conn_id",
        warehouse_type=WarehouseType.BIGQUERY,
    ),
    # --- Postgres ---
    "PostgresOperator": OperatorInfo(
        class_name="PostgresOperator",
        module_path="airflow.providers.postgres.operators.postgres",
        sql_param="sql",
        conn_id_param="postgres_conn_id",
        warehouse_type=WarehouseType.POSTGRES,
    ),
    "SQLExecuteQueryOperator": OperatorInfo(
        class_name="SQLExecuteQueryOperator",
        module_path="airflow.providers.common.sql.operators.sql",
        sql_param="sql",
        conn_id_param="conn_id",
        warehouse_type=WarehouseType.UNKNOWN,
    ),
    # --- Redshift ---
    "RedshiftSQLOperator": OperatorInfo(
        class_name="RedshiftSQLOperator",
        module_path="airflow.providers.amazon.aws.operators.redshift_sql",
        sql_param="sql",
        conn_id_param="redshift_conn_id",
        warehouse_type=WarehouseType.REDSHIFT,
    ),
    "S3ToRedshiftOperator": OperatorInfo(
        class_name="S3ToRedshiftOperator",
        module_path="airflow.providers.amazon.aws.transfers.s3_to_redshift",
        sql_param=None,
        conn_id_param="redshift_conn_id",
        warehouse_type=WarehouseType.REDSHIFT,
    ),
    # --- Databricks ---
    "DatabricksSqlOperator": OperatorInfo(
        class_name="DatabricksSqlOperator",
        module_path="airflow.providers.databricks.operators.databricks_sql",
        sql_param="sql",
        conn_id_param="databricks_conn_id",
        warehouse_type=WarehouseType.DATABRICKS,
    ),
    # --- Generic SQL ---
    "SqlSensor": OperatorInfo(
        class_name="SqlSensor",
        module_path="airflow.providers.common.sql.sensors.sql",
        sql_param="sql",
        conn_id_param="conn_id",
        warehouse_type=WarehouseType.UNKNOWN,
    ),
    "SQLCheckOperator": OperatorInfo(
        class_name="SQLCheckOperator",
        module_path="airflow.providers.common.sql.operators.sql",
        sql_param="sql",
        conn_id_param="conn_id",
        warehouse_type=WarehouseType.UNKNOWN,
    ),
    "SQLThresholdCheckOperator": OperatorInfo(
        class_name="SQLThresholdCheckOperator",
        module_path="airflow.providers.common.sql.operators.sql",
        sql_param="sql",
        conn_id_param="conn_id",
        warehouse_type=WarehouseType.UNKNOWN,
    ),
    "SQLColumnCheckOperator": OperatorInfo(
        class_name="SQLColumnCheckOperator",
        module_path="airflow.providers.common.sql.operators.sql",
        sql_param=None,
        conn_id_param="conn_id",
        warehouse_type=WarehouseType.UNKNOWN,
    ),
}


def lookup_operator(class_name: str) -> OperatorInfo | None:
    """Look up operator metadata by class name."""
    return OPERATOR_REGISTRY.get(class_name)


def is_data_operator(class_name: str) -> bool:
    """Check if an operator class is a known data operator."""
    info = lookup_operator(class_name)
    return info is not None and info.is_data_operator


def get_sql_param_name(class_name: str) -> str | None:
    """Get the SQL parameter name for an operator class."""
    info = lookup_operator(class_name)
    return info.sql_param if info else None


def get_conn_id_param_name(class_name: str) -> str:
    """Get the conn_id parameter name for an operator class."""
    info = lookup_operator(class_name)
    return info.conn_id_param if info else "conn_id"
