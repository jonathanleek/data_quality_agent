"""Dynamic DAG fixture for testing dynamic DAG detection."""

from airflow import DAG
from airflow.providers.snowflake.operators.snowflake import SnowflakeOperator
from datetime import datetime

TABLES = ["users", "orders", "products"]

with DAG(
    dag_id="dynamic_dag",
    start_date=datetime(2024, 1, 1),
    schedule_interval="@daily",
) as dag:

    tasks = []
    for table in TABLES:
        task = SnowflakeOperator(
            task_id=f"load_{table}",
            snowflake_conn_id="snowflake_default",
            sql=f"INSERT INTO staging.{table} SELECT * FROM raw.{table}",
        )
        tasks.append(task)
