"""DAG fixture with Jinja-templated SQL for testing."""

from airflow import DAG
from airflow.providers.snowflake.operators.snowflake import SnowflakeOperator
from datetime import datetime

with DAG(
    dag_id="jinja_sql_dag",
    start_date=datetime(2024, 1, 1),
    schedule_interval="@daily",
) as dag:

    load_data = SnowflakeOperator(
        task_id="load_daily_data",
        snowflake_conn_id="snowflake_default",
        sql="""
            INSERT INTO analytics.daily_metrics
            SELECT *
            FROM raw.events
            WHERE event_date = '{{ ds }}'
            AND partition_key = '{{ params.partition }}'
        """,
    )

    aggregate = SnowflakeOperator(
        task_id="aggregate_metrics",
        snowflake_conn_id="snowflake_default",
        sql="""
            INSERT INTO analytics.weekly_rollup
            SELECT
                DATE_TRUNC('week', event_date) as week,
                COUNT(*) as event_count,
                SUM(amount) as total_amount
            FROM analytics.daily_metrics
            WHERE event_date >= '{{ macros.ds_add(ds, -7) }}'
            GROUP BY 1
        """,
    )

    load_data >> aggregate
