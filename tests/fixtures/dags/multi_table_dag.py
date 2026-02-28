"""DAG fixture with multiple tables and operators for testing."""

from airflow import DAG
from airflow.providers.snowflake.operators.snowflake import SnowflakeOperator
from airflow.providers.common.sql.operators.sql import SQLExecuteQueryOperator
from datetime import datetime

with DAG(
    dag_id="multi_table_dag",
    start_date=datetime(2024, 1, 1),
    schedule_interval="@daily",
) as dag:

    ingest_orders = SnowflakeOperator(
        task_id="ingest_orders",
        snowflake_conn_id="snowflake_default",
        sql="INSERT INTO staging.orders SELECT * FROM raw.orders_stream",
    )

    ingest_products = SnowflakeOperator(
        task_id="ingest_products",
        snowflake_conn_id="snowflake_default",
        sql="INSERT INTO staging.products SELECT * FROM raw.products_feed",
    )

    join_data = SnowflakeOperator(
        task_id="join_order_products",
        snowflake_conn_id="snowflake_default",
        sql="""
            INSERT INTO warehouse.order_details
            SELECT o.*, p.product_name, p.category
            FROM staging.orders o
            JOIN staging.products p ON o.product_id = p.product_id
        """,
    )

    build_summary = SQLExecuteQueryOperator(
        task_id="build_daily_summary",
        conn_id="snowflake_default",
        sql="""
            INSERT INTO reporting.daily_order_summary
            SELECT
                order_date,
                category,
                COUNT(*) as order_count,
                SUM(amount) as total_amount
            FROM warehouse.order_details
            GROUP BY order_date, category
        """,
    )

    [ingest_orders, ingest_products] >> join_data >> build_summary
