"""Simple ETL DAG fixture for testing."""

from airflow import DAG
from airflow.providers.snowflake.operators.snowflake import SnowflakeOperator
from datetime import datetime

with DAG(
    dag_id="simple_etl",
    start_date=datetime(2024, 1, 1),
    schedule_interval="@daily",
    catchup=False,
) as dag:

    extract = SnowflakeOperator(
        task_id="extract_data",
        snowflake_conn_id="snowflake_default",
        sql="SELECT * FROM raw.events INTO staging.events_staging",
    )

    transform = SnowflakeOperator(
        task_id="transform_data",
        snowflake_conn_id="snowflake_default",
        sql="""
            INSERT INTO warehouse.sales_fact
            SELECT
                event_id,
                customer_id,
                amount,
                event_date
            FROM staging.events_staging
            WHERE event_type = 'sale'
        """,
    )

    load_dims = SnowflakeOperator(
        task_id="load_dimensions",
        snowflake_conn_id="snowflake_default",
        sql="INSERT INTO warehouse.dim_customers SELECT DISTINCT customer_id, name FROM staging.events_staging",
    )

    extract >> transform >> load_dims
