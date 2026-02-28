"""Shared test fixtures for dq-agent tests."""

from __future__ import annotations

from pathlib import Path

import pytest

from dq_agent.config import DQConfig, load_config
from dq_agent.models import (
    CheckType,
    ColumnProfile,
    DAGProfile,
    DatasetProfile,
    FreshnessNorm,
    NormSet,
    NullRateNorm,
    RowCountNorm,
    SchemaNorm,
    TaskProfile,
    WarehouseType,
)

FIXTURES_DIR = Path(__file__).parent / "fixtures"
DAGS_DIR = FIXTURES_DIR / "dags"
API_RESPONSES_DIR = FIXTURES_DIR / "api_responses"
CONFIGS_DIR = FIXTURES_DIR / "configs"


@pytest.fixture
def fixtures_dir() -> Path:
    return FIXTURES_DIR


@pytest.fixture
def dags_dir() -> Path:
    return DAGS_DIR


@pytest.fixture
def basic_config() -> DQConfig:
    return load_config(CONFIGS_DIR / "basic_config.yaml")


@pytest.fixture
def default_config() -> DQConfig:
    return DQConfig()


@pytest.fixture
def sample_dag_profile() -> DAGProfile:
    return DAGProfile(
        dag_id="simple_etl",
        file_path=str(DAGS_DIR / "simple_etl.py"),
        tasks=[
            TaskProfile(
                task_id="extract_data",
                operator_class="SnowflakeOperator",
                sql="SELECT * FROM raw.events INTO staging.events_staging",
                conn_id="snowflake_default",
                warehouse_type=WarehouseType.SNOWFLAKE,
                downstream_task_ids=["transform_data"],
            ),
            TaskProfile(
                task_id="transform_data",
                operator_class="SnowflakeOperator",
                sql="INSERT INTO warehouse.sales_fact SELECT event_id, customer_id, amount, event_date FROM staging.events_staging WHERE event_type = 'sale'",
                conn_id="snowflake_default",
                warehouse_type=WarehouseType.SNOWFLAKE,
                upstream_task_ids=["extract_data"],
                downstream_task_ids=["load_dimensions"],
            ),
            TaskProfile(
                task_id="load_dimensions",
                operator_class="SnowflakeOperator",
                sql="INSERT INTO warehouse.dim_customers SELECT DISTINCT customer_id, name FROM staging.events_staging",
                conn_id="snowflake_default",
                warehouse_type=WarehouseType.SNOWFLAKE,
                upstream_task_ids=["transform_data"],
            ),
        ],
        datasets=[
            DatasetProfile(
                fully_qualified_name="warehouse.sales_fact",
                schema_name="warehouse",
                table_name="sales_fact",
                warehouse_type=WarehouseType.SNOWFLAKE,
                source_task_ids=["transform_data"],
            ),
            DatasetProfile(
                fully_qualified_name="warehouse.dim_customers",
                schema_name="warehouse",
                table_name="dim_customers",
                warehouse_type=WarehouseType.SNOWFLAKE,
                source_task_ids=["load_dimensions"],
            ),
        ],
    )


@pytest.fixture
def sample_norm_set() -> NormSet:
    return NormSet(
        dataset="warehouse.sales_fact",
        row_count=RowCountNorm(
            mean=10000.0,
            stddev=500.0,
            min_threshold=9000,
            max_threshold=11000,
            sample_count=30,
        ),
        null_rates=[
            NullRateNorm(
                column_name="customer_id",
                observed_max_rate=0.0,
                threshold=0.05,
                sample_count=30,
            ),
            NullRateNorm(
                column_name="amount",
                observed_max_rate=0.02,
                threshold=0.07,
                sample_count=30,
            ),
        ],
        freshness=FreshnessNorm(
            mean_interval_seconds=86400.0,
            max_threshold_seconds=129600.0,
            sample_count=30,
        ),
        schema_norm=SchemaNorm(
            expected_columns=[
                ColumnProfile(name="event_id", data_type="NUMBER"),
                ColumnProfile(name="customer_id", data_type="VARCHAR"),
                ColumnProfile(name="amount", data_type="FLOAT"),
                ColumnProfile(name="event_date", data_type="DATE"),
            ],
            expected_column_count=4,
        ),
        confidence=1.0,
        source="observe",
    )
