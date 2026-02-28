"""Pydantic models for the Data Quality Agent."""

from __future__ import annotations

from enum import Enum
from typing import Any

from pydantic import BaseModel, Field


# --- Enums ---


class WarehouseType(str, Enum):
    SNOWFLAKE = "snowflake"
    BIGQUERY = "bigquery"
    POSTGRES = "postgres"
    REDSHIFT = "redshift"
    DATABRICKS = "databricks"
    UNKNOWN = "unknown"


class CheckType(str, Enum):
    ROW_COUNT = "row_count"
    NULL_CHECK = "null_check"
    SCHEMA_DRIFT = "schema_drift"
    FRESHNESS = "freshness"


class FailureBehavior(str, Enum):
    BLOCK = "block"
    WARN = "warn"


class CheckBackend(str, Enum):
    NATIVE = "native"
    GREAT_EXPECTATIONS = "great_expectations"


class SourcePriority(str, Enum):
    OBSERVE = "observe"
    OPENLINEAGE = "openlineage"
    WAREHOUSE = "warehouse"


# --- Analysis Models ---


class OperatorInfo(BaseModel):
    """Metadata about a known Airflow operator class."""

    class_name: str
    module_path: str
    sql_param: str | None = None
    conn_id_param: str = "conn_id"
    warehouse_type: WarehouseType = WarehouseType.UNKNOWN
    is_data_operator: bool = True


class TaskProfile(BaseModel):
    """Profile of a single Airflow task extracted from a DAG."""

    task_id: str
    operator_class: str
    sql: str | None = None
    conn_id: str | None = None
    warehouse_type: WarehouseType = WarehouseType.UNKNOWN
    upstream_task_ids: list[str] = Field(default_factory=list)
    downstream_task_ids: list[str] = Field(default_factory=list)
    extra_kwargs: dict[str, Any] = Field(default_factory=dict)


class DatasetProfile(BaseModel):
    """Profile of a dataset (table) discovered during analysis."""

    fully_qualified_name: str
    database: str | None = None
    schema_name: str | None = None
    table_name: str
    warehouse_type: WarehouseType = WarehouseType.UNKNOWN
    source_task_ids: list[str] = Field(default_factory=list)
    columns: list[ColumnProfile] = Field(default_factory=list)


class ColumnProfile(BaseModel):
    """Profile of a single column in a dataset."""

    name: str
    data_type: str | None = None
    is_nullable: bool = True
    is_primary_key: bool = False


class DAGProfile(BaseModel):
    """Complete profile of an analyzed DAG."""

    dag_id: str
    file_path: str | None = None
    tasks: list[TaskProfile] = Field(default_factory=list)
    datasets: list[DatasetProfile] = Field(default_factory=list)
    is_dynamic: bool = False
    warnings: list[str] = Field(default_factory=list)


# --- Norm Models ---


class RowCountNorm(BaseModel):
    """Expected row count bounds."""

    mean: float
    stddev: float
    min_threshold: int
    max_threshold: int
    sample_count: int = 0


class NullRateNorm(BaseModel):
    """Expected null rate for a column."""

    column_name: str
    observed_max_rate: float
    threshold: float
    sample_count: int = 0


class FreshnessNorm(BaseModel):
    """Expected data freshness bounds."""

    mean_interval_seconds: float
    max_threshold_seconds: float
    sample_count: int = 0


class SchemaNorm(BaseModel):
    """Expected schema definition."""

    expected_columns: list[ColumnProfile]
    expected_column_count: int


class NormSet(BaseModel):
    """Complete set of computed norms for a dataset."""

    dataset: str
    row_count: RowCountNorm | None = None
    null_rates: list[NullRateNorm] = Field(default_factory=list)
    freshness: FreshnessNorm | None = None
    schema_norm: SchemaNorm | None = None
    confidence: float = Field(default=1.0, ge=0.0, le=1.0)
    source: SourcePriority = SourcePriority.WAREHOUSE
    warnings: list[str] = Field(default_factory=list)


# --- Injection Models ---


class CheckArtifact(BaseModel):
    """A generated data quality check ready for injection."""

    check_type: CheckType
    task_id: str
    target_dataset: str
    upstream_task_id: str
    operator_class: str
    operator_kwargs: dict[str, Any] = Field(default_factory=dict)
    imports_required: list[str] = Field(default_factory=list)
    generated_code: str = ""
    conn_id: str | None = None


class DiffHunk(BaseModel):
    """A single diff hunk for display."""

    file_path: str
    original_lines: list[str] = Field(default_factory=list)
    modified_lines: list[str] = Field(default_factory=list)
    start_line: int = 0


class ApplyResult(BaseModel):
    """Result of applying check injection to a DAG file."""

    dag_id: str
    file_path: str
    checks_applied: list[CheckArtifact] = Field(default_factory=list)
    diff: str = ""
    success: bool = True
    errors: list[str] = Field(default_factory=list)
    dry_run: bool = True


class ValidationResult(BaseModel):
    """Result of pre-deploy validation."""

    file_path: str
    is_valid: bool = True
    parse_errors: list[str] = Field(default_factory=list)
    warnings: list[str] = Field(default_factory=list)


# Rebuild models that have forward references
DatasetProfile.model_rebuild()
