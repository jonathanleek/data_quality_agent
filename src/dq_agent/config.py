"""Configuration loading and validation for the Data Quality Agent."""

from __future__ import annotations

import fnmatch
from pathlib import Path
from typing import Any

import yaml
from pydantic import BaseModel, Field

from dq_agent.exceptions import ConfigError
from dq_agent.models import CheckBackend, FailureBehavior


class DatasetOverride(BaseModel):
    """Per-dataset configuration override using glob patterns."""

    dataset: str
    row_count_tolerance: float | None = None
    null_tolerance: float | None = None
    freshness_tolerance: float | None = None
    schema_strict: bool | None = None
    check_backend: CheckBackend | None = None
    failure_behavior: FailureBehavior | None = None
    enabled_checks: list[str] | None = None


class DefaultsConfig(BaseModel):
    """Default configuration values."""

    lookback_days: int = 30
    row_count_tolerance: float = 0.15
    null_tolerance: float = 0.05
    freshness_tolerance: float = 1.5
    schema_strict: bool = True
    check_backend: CheckBackend = CheckBackend.NATIVE
    failure_behavior: FailureBehavior = FailureBehavior.BLOCK
    enabled_checks: list[str] = Field(
        default_factory=lambda: ["row_count", "null_check", "schema_drift", "freshness"]
    )


class ConnectionConfig(BaseModel):
    """Connection/auth configuration."""

    airflow_api_url: str | None = None
    airflow_api_token_env: str = "AIRFLOW_API_TOKEN"
    astro_api_token_env: str = "ASTRO_API_TOKEN"
    openlineage_url: str | None = None
    openlineage_token_env: str = "OPENLINEAGE_API_TOKEN"
    warehouse_conn_id: str | None = None


class DQConfig(BaseModel):
    """Root configuration model."""

    defaults: DefaultsConfig = Field(default_factory=DefaultsConfig)
    connections: ConnectionConfig = Field(default_factory=ConnectionConfig)
    overrides: list[DatasetOverride] = Field(default_factory=list)
    project_path: str | None = None
    dags_path: str = "dags"

    def get_dataset_config(self, dataset_name: str) -> DefaultsConfig:
        """Get effective config for a dataset, applying matching overrides."""
        effective = self.defaults.model_copy()

        for override in self.overrides:
            if fnmatch.fnmatch(dataset_name, override.dataset):
                override_data = override.model_dump(exclude={"dataset"}, exclude_none=True)
                for key, value in override_data.items():
                    setattr(effective, key, value)

        return effective


def load_config(config_path: str | Path | None = None) -> DQConfig:
    """Load configuration from a YAML file, falling back to defaults."""
    if config_path is None:
        candidates = [
            Path("dq_config.yaml"),
            Path("dq_config.yml"),
            Path(".dq_config.yaml"),
            Path(".dq_config.yml"),
        ]
        for candidate in candidates:
            if candidate.exists():
                config_path = candidate
                break

    if config_path is None:
        return DQConfig()

    path = Path(config_path)
    if not path.exists():
        raise ConfigError(f"Config file not found: {path}")

    try:
        with open(path) as f:
            raw = yaml.safe_load(f)
    except yaml.YAMLError as e:
        raise ConfigError(f"Invalid YAML in {path}: {e}") from e

    if raw is None:
        return DQConfig()

    if not isinstance(raw, dict):
        raise ConfigError(f"Config file must contain a YAML mapping, got {type(raw).__name__}")

    try:
        return DQConfig.model_validate(raw)
    except Exception as e:
        raise ConfigError(f"Invalid config: {e}") from e


def merge_cli_overrides(config: DQConfig, overrides: dict[str, Any]) -> DQConfig:
    """Merge CLI flag overrides into config."""
    data = config.model_dump()

    for key, value in overrides.items():
        if value is None:
            continue
        if key in data.get("defaults", {}):
            data["defaults"][key] = value
        elif key in data:
            data[key] = value

    return DQConfig.model_validate(data)
