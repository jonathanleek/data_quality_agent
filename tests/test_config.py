"""Tests for configuration loading and validation."""

from __future__ import annotations

from pathlib import Path

import pytest

from dq_agent.config import DQConfig, DefaultsConfig, load_config, merge_cli_overrides
from dq_agent.exceptions import ConfigError
from dq_agent.models import CheckBackend, FailureBehavior

CONFIGS_DIR = Path(__file__).parent / "fixtures" / "configs"


class TestLoadConfig:
    def test_load_defaults_when_no_file(self, tmp_path):
        """Loading with no config file returns defaults."""
        import os
        orig = os.getcwd()
        os.chdir(tmp_path)
        try:
            config = load_config()
            assert config.defaults.lookback_days == 30
            assert config.defaults.row_count_tolerance == 0.15
            assert config.defaults.null_tolerance == 0.05
        finally:
            os.chdir(orig)

    def test_load_basic_config(self):
        config = load_config(CONFIGS_DIR / "basic_config.yaml")
        assert config.defaults.lookback_days == 30
        assert config.defaults.row_count_tolerance == 0.15
        assert config.connections.airflow_api_url == "https://example.astronomer.io"
        assert len(config.overrides) == 2

    def test_load_nonexistent_file_raises(self):
        with pytest.raises(ConfigError, match="Config file not found"):
            load_config("/nonexistent/path.yaml")

    def test_load_invalid_yaml_raises(self, tmp_path):
        bad_file = tmp_path / "bad.yaml"
        bad_file.write_text(": : : invalid")
        with pytest.raises(ConfigError, match="Invalid YAML"):
            load_config(bad_file)

    def test_load_non_mapping_raises(self, tmp_path):
        bad_file = tmp_path / "list.yaml"
        bad_file.write_text("- item1\n- item2")
        with pytest.raises(ConfigError, match="must contain a YAML mapping"):
            load_config(bad_file)

    def test_load_empty_yaml_returns_defaults(self, tmp_path):
        empty_file = tmp_path / "empty.yaml"
        empty_file.write_text("")
        config = load_config(empty_file)
        assert config.defaults.lookback_days == 30


class TestDatasetConfig:
    def test_no_overrides_returns_defaults(self):
        config = DQConfig()
        effective = config.get_dataset_config("some.random.table")
        assert effective.row_count_tolerance == 0.15
        assert effective.null_tolerance == 0.05

    def test_exact_match_override(self):
        config = load_config(CONFIGS_DIR / "basic_config.yaml")
        effective = config.get_dataset_config("warehouse.sales_fact")
        assert effective.row_count_tolerance == 0.25  # overridden
        assert effective.null_tolerance == 0.05  # default

    def test_glob_pattern_override(self):
        config = load_config(CONFIGS_DIR / "basic_config.yaml")
        effective = config.get_dataset_config("warehouse.dim_customers")
        assert effective.null_tolerance == 0.01  # overridden by dim_* pattern
        assert effective.row_count_tolerance == 0.15  # default

    def test_non_matching_glob(self):
        config = load_config(CONFIGS_DIR / "basic_config.yaml")
        effective = config.get_dataset_config("staging.raw_events")
        assert effective.null_tolerance == 0.05  # no match, default


class TestMergeCLIOverrides:
    def test_merge_defaults(self):
        config = DQConfig()
        merged = merge_cli_overrides(config, {"lookback_days": 60})
        assert merged.defaults.lookback_days == 60

    def test_merge_none_values_ignored(self):
        config = DQConfig()
        merged = merge_cli_overrides(config, {"lookback_days": None})
        assert merged.defaults.lookback_days == 30  # unchanged

    def test_merge_top_level(self):
        config = DQConfig()
        merged = merge_cli_overrides(config, {"dags_path": "my_dags"})
        assert merged.dags_path == "my_dags"
