"""Tests for the norm calculator."""

from __future__ import annotations

import pytest

from dq_agent.config import DQConfig
from dq_agent.models import (
    ColumnProfile,
    DAGProfile,
    DatasetProfile,
    NormSet,
    WarehouseType,
)
from dq_agent.norms.calculator import NormCalculator


class TestNormCalculator:
    @pytest.mark.asyncio
    async def test_compute_norms_no_datasets(self, default_config):
        """Compute norms with no datasets returns empty dict."""
        calculator = NormCalculator(default_config)
        profiles = [DAGProfile(dag_id="test")]
        norms = await calculator.compute_norms(profiles)
        assert norms == {}

    @pytest.mark.asyncio
    async def test_compute_norms_warehouse_fallback(self, default_config):
        """Without API credentials, falls back to warehouse source."""
        calculator = NormCalculator(default_config)
        profiles = [
            DAGProfile(
                dag_id="test",
                datasets=[
                    DatasetProfile(
                        fully_qualified_name="db.schema.table",
                        table_name="table",
                        warehouse_type=WarehouseType.SNOWFLAKE,
                        columns=[
                            ColumnProfile(name="id", data_type="INT"),
                            ColumnProfile(name="name", data_type="VARCHAR"),
                        ],
                    ),
                ],
            )
        ]
        norms = await calculator.compute_norms(profiles)
        assert "db.schema.table" in norms
        norm_set = norms["db.schema.table"]
        assert norm_set.schema_norm is not None
        assert norm_set.schema_norm.expected_column_count == 2

    def test_merge_norms(self):
        primary = NormSet(
            dataset="test",
            row_count=None,
            confidence=0.8,
        )
        secondary = NormSet(
            dataset="test",
            confidence=1.0,
        )
        merged = NormCalculator._merge_norms(primary, secondary)
        assert merged.confidence == 0.8  # min of both
