"""Tests for the DAG AST parser."""

from __future__ import annotations

from pathlib import Path

import pytest

from dq_agent.analysis.ast_parser import DAGFileParser

DAGS_DIR = Path(__file__).parent.parent / "fixtures" / "dags"


class TestDAGFileParser:
    def test_parse_simple_etl(self):
        parser = DAGFileParser(DAGS_DIR / "simple_etl.py")
        profile = parser.parse()

        assert profile.dag_id == "simple_etl"
        assert len(profile.tasks) == 3
        assert profile.is_dynamic is False

        task_ids = [t.task_id for t in profile.tasks]
        assert "extract_data" in task_ids
        assert "transform_data" in task_ids
        assert "load_dimensions" in task_ids

    def test_parse_extracts_sql(self):
        parser = DAGFileParser(DAGS_DIR / "simple_etl.py")
        profile = parser.parse()

        transform = next(t for t in profile.tasks if t.task_id == "transform_data")
        assert transform.sql is not None
        assert "warehouse.sales_fact" in transform.sql

    def test_parse_extracts_conn_id(self):
        parser = DAGFileParser(DAGS_DIR / "simple_etl.py")
        profile = parser.parse()

        for task in profile.tasks:
            assert task.conn_id == "snowflake_default"

    def test_parse_extracts_datasets(self):
        parser = DAGFileParser(DAGS_DIR / "simple_etl.py")
        profile = parser.parse()

        dataset_names = [d.fully_qualified_name for d in profile.datasets]
        assert any("sales_fact" in name for name in dataset_names)

    def test_parse_detects_dependencies(self):
        parser = DAGFileParser(DAGS_DIR / "simple_etl.py")
        profile = parser.parse()

        extract = next(t for t in profile.tasks if t.task_id == "extract_data")
        assert "transform_data" in extract.downstream_task_ids

        transform = next(t for t in profile.tasks if t.task_id == "transform_data")
        assert "extract_data" in transform.upstream_task_ids

    def test_parse_jinja_sql(self):
        parser = DAGFileParser(DAGS_DIR / "jinja_sql_dag.py")
        profile = parser.parse()

        assert profile.dag_id == "jinja_sql_dag"
        assert len(profile.tasks) == 2

        # Should still extract table names despite Jinja
        dataset_names = [d.fully_qualified_name for d in profile.datasets]
        assert any("daily_metrics" in name for name in dataset_names)

    def test_parse_multi_table(self):
        parser = DAGFileParser(DAGS_DIR / "multi_table_dag.py")
        profile = parser.parse()

        assert profile.dag_id == "multi_table_dag"
        assert len(profile.tasks) == 4

    def test_parse_dynamic_dag(self):
        parser = DAGFileParser(DAGS_DIR / "dynamic_dag.py")
        profile = parser.parse()

        assert profile.dag_id == "dynamic_dag"
        assert profile.is_dynamic is True
        assert any("Dynamic DAG" in w for w in profile.warnings)

    def test_parse_nonexistent_file_raises(self):
        from dq_agent.exceptions import AnalysisError

        parser = DAGFileParser("/nonexistent/file.py")
        with pytest.raises(AnalysisError, match="Cannot read"):
            parser.parse()

    def test_parse_invalid_syntax_raises(self, tmp_path):
        from dq_agent.exceptions import AnalysisError

        bad_file = tmp_path / "bad.py"
        bad_file.write_text("def broken(:\n  pass")
        parser = DAGFileParser(bad_file)
        with pytest.raises(AnalysisError, match="Syntax error"):
            parser.parse()
