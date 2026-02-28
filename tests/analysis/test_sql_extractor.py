"""Tests for SQL extraction and table reference parsing."""

from __future__ import annotations

import pytest

from dq_agent.analysis.sql_extractor import TableRef, extract_tables, strip_jinja
from dq_agent.exceptions import SQLExtractionError


class TestStripJinja:
    def test_strips_expressions(self):
        sql = "SELECT * FROM table WHERE date = '{{ ds }}'"
        result = strip_jinja(sql)
        assert "{{" not in result
        assert "}}" not in result

    def test_strips_blocks(self):
        sql = "{% if condition %}SELECT * FROM a{% else %}SELECT * FROM b{% endif %}"
        result = strip_jinja(sql)
        assert "{%" not in result
        assert "%}" not in result

    def test_strips_comments(self):
        sql = "SELECT * FROM table {# this is a comment #}"
        result = strip_jinja(sql)
        assert "{#" not in result

    def test_preserves_non_jinja(self):
        sql = "SELECT id, name FROM users WHERE id = 1"
        result = strip_jinja(sql)
        assert result == sql


class TestExtractTables:
    def test_simple_select(self):
        tables = extract_tables("SELECT * FROM users")
        assert len(tables) == 1
        assert tables[0].table == "users"

    def test_qualified_table(self):
        tables = extract_tables("SELECT * FROM schema.users")
        assert len(tables) == 1
        assert tables[0].table == "users"
        assert tables[0].schema == "schema"

    def test_fully_qualified_table(self):
        tables = extract_tables("SELECT * FROM db.schema.users")
        assert len(tables) == 1
        assert tables[0].table == "users"
        assert tables[0].schema == "schema"
        assert tables[0].database == "db"

    def test_multiple_tables_join(self):
        sql = "SELECT * FROM orders o JOIN products p ON o.product_id = p.product_id"
        tables = extract_tables(sql)
        table_names = {t.table for t in tables}
        assert "orders" in table_names
        assert "products" in table_names

    def test_insert_into(self):
        sql = "INSERT INTO warehouse.sales_fact SELECT * FROM staging.events"
        tables = extract_tables(sql)
        table_names = {t.table for t in tables}
        assert "sales_fact" in table_names
        assert "events" in table_names

    def test_jinja_template(self):
        sql = """
            INSERT INTO analytics.daily_metrics
            SELECT * FROM raw.events
            WHERE event_date = '{{ ds }}'
        """
        tables = extract_tables(sql)
        table_names = {t.table for t in tables}
        assert "daily_metrics" in table_names
        assert "events" in table_names

    def test_subquery(self):
        sql = """
            SELECT * FROM (
                SELECT id, name FROM users WHERE active = true
            ) AS active_users
        """
        tables = extract_tables(sql)
        assert any(t.table == "users" for t in tables)

    def test_cte(self):
        sql = """
            WITH active AS (
                SELECT * FROM users WHERE active = true
            )
            SELECT * FROM active JOIN orders ON active.id = orders.user_id
        """
        tables = extract_tables(sql)
        table_names = {t.table for t in tables}
        assert "users" in table_names
        assert "orders" in table_names

    def test_invalid_sql_raises(self):
        with pytest.raises(SQLExtractionError):
            extract_tables("NOT VALID SQL AT ALL )()(")

    def test_empty_sql(self):
        tables = extract_tables("")
        assert tables == []

    def test_snowflake_dialect(self):
        sql = "SELECT * FROM db.schema.table"
        tables = extract_tables(sql, dialect="snowflake")
        assert len(tables) >= 1


class TestTableRef:
    def test_full_name_simple(self):
        ref = TableRef(table="users")
        assert ref.full_name == "users"

    def test_full_name_qualified(self):
        ref = TableRef(table="users", schema="public", database="mydb")
        assert ref.full_name == "mydb.public.users"

    def test_equality(self):
        a = TableRef(table="users", schema="public")
        b = TableRef(table="users", schema="public")
        assert a == b

    def test_hash(self):
        a = TableRef(table="users", schema="public")
        b = TableRef(table="users", schema="public")
        assert hash(a) == hash(b)
        assert len({a, b}) == 1
