"""SQL parsing and table extraction using sqlglot with Jinja template handling."""

from __future__ import annotations

import re

import sqlglot
from sqlglot import exp

from dq_agent.exceptions import SQLExtractionError


# Regex to match Jinja2 template expressions: {{ ... }} and {% ... %}
_JINJA_EXPR = re.compile(r"\{\{.*?\}\}", re.DOTALL)
_JINJA_BLOCK = re.compile(r"\{%.*?%\}", re.DOTALL)
_JINJA_COMMENT = re.compile(r"\{#.*?#\}", re.DOTALL)

# Placeholder to replace Jinja expressions with valid SQL identifiers
_JINJA_PLACEHOLDER_PREFIX = "__dq_jinja_"
_counter = 0


def _next_placeholder() -> str:
    global _counter
    _counter += 1
    return f"{_JINJA_PLACEHOLDER_PREFIX}{_counter}"


def strip_jinja(sql: str) -> str:
    """Replace Jinja2 template expressions with SQL-safe placeholders.

    This allows sqlglot to parse the SQL structure even when Jinja
    templates are present. Block tags are removed entirely since they
    don't contribute SQL tokens.
    """
    # Remove comments first
    result = _JINJA_COMMENT.sub("", sql)
    # Remove block tags ({% if %}, {% for %}, etc.)
    result = _JINJA_BLOCK.sub("", result)
    # Replace expression tags with identifiers
    result = _JINJA_EXPR.sub(lambda _: _next_placeholder(), result)
    return result


def extract_tables(sql: str, dialect: str | None = None) -> list[TableRef]:
    """Extract table references from a SQL statement.

    Handles Jinja2 templates by replacing them with placeholders before parsing.
    Returns fully qualified table names where available.
    """
    cleaned = strip_jinja(sql)

    try:
        parsed = sqlglot.parse(cleaned, dialect=dialect)
    except sqlglot.errors.ParseError as e:
        raise SQLExtractionError(f"Failed to parse SQL: {e}") from e

    tables: list[TableRef] = []
    seen: set[str] = set()

    for statement in parsed:
        if statement is None:
            continue
        for table in statement.find_all(exp.Table):
            ref = _table_to_ref(table)
            if ref and ref.full_name not in seen:
                seen.add(ref.full_name)
                tables.append(ref)

    return tables


class TableRef:
    """A reference to a SQL table."""

    def __init__(
        self,
        table: str,
        schema: str | None = None,
        database: str | None = None,
    ) -> None:
        self.table = table
        self.schema = schema
        self.database = database

    @property
    def full_name(self) -> str:
        parts = []
        if self.database:
            parts.append(self.database)
        if self.schema:
            parts.append(self.schema)
        parts.append(self.table)
        return ".".join(parts)

    def __repr__(self) -> str:
        return f"TableRef({self.full_name!r})"

    def __eq__(self, other: object) -> bool:
        if not isinstance(other, TableRef):
            return NotImplemented
        return self.full_name == other.full_name

    def __hash__(self) -> int:
        return hash(self.full_name)


def _table_to_ref(table: exp.Table) -> TableRef | None:
    """Convert a sqlglot Table expression to a TableRef."""
    name = table.name
    if not name or name.startswith(_JINJA_PLACEHOLDER_PREFIX):
        return None

    db_node = table.args.get("db")
    catalog_node = table.args.get("catalog")

    schema_name = db_node.name if db_node and not db_node.name.startswith(_JINJA_PLACEHOLDER_PREFIX) else None
    database = catalog_node.name if catalog_node and not catalog_node.name.startswith(_JINJA_PLACEHOLDER_PREFIX) else None

    return TableRef(table=name, schema=schema_name, database=database)
