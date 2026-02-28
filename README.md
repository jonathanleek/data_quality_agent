# dq-agent

A CLI tool that automatically adds data quality checks to Airflow DAGs. It analyzes your DAG files, computes statistical norms from historical data, and injects check tasks — without requiring Airflow as a dependency.

## How It Works

dq-agent operates in three stages:

### 1. Analyze

Parses your DAG files to discover data operators (Snowflake, BigQuery, Postgres, Redshift, Databricks) and the datasets they read from and write to. It uses a priority cascade:

- **Airflow REST API** — fetches task metadata from a running Airflow instance
- **OpenLineage** — enriches with dataset lineage (columns, schema)
- **AST parsing** — falls back to parsing DAG Python files directly, extracting operator instantiations, SQL statements (with Jinja template handling via sqlglot), and `>>` dependency chains

No Airflow installation is needed. Operator behavior is known statically from a built-in registry of 14+ operator classes.

### 2. Compute Norms

Calculates expected statistical bounds for each discovered dataset by querying historical data from (in priority order):

- **Astro Observe** — asset catalog metrics
- **OpenLineage** — run facets with data quality metrics
- **Warehouse INFORMATION_SCHEMA** — direct metadata queries

Computes thresholds for:
- **Row count** — min/max bounds from historical mean ± tolerance
- **Null rates** — per-column thresholds above observed maximums
- **Freshness** — maximum acceptable time since last update
- **Schema drift** — expected column count from INFORMATION_SCHEMA

### 3. Inject Checks

Generates Airflow check tasks and inserts them into your DAG files:

| Check Type | Operator | What It Does |
|---|---|---|
| Row count | `SQLThresholdCheckOperator` | Verifies `COUNT(*)` is within bounds |
| Null check | `SQLColumnCheckOperator` | Verifies null rates per column |
| Schema drift | `SQLCheckOperator` | Verifies column count hasn't changed |
| Freshness | `SQLThresholdCheckOperator` | Verifies data recency |

Injection uses a **hybrid AST approach**: parse with Python's `ast` module to understand structure, insert via string manipulation to preserve comments and formatting, then validate with `ast.parse()`. This gives safety without destroying readability.

Two injection tracks are available:
- **Track B** (default) — injects check tasks directly into DAG source files
- **Track A** — creates monitors in Astro Observe via API (no file changes)

All changes are **dry-run by default** — you see diffs before anything is modified.

## Installation

```bash
pip install -e ".[dev]"
```

Requires Python 3.11+.

## Usage

### Analyze DAGs

```bash
# Analyze DAGs in a directory
dq-agent analyze --dags-path /path/to/dags

# Analyze specific DAGs by ID
dq-agent analyze --dags-path /path/to/dags --dag-id my_dag_id

# Save results to JSON
dq-agent analyze --dags-path /path/to/dags --output analysis.json
```

### Generate Checks

```bash
# Dry-run: preview diffs without modifying files
dq-agent generate --dags-path /path/to/dags --dry-run

# Apply changes to DAG files
dq-agent generate --dags-path /path/to/dags --no-dry-run

# Use Astro Observe monitors instead of code injection
dq-agent generate --dags-path /path/to/dags --track a
```

### Validate

```bash
# Validate all DAG files parse correctly
dq-agent validate --project-path /path/to/project
```

### Deploy

```bash
# Deploy via Astro CLI
dq-agent deploy --project-path /path/to/project --method cli

# Deploy via Astro API
dq-agent deploy --project-path /path/to/project --method api --deployment-id <id>
```

### Using with Claude Code

Three slash commands are included:

- `/dq-analyze <dags-path>` — discover DAGs and datasets
- `/dq-generate <dags-path>` — generate checks with diff review
- `/dq-full <dags-path>` — full pipeline: analyze, generate, validate, deploy

## Configuration

Create a `dq_config.yaml` in your project root:

```yaml
defaults:
  lookback_days: 30
  row_count_tolerance: 0.15      # ±15% from historical mean
  null_tolerance: 0.05           # 5% above observed max null rate
  freshness_tolerance: 1.5       # 1.5x mean update interval
  schema_strict: true
  failure_behavior: block        # "block" or "warn" (soft_fail)
  enabled_checks:
    - row_count
    - null_check
    - schema_drift
    - freshness

connections:
  airflow_api_url: "https://your-instance.astronomer.io"
  airflow_api_token_env: "AIRFLOW_API_TOKEN"
  astro_api_token_env: "ASTRO_API_TOKEN"

# Per-dataset overrides (supports glob patterns)
overrides:
  - dataset: "warehouse.sales_fact"
    row_count_tolerance: 0.25
  - dataset: "warehouse.dim_*"
    null_tolerance: 0.01
```

Credentials are resolved from environment variables — the config only stores the variable names, never actual tokens.

## What Gets Injected

Given a DAG task like:

```python
transform = SnowflakeOperator(
    task_id="transform_data",
    snowflake_conn_id="snowflake_default",
    sql="INSERT INTO warehouse.sales_fact SELECT ... FROM staging.events",
)
```

dq-agent adds:

```python
from airflow.providers.common.sql.operators.sql import SQLThresholdCheckOperator

dq_row_count_warehouse_sales_fact = SQLThresholdCheckOperator(
    task_id="dq_row_count_warehouse_sales_fact",
    sql="SELECT COUNT(*) FROM warehouse.sales_fact",
    min_threshold=8500,
    max_threshold=11500,
    conn_id="snowflake_default",
)

transform_data >> dq_row_count_warehouse_sales_fact
```

## Supported Operators

| Operator | Provider | Warehouse |
|---|---|---|
| `SnowflakeOperator` | snowflake | Snowflake |
| `SnowflakeSqlApiOperator` | snowflake | Snowflake |
| `S3ToSnowflakeOperator` | snowflake | Snowflake |
| `BigQueryInsertJobOperator` | google | BigQuery |
| `BigQueryExecuteQueryOperator` | google | BigQuery |
| `PostgresOperator` | postgres | Postgres |
| `SQLExecuteQueryOperator` | common.sql | Auto-detect |
| `RedshiftSQLOperator` | amazon | Redshift |
| `S3ToRedshiftOperator` | amazon | Redshift |
| `DatabricksSqlOperator` | databricks | Databricks |
| `SqlSensor` | common.sql | Auto-detect |
| `SQLCheckOperator` | common.sql | Auto-detect |
| `SQLThresholdCheckOperator` | common.sql | Auto-detect |
| `SQLColumnCheckOperator` | common.sql | Auto-detect |

## Development

```bash
# Install with dev dependencies
pip install -e ".[dev]"

# Run tests
pytest tests/

# Lint
ruff check src/ tests/

# Type check
mypy src/dq_agent/
```

## Project Structure

```
src/dq_agent/
├── cli.py                  # Click CLI entry point
├── config.py               # YAML config loading with glob overrides
├── models.py               # Pydantic models
├── exceptions.py           # Custom exceptions
├── auth/manager.py         # Credential resolution from env vars
├── clients/http.py         # Async httpx client with retry
├── analysis/
│   ├── analyzer.py         # Orchestrator (API → OL → AST cascade)
│   ├── airflow_api.py      # Airflow REST API client
│   ├── openlineage.py      # OpenLineage data fetcher
│   ├── ast_parser.py       # Python AST parser for DAG files
│   ├── sql_extractor.py    # sqlglot SQL table extraction + Jinja handling
│   └── operator_registry.py # Static operator metadata map
├── norms/
│   ├── calculator.py       # Orchestrator (Observe → OL → warehouse)
│   ├── observe_source.py   # Astro Observe metrics
│   ├── openlineage_source.py # OL facet metrics
│   ├── warehouse_source.py # INFORMATION_SCHEMA queries
│   └── statistics.py       # Bounds/threshold computation
├── injection/
│   ├── base.py             # Injector protocol
│   ├── code_gen.py         # Check task code generation
│   ├── ast_injector.py     # Hybrid AST string insertion
│   ├── track_a.py          # Astro Observe monitors (API)
│   └── track_b.py          # DAG code injection
└── deploy/
    ├── deployer.py         # Deploy orchestrator
    ├── validator.py        # Pre-deploy ast.parse + astro dev parse
    ├── astro_cli.py        # astro deploy --dags wrapper
    └── deploy_api.py       # Astro Deploy API client
```
