Generate data quality checks for DAGs in this project.

Run the full pipeline — analyze, compute norms, and generate checks:

```
dq-agent generate --dags-path $ARGUMENTS --dry-run
```

This runs in dry-run mode by default. Review the generated diffs and present them to the user.

For each modified DAG file, show:
1. What checks were generated (row count, null check, schema drift, freshness)
2. The diff showing the injected code
3. What thresholds were computed and why

If the user approves, apply the changes:

```
dq-agent generate --dags-path $ARGUMENTS --no-dry-run
```

After applying, run validation:

```
dq-agent validate --project-path .
```
