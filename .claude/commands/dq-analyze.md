Analyze DAGs in this project to discover data operators and datasets.

Run the dq-agent CLI to analyze DAGs:

```
dq-agent analyze --dags-path $ARGUMENTS
```

If no path is provided, use the default `dags/` directory.

After running, review the output and summarize:
1. How many DAGs were found
2. What data operators are used (Snowflake, BigQuery, etc.)
3. What datasets (tables) were discovered
4. Any warnings about dynamic DAGs or unparseable files

If the user wants to proceed, suggest running `/dq-generate` next to compute norms and generate checks.
