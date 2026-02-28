Run the complete data quality agent pipeline: analyze, generate checks, validate, and optionally deploy.

## Step 1: Analyze
```
dq-agent analyze --dags-path $ARGUMENTS --output /tmp/dq-analysis.json
```

Review the analysis results and present a summary of discovered DAGs and datasets.

## Step 2: Generate Checks (Dry Run)
```
dq-agent generate --dags-path $ARGUMENTS --dry-run --output /tmp/dq-checks.json
```

Present the generated diffs to the user for review. Explain each check type and its thresholds.

## Step 3: Apply (after user approval)
```
dq-agent generate --dags-path $ARGUMENTS --no-dry-run
```

## Step 4: Validate
```
dq-agent validate --project-path .
```

## Step 5: Deploy (only if user explicitly requests)
```
dq-agent deploy --project-path . --method cli
```

Always confirm with the user before deploying. Show what will be deployed and to which environment.
