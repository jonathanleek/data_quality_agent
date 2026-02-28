"""Click CLI entry point for the Data Quality Agent."""

from __future__ import annotations

import asyncio
import json
import sys

import click
from rich.console import Console
from rich.table import Table

from dq_agent.config import load_config, merge_cli_overrides

console = Console()


@click.group()
@click.option("--config", "-c", "config_path", default=None, help="Path to dq_config.yaml")
@click.pass_context
def cli(ctx: click.Context, config_path: str | None) -> None:
    """Data Quality Agent — analyze DAGs, compute norms, inject checks."""
    ctx.ensure_object(dict)
    try:
        ctx.obj["config"] = load_config(config_path)
    except Exception as e:
        console.print(f"[red]Config error: {e}[/red]")
        sys.exit(1)


@cli.command()
@click.option("--dag-id", "-d", multiple=True, help="Specific DAG ID(s) to analyze")
@click.option("--dags-path", "-p", default=None, help="Path to DAGs directory")
@click.option("--output", "-o", default=None, help="Output file (JSON)")
@click.pass_context
def analyze(
    ctx: click.Context,
    dag_id: tuple[str, ...],
    dags_path: str | None,
    output: str | None,
) -> None:
    """Analyze DAGs to discover data operators and datasets."""
    from dq_agent.analysis.analyzer import DAGAnalyzer

    config = ctx.obj["config"]
    analyzer = DAGAnalyzer(config)

    console.print("[blue]Analyzing DAGs...[/blue]")

    profiles = asyncio.run(
        analyzer.analyze(
            dag_ids=list(dag_id) if dag_id else None,
            dags_path=dags_path,
        )
    )

    # Display results
    table = Table(title="DAG Analysis Results")
    table.add_column("DAG ID", style="cyan")
    table.add_column("Tasks", justify="right")
    table.add_column("Datasets", justify="right")
    table.add_column("Dynamic", justify="center")
    table.add_column("Warnings", justify="right")

    for profile in profiles:
        table.add_row(
            profile.dag_id,
            str(len(profile.tasks)),
            str(len(profile.datasets)),
            "Yes" if profile.is_dynamic else "No",
            str(len(profile.warnings)),
        )

    console.print(table)

    # Show datasets
    all_datasets = [ds for p in profiles for ds in p.datasets]
    if all_datasets:
        ds_table = Table(title="Discovered Datasets")
        ds_table.add_column("Dataset", style="green")
        ds_table.add_column("Warehouse", style="yellow")
        ds_table.add_column("Source Tasks")
        ds_table.add_column("Columns", justify="right")

        for ds in all_datasets:
            ds_table.add_row(
                ds.fully_qualified_name,
                ds.warehouse_type.value,
                ", ".join(ds.source_task_ids),
                str(len(ds.columns)),
            )
        console.print(ds_table)

    if output:
        data = [p.model_dump() for p in profiles]
        with open(output, "w") as f:
            json.dump(data, f, indent=2, default=str)
        console.print(f"[green]Results written to {output}[/green]")


@cli.command()
@click.option("--dag-id", "-d", multiple=True, help="Specific DAG ID(s)")
@click.option("--dags-path", "-p", default=None, help="Path to DAGs directory")
@click.option("--dry-run/--no-dry-run", default=True, help="Generate diffs without modifying files")
@click.option("--track", "-t", type=click.Choice(["a", "b"]), default="b", help="Injection track")
@click.option("--output", "-o", default=None, help="Output file (JSON)")
@click.pass_context
def generate(
    ctx: click.Context,
    dag_id: tuple[str, ...],
    dags_path: str | None,
    dry_run: bool,
    track: str,
    output: str | None,
) -> None:
    """Generate data quality checks for discovered datasets."""
    from dq_agent.analysis.analyzer import DAGAnalyzer
    from dq_agent.norms.calculator import NormCalculator
    from dq_agent.injection.track_b import TrackBInjector
    from dq_agent.injection.track_a import TrackAInjector

    config = ctx.obj["config"]

    # 1. Analyze
    console.print("[blue]Step 1/3: Analyzing DAGs...[/blue]")
    analyzer = DAGAnalyzer(config)
    profiles = asyncio.run(
        analyzer.analyze(
            dag_ids=list(dag_id) if dag_id else None,
            dags_path=dags_path,
        )
    )

    # 2. Compute norms
    console.print("[blue]Step 2/3: Computing norms...[/blue]")
    calculator = NormCalculator(config)
    norms = asyncio.run(calculator.compute_norms(profiles))

    if not norms:
        console.print("[yellow]No norms computed — no checks to generate[/yellow]")
        return

    # 3. Generate + apply checks
    console.print("[blue]Step 3/3: Generating checks...[/blue]")

    if track == "b":
        injector = TrackBInjector(config)
        artifacts_by_file = injector.generate_all_checks(profiles, norms)
        results = injector.apply(artifacts_by_file, dry_run=dry_run)

        for result in results:
            status = "[green]OK[/green]" if result.success else "[red]FAILED[/red]"
            console.print(f"\n{status} {result.file_path}")
            if result.diff:
                console.print(result.diff)
            for err in result.errors:
                console.print(f"  [red]{err}[/red]")

        total_checks = sum(len(r.checks_applied) for r in results)
        console.print(f"\n[green]Generated {total_checks} checks across {len(results)} file(s)[/green]")

        if dry_run:
            console.print("[yellow]Dry-run mode — no files were modified[/yellow]")

    elif track == "a":
        injector_a = TrackAInjector(config)
        all_artifacts: list = []
        for profile in profiles:
            for ds in profile.datasets:
                ds_norms = norms.get(ds.fully_qualified_name)
                if ds_norms:
                    checks = injector_a.generate_checks(ds.fully_qualified_name, ds_norms, config)
                    all_artifacts.extend(checks)

        result = asyncio.run(injector_a.apply(all_artifacts, dry_run=dry_run))
        console.print(result.diff if result.diff else "No monitors to create")

    if output:
        with open(output, "w") as f:
            json.dump(
                [r.model_dump() for r in results] if track == "b" else [result.model_dump()],
                f,
                indent=2,
                default=str,
            )
        console.print(f"[green]Results written to {output}[/green]")


@cli.command()
@click.option("--project-path", "-p", default=None, help="Path to Astro project")
@click.pass_context
def validate(ctx: click.Context, project_path: str | None) -> None:
    """Validate DAG files before deployment."""
    from dq_agent.deploy.deployer import Deployer

    config = ctx.obj["config"]
    deployer = Deployer(config)

    console.print("[blue]Validating DAGs...[/blue]")
    results = deployer.validate(project_path)

    all_valid = all(r.is_valid for r in results)
    if all_valid:
        console.print("[green]All DAG files are valid![/green]")
    else:
        console.print("[red]Validation failed[/red]")
        sys.exit(1)


@cli.command()
@click.option("--project-path", "-p", default=None, help="Path to Astro project")
@click.option("--deployment-id", default=None, help="Astro deployment ID")
@click.option("--method", type=click.Choice(["cli", "api"]), default="cli", help="Deploy method")
@click.option("--force", is_flag=True, help="Force deploy without confirmation")
@click.pass_context
def deploy(
    ctx: click.Context,
    project_path: str | None,
    deployment_id: str | None,
    method: str,
    force: bool,
) -> None:
    """Deploy modified DAGs to Astro."""
    from dq_agent.deploy.deployer import Deployer

    config = ctx.obj["config"]
    deployer = Deployer(config)

    # Validate first
    console.print("[blue]Pre-deploy validation...[/blue]")
    results = deployer.validate(project_path)
    if not all(r.is_valid for r in results):
        console.print("[red]Validation failed — aborting deploy[/red]")
        sys.exit(1)

    if method == "cli":
        deployer.deploy_via_cli(project_path, deployment_id, force)
    elif method == "api":
        if not deployment_id:
            console.print("[red]--deployment-id is required for API deploy[/red]")
            sys.exit(1)
        asyncio.run(deployer.deploy_via_api(deployment_id, project_path))


if __name__ == "__main__":
    cli()
