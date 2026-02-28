"""Deploy orchestrator — coordinates validation and deployment."""

from __future__ import annotations

from pathlib import Path

from rich.console import Console

from dq_agent.config import DQConfig
from dq_agent.deploy.astro_cli import AstroCLI
from dq_agent.deploy.deploy_api import DeployAPIClient
from dq_agent.deploy.validator import DeployValidator
from dq_agent.exceptions import DeployError
from dq_agent.models import ValidationResult

console = Console()


class Deployer:
    """Orchestrates validation and deployment of modified DAGs."""

    def __init__(self, config: DQConfig) -> None:
        self._config = config
        self._validator = DeployValidator()
        self._astro_cli = AstroCLI()
        self._deploy_api = DeployAPIClient(config)

    def validate(self, project_path: str | None = None) -> list[ValidationResult]:
        """Run all validation checks."""
        path = Path(project_path or self._config.project_path or ".")
        dags_path = path / self._config.dags_path
        results: list[ValidationResult] = []

        # 1. Syntax validation
        syntax_results = self._validator.validate_directory(dags_path)
        results.extend(syntax_results)

        failed = [r for r in syntax_results if not r.is_valid]
        if failed:
            console.print(f"[red]{len(failed)} file(s) have syntax errors[/red]")
            for r in failed:
                for err in r.parse_errors:
                    console.print(f"  [red]{r.file_path}: {err}[/red]")
            return results

        console.print(f"[green]{len(syntax_results)} file(s) passed syntax validation[/green]")

        # 2. Astro parse validation (if available)
        astro_result = self._validator.validate_with_astro(path)
        if astro_result.parse_errors:
            results.append(astro_result)
        elif astro_result.warnings:
            for w in astro_result.warnings:
                console.print(f"[yellow]{w}[/yellow]")

        return results

    def deploy_via_cli(
        self,
        project_path: str | None = None,
        deployment_id: str | None = None,
        force: bool = False,
    ) -> str:
        """Deploy using the Astro CLI."""
        path = project_path or self._config.project_path or "."

        if not self._astro_cli.check_installed():
            raise DeployError("Astro CLI is not installed")

        console.print("[blue]Deploying DAGs via Astro CLI...[/blue]")
        output = self._astro_cli.deploy_dags(path, deployment_id, force)
        console.print("[green]Deploy successful![/green]")
        return output

    async def deploy_via_api(
        self,
        deployment_id: str,
        project_path: str | None = None,
    ) -> str:
        """Deploy using the Astro Deploy API."""
        path = Path(project_path or self._config.project_path or ".")
        dags_path = path / self._config.dags_path

        console.print("[blue]Creating deploy via API...[/blue]")

        # 1. Create deploy
        deploy_data = await self._deploy_api.create_deploy(
            deployment_id=deployment_id,
            description="Data quality checks deployed by dq-agent",
        )
        deploy_id = deploy_data.get("id", "")
        upload_url = deploy_data.get("dags_upload_url", "")

        if not upload_url:
            raise DeployError("No upload URL returned from deploy API")

        # 2. Upload DAGs
        console.print("[blue]Uploading DAGs...[/blue]")
        await self._deploy_api.upload_dags(deploy_id, upload_url, dags_path)

        # 3. Finalize
        console.print("[blue]Finalizing deploy...[/blue]")
        await self._deploy_api.finalize_deploy(deployment_id, deploy_id)

        console.print("[green]API deploy successful![/green]")
        return deploy_id
