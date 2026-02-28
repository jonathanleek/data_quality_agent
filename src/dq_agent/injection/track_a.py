"""Track A: Astro Observe monitor creation via API.

Creates data quality monitors in Astro Observe without modifying DAG code.
Lowest-risk approach — all changes are API-driven and reversible.
"""

from __future__ import annotations

from typing import Any

from rich.console import Console

from dq_agent.auth.manager import AuthManager
from dq_agent.clients.http import AsyncHTTPClient
from dq_agent.config import DQConfig
from dq_agent.models import (
    ApplyResult,
    CheckArtifact,
    CheckType,
    NormSet,
    ValidationResult,
)

console = Console()


class TrackAInjector:
    """Creates Astro Observe monitors via the API."""

    def __init__(self, config: DQConfig) -> None:
        self._config = config
        self._auth = AuthManager(config.connections)

    def generate_checks(
        self,
        dataset: str,
        norms: NormSet,
        config: DQConfig,
    ) -> list[CheckArtifact]:
        """Generate monitor configurations for Astro Observe."""
        checks: list[CheckArtifact] = []
        ds_config = config.get_dataset_config(dataset)
        enabled = set(ds_config.enabled_checks)

        if "row_count" in enabled and norms.row_count:
            checks.append(CheckArtifact(
                check_type=CheckType.ROW_COUNT,
                task_id=f"observe_row_count_{dataset}",
                target_dataset=dataset,
                upstream_task_id="",
                operator_class="ObserveMonitor",
                operator_kwargs={
                    "metric": "row_count",
                    "min_threshold": norms.row_count.min_threshold,
                    "max_threshold": norms.row_count.max_threshold,
                },
            ))

        if "freshness" in enabled and norms.freshness:
            checks.append(CheckArtifact(
                check_type=CheckType.FRESHNESS,
                task_id=f"observe_freshness_{dataset}",
                target_dataset=dataset,
                upstream_task_id="",
                operator_class="ObserveMonitor",
                operator_kwargs={
                    "metric": "freshness",
                    "max_threshold_seconds": int(norms.freshness.max_threshold_seconds),
                },
            ))

        return checks

    async def apply(
        self,
        artifacts: list[CheckArtifact],
        dry_run: bool = True,
    ) -> ApplyResult:
        """Create monitors in Astro Observe via API."""
        if dry_run:
            return ApplyResult(
                dag_id="observe",
                file_path="(API-only — no file changes)",
                checks_applied=artifacts,
                diff=self._format_dry_run(artifacts),
                success=True,
                dry_run=True,
            )

        try:
            token = self._auth.get_astro_token()
        except Exception as e:
            return ApplyResult(
                dag_id="observe",
                file_path="(API-only)",
                success=False,
                errors=[str(e)],
                dry_run=False,
            )

        errors: list[str] = []
        applied: list[CheckArtifact] = []

        async with AsyncHTTPClient(
            base_url="https://api.astronomer.io",
            token=token,
        ) as http:
            for artifact in artifacts:
                try:
                    await self._create_monitor(http, artifact)
                    applied.append(artifact)
                except Exception as e:
                    errors.append(f"Failed to create monitor {artifact.task_id}: {e}")

        return ApplyResult(
            dag_id="observe",
            file_path="(API-only — no file changes)",
            checks_applied=applied,
            success=len(errors) == 0,
            errors=errors,
            dry_run=False,
        )

    async def _create_monitor(
        self,
        http: AsyncHTTPClient,
        artifact: CheckArtifact,
    ) -> dict[str, Any]:
        """Create a single monitor via the Observe API."""
        payload = {
            "name": artifact.task_id,
            "asset_name": artifact.target_dataset,
            "metric": artifact.operator_kwargs.get("metric", ""),
            "thresholds": {
                k: v for k, v in artifact.operator_kwargs.items()
                if k != "metric"
            },
        }
        return await http.post("/v1alpha1/monitors", json=payload)

    @staticmethod
    def _format_dry_run(artifacts: list[CheckArtifact]) -> str:
        """Format dry-run output showing what monitors would be created."""
        lines = ["Astro Observe Monitors (dry-run):", ""]
        for artifact in artifacts:
            lines.append(f"  Monitor: {artifact.task_id}")
            lines.append(f"  Dataset: {artifact.target_dataset}")
            lines.append(f"  Type: {artifact.check_type.value}")
            for k, v in artifact.operator_kwargs.items():
                lines.append(f"    {k}: {v}")
            lines.append("")
        return "\n".join(lines)

    def validate(self, project_path: str) -> ValidationResult:
        """No-op for Track A — no files to validate."""
        return ValidationResult(file_path="(API-only)", is_valid=True)
