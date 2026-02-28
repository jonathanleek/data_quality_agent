"""Track B: DAG code injection orchestrator.

Ties code_gen + ast_injector together to inject data quality checks
directly into DAG source files.
"""

from __future__ import annotations

import ast
from pathlib import Path

from rich.console import Console

from dq_agent.config import DQConfig
from dq_agent.exceptions import InjectionError
from dq_agent.injection.ast_injector import ASTInjector
from dq_agent.injection.code_gen import CheckCodeGenerator
from dq_agent.models import (
    ApplyResult,
    CheckArtifact,
    DAGProfile,
    FailureBehavior,
    NormSet,
    ValidationResult,
    WarehouseType,
)

console = Console()


class TrackBInjector:
    """Injects data quality check tasks directly into DAG files."""

    def __init__(self, config: DQConfig) -> None:
        self._config = config
        self._code_gen = CheckCodeGenerator()
        self._injector = ASTInjector()

    def generate_checks(
        self,
        dataset: str,
        norms: NormSet,
        config: DQConfig,
        upstream_task_id: str = "",
        conn_id: str | None = None,
        warehouse_type: WarehouseType = WarehouseType.SNOWFLAKE,
    ) -> list[CheckArtifact]:
        """Generate check artifacts for a dataset."""
        ds_config = config.get_dataset_config(dataset)
        failure_behavior = FailureBehavior(ds_config.failure_behavior)

        return self._code_gen.generate(
            dataset=dataset,
            norms=norms,
            upstream_task_id=upstream_task_id,
            conn_id=conn_id,
            failure_behavior=failure_behavior,
            enabled_checks=ds_config.enabled_checks,
            warehouse_type=warehouse_type,
        )

    def generate_all_checks(
        self,
        profiles: list[DAGProfile],
        norms: dict[str, NormSet],
    ) -> dict[str, list[CheckArtifact]]:
        """Generate checks for all datasets across all DAG profiles.

        Returns a mapping of DAG file path to list of check artifacts.
        """
        artifacts_by_file: dict[str, list[CheckArtifact]] = {}

        for profile in profiles:
            if not profile.file_path:
                continue

            file_artifacts: list[CheckArtifact] = []

            for dataset in profile.datasets:
                ds_norms = norms.get(dataset.fully_qualified_name)
                if not ds_norms:
                    continue

                # Find the upstream task(s) that write to this dataset
                upstream_task_id = dataset.source_task_ids[0] if dataset.source_task_ids else ""
                if not upstream_task_id:
                    console.print(
                        f"[yellow]Skipping {dataset.fully_qualified_name}: "
                        f"no source task found[/yellow]"
                    )
                    continue

                # Find conn_id from the source task
                conn_id = None
                for task in profile.tasks:
                    if task.task_id == upstream_task_id:
                        conn_id = task.conn_id
                        break

                checks = self.generate_checks(
                    dataset=dataset.fully_qualified_name,
                    norms=ds_norms,
                    config=self._config,
                    upstream_task_id=upstream_task_id,
                    conn_id=conn_id,
                    warehouse_type=dataset.warehouse_type,
                )
                file_artifacts.extend(checks)

            if file_artifacts:
                artifacts_by_file[profile.file_path] = file_artifacts

        return artifacts_by_file

    def apply(
        self,
        artifacts_by_file: dict[str, list[CheckArtifact]],
        dry_run: bool = True,
    ) -> list[ApplyResult]:
        """Apply check artifacts to DAG files.

        If dry_run=True, returns diffs without modifying files.
        """
        results: list[ApplyResult] = []

        for file_path, artifacts in artifacts_by_file.items():
            try:
                result = self._apply_to_file(file_path, artifacts, dry_run)
                results.append(result)
            except Exception as e:
                results.append(ApplyResult(
                    dag_id=Path(file_path).stem,
                    file_path=file_path,
                    success=False,
                    errors=[str(e)],
                    dry_run=dry_run,
                ))

        return results

    def _apply_to_file(
        self,
        file_path: str,
        artifacts: list[CheckArtifact],
        dry_run: bool,
    ) -> ApplyResult:
        """Apply artifacts to a single DAG file."""
        injection_result = self._injector.inject(file_path, artifacts)

        if not dry_run:
            Path(file_path).write_text(injection_result.modified_source)

        return ApplyResult(
            dag_id=Path(file_path).stem,
            file_path=file_path,
            checks_applied=artifacts,
            diff=injection_result.diff,
            success=True,
            dry_run=dry_run,
        )

    def validate(self, project_path: str) -> list[ValidationResult]:
        """Validate all DAG files in the project can be parsed."""
        results: list[ValidationResult] = []
        dags_dir = Path(project_path) / self._config.dags_path

        if not dags_dir.is_dir():
            return results

        for py_file in sorted(dags_dir.glob("**/*.py")):
            if py_file.name.startswith("__"):
                continue

            result = ValidationResult(file_path=str(py_file))
            try:
                source = py_file.read_text()
                ast.parse(source)
            except SyntaxError as e:
                result.is_valid = False
                result.parse_errors.append(str(e))

            results.append(result)

        return results
