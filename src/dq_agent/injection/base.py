"""Injector protocol and shared types for check injection."""

from __future__ import annotations

from typing import Protocol, runtime_checkable

from dq_agent.config import DQConfig
from dq_agent.models import ApplyResult, CheckArtifact, NormSet, ValidationResult


@runtime_checkable
class Injector(Protocol):
    """Protocol for check injection backends."""

    def generate_checks(
        self,
        dataset: str,
        norms: NormSet,
        config: DQConfig,
    ) -> list[CheckArtifact]:
        """Generate check artifacts for a dataset based on its computed norms."""
        ...

    def apply(
        self,
        artifacts: list[CheckArtifact],
        project_path: str,
        dry_run: bool = True,
    ) -> ApplyResult:
        """Apply check artifacts to the project. Dry-run returns diffs only."""
        ...

    def validate(
        self,
        project_path: str,
    ) -> ValidationResult:
        """Validate the project after injection."""
        ...
