"""Pre-deploy validation for DAG files."""

from __future__ import annotations

import ast
import subprocess
from pathlib import Path

from dq_agent.models import ValidationResult


class DeployValidator:
    """Validates DAG files before deployment."""

    def validate_syntax(self, file_path: str | Path) -> ValidationResult:
        """Validate that a Python file can be parsed by ast."""
        path = Path(file_path)
        result = ValidationResult(file_path=str(path))

        if not path.exists():
            result.is_valid = False
            result.parse_errors.append(f"File not found: {path}")
            return result

        try:
            source = path.read_text()
            ast.parse(source, filename=str(path))
        except SyntaxError as e:
            result.is_valid = False
            result.parse_errors.append(f"Line {e.lineno}: {e.msg}")

        return result

    def validate_directory(self, dags_path: str | Path) -> list[ValidationResult]:
        """Validate all Python files in a directory."""
        dags_dir = Path(dags_path)
        results: list[ValidationResult] = []

        if not dags_dir.is_dir():
            results.append(ValidationResult(
                file_path=str(dags_dir),
                is_valid=False,
                parse_errors=[f"Directory not found: {dags_dir}"],
            ))
            return results

        for py_file in sorted(dags_dir.glob("**/*.py")):
            if py_file.name.startswith("__"):
                continue
            results.append(self.validate_syntax(py_file))

        return results

    def validate_with_astro(self, project_path: str | Path) -> ValidationResult:
        """Run `astro dev parse` for full Airflow-level validation.

        Requires the Astro CLI to be installed.
        """
        result = ValidationResult(file_path=str(project_path))

        try:
            proc = subprocess.run(
                ["astro", "dev", "parse"],
                cwd=str(project_path),
                capture_output=True,
                text=True,
                timeout=120,
            )

            if proc.returncode != 0:
                result.is_valid = False
                if proc.stderr:
                    result.parse_errors.append(proc.stderr.strip())
                if proc.stdout:
                    result.warnings.append(proc.stdout.strip())
            else:
                if proc.stdout:
                    result.warnings.append(proc.stdout.strip())

        except FileNotFoundError:
            result.warnings.append(
                "Astro CLI not found — skipping `astro dev parse` validation. "
                "Install with: brew install astro"
            )
        except subprocess.TimeoutExpired:
            result.is_valid = False
            result.parse_errors.append("astro dev parse timed out after 120 seconds")

        return result
