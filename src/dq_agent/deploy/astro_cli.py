"""Wrapper for the Astro CLI deploy commands."""

from __future__ import annotations

import subprocess
from pathlib import Path

from dq_agent.exceptions import DeployError


class AstroCLI:
    """Wraps `astro deploy` commands."""

    def deploy_dags(
        self,
        project_path: str | Path,
        deployment_id: str | None = None,
        force: bool = False,
    ) -> str:
        """Deploy DAGs using `astro deploy --dags`.

        Returns the command output on success.
        """
        cmd = ["astro", "deploy", "--dags"]

        if deployment_id:
            cmd.extend(["--deployment-id", deployment_id])
        if force:
            cmd.append("--force")

        try:
            proc = subprocess.run(
                cmd,
                cwd=str(project_path),
                capture_output=True,
                text=True,
                timeout=300,
            )
        except FileNotFoundError:
            raise DeployError(
                "Astro CLI not found. Install with: brew install astro"
            )
        except subprocess.TimeoutExpired:
            raise DeployError("astro deploy timed out after 300 seconds")

        if proc.returncode != 0:
            raise DeployError(
                f"astro deploy failed (exit {proc.returncode}):\n{proc.stderr}"
            )

        return proc.stdout

    def check_installed(self) -> bool:
        """Check if the Astro CLI is installed and accessible."""
        try:
            proc = subprocess.run(
                ["astro", "version"],
                capture_output=True,
                text=True,
                timeout=10,
            )
            return proc.returncode == 0
        except (FileNotFoundError, subprocess.TimeoutExpired):
            return False
