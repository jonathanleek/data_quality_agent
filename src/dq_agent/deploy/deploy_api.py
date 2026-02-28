"""Astro Deploy API client for programmatic deployments."""

from __future__ import annotations

import tarfile
import tempfile
from io import BytesIO
from pathlib import Path
from typing import Any

import httpx

from dq_agent.auth.manager import AuthManager
from dq_agent.clients.http import AsyncHTTPClient
from dq_agent.config import DQConfig
from dq_agent.exceptions import DeployError


class DeployAPIClient:
    """Client for the Astro Deploy API."""

    def __init__(self, config: DQConfig) -> None:
        self._config = config
        self._auth = AuthManager(config.connections)

    async def create_deploy(
        self,
        deployment_id: str,
        description: str = "",
    ) -> dict[str, Any]:
        """Initiate a new deploy via the API."""
        token = self._auth.get_astro_token()

        async with AsyncHTTPClient(
            base_url="https://api.astronomer.io",
            token=token,
        ) as http:
            return await http.post(
                f"/v1beta1/deployments/{deployment_id}/deploys",
                json={
                    "type": "DAGS_ONLY",
                    "description": description or "Data quality checks deployed by dq-agent",
                },
            )

    async def upload_dags(
        self,
        deploy_id: str,
        upload_url: str,
        dags_path: str | Path,
    ) -> None:
        """Upload a tarball of DAGs to the deploy upload URL."""
        dags_dir = Path(dags_path)
        if not dags_dir.is_dir():
            raise DeployError(f"DAGs directory not found: {dags_dir}")

        # Create tarball in memory
        buf = BytesIO()
        with tarfile.open(fileobj=buf, mode="w:gz") as tar:
            for py_file in dags_dir.glob("**/*.py"):
                arcname = py_file.relative_to(dags_dir.parent)
                tar.add(str(py_file), arcname=str(arcname))

        buf.seek(0)

        # Upload to the presigned URL
        async with httpx.AsyncClient(timeout=120) as client:
            response = await client.put(
                upload_url,
                content=buf.read(),
                headers={"Content-Type": "application/gzip"},
            )
            if response.status_code >= 400:
                raise DeployError(
                    f"DAG upload failed (HTTP {response.status_code}): {response.text[:500]}"
                )

    async def finalize_deploy(
        self,
        deployment_id: str,
        deploy_id: str,
    ) -> dict[str, Any]:
        """Finalize a deploy after upload."""
        token = self._auth.get_astro_token()

        async with AsyncHTTPClient(
            base_url="https://api.astronomer.io",
            token=token,
        ) as http:
            return await http.post(
                f"/v1beta1/deployments/{deployment_id}/deploys/{deploy_id}/finalize",
                json={},
            )
