"""Credential resolution for the Data Quality Agent."""

from __future__ import annotations

import os

from dq_agent.config import ConnectionConfig
from dq_agent.exceptions import AuthError


class AuthManager:
    """Resolves credentials from environment variables."""

    def __init__(self, connections: ConnectionConfig) -> None:
        self._connections = connections

    def get_airflow_token(self) -> str:
        """Resolve the Airflow API token from environment."""
        return self._resolve_env(self._connections.airflow_api_token_env, "Airflow API")

    def get_astro_token(self) -> str:
        """Resolve the Astro API token from environment."""
        return self._resolve_env(self._connections.astro_api_token_env, "Astro API")

    def get_openlineage_token(self) -> str | None:
        """Resolve the OpenLineage token, returning None if not set."""
        env_var = self._connections.openlineage_token_env
        return os.environ.get(env_var)

    def get_airflow_api_url(self) -> str:
        """Get the Airflow API base URL."""
        url = self._connections.airflow_api_url
        if not url:
            raise AuthError("airflow_api_url is not configured")
        return url.rstrip("/")

    def get_openlineage_url(self) -> str | None:
        """Get the OpenLineage API URL."""
        return self._connections.openlineage_url

    @staticmethod
    def _resolve_env(env_var_name: str, service_name: str) -> str:
        value = os.environ.get(env_var_name)
        if not value:
            raise AuthError(
                f"{service_name} token not found. "
                f"Set the {env_var_name} environment variable."
            )
        return value
