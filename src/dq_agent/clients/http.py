"""Shared async HTTP client with retry and auth support."""

from __future__ import annotations

from typing import Any

import httpx
from tenacity import retry, stop_after_attempt, wait_exponential, retry_if_exception_type

from dq_agent.exceptions import AirflowAPIError


_RETRYABLE_STATUS_CODES = {429, 500, 502, 503, 504}


class RetryableHTTPError(Exception):
    """Raised for HTTP errors that should be retried."""


class AsyncHTTPClient:
    """Async HTTP client with retry logic and Bearer token auth."""

    def __init__(
        self,
        base_url: str,
        token: str | None = None,
        timeout: float = 30.0,
        max_retries: int = 3,
    ) -> None:
        headers: dict[str, str] = {}
        if token:
            headers["Authorization"] = f"Bearer {token}"

        self._client = httpx.AsyncClient(
            base_url=base_url,
            headers=headers,
            timeout=timeout,
        )
        self._max_retries = max_retries

    async def __aenter__(self) -> AsyncHTTPClient:
        return self

    async def __aexit__(self, *args: Any) -> None:
        await self.close()

    async def close(self) -> None:
        await self._client.aclose()

    @retry(
        retry=retry_if_exception_type(RetryableHTTPError),
        stop=stop_after_attempt(3),
        wait=wait_exponential(multiplier=1, min=1, max=10),
        reraise=True,
    )
    async def get(self, path: str, params: dict[str, Any] | None = None) -> Any:
        """GET request with retry on transient errors."""
        response = await self._client.get(path, params=params)
        self._check_response(response)
        return response.json()

    @retry(
        retry=retry_if_exception_type(RetryableHTTPError),
        stop=stop_after_attempt(3),
        wait=wait_exponential(multiplier=1, min=1, max=10),
        reraise=True,
    )
    async def post(self, path: str, json: dict[str, Any] | None = None) -> Any:
        """POST request with retry on transient errors."""
        response = await self._client.post(path, json=json)
        self._check_response(response)
        return response.json()

    @staticmethod
    def _check_response(response: httpx.Response) -> None:
        if response.status_code in _RETRYABLE_STATUS_CODES:
            raise RetryableHTTPError(
                f"HTTP {response.status_code}: {response.text[:200]}"
            )
        if response.status_code >= 400:
            raise AirflowAPIError(
                f"HTTP {response.status_code}: {response.text[:500]}",
                status_code=response.status_code,
            )
