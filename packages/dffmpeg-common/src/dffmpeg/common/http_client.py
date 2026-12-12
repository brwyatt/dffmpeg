import logging
from contextlib import asynccontextmanager
from typing import Any, AsyncIterator, Callable, Dict, Optional

import httpx2

from dffmpeg.common.auth.request_signer import RequestSigner

logger = logging.getLogger(__name__)


class AuthenticatedAsyncClient:
    """
    Async HTTP client that handles HMAC request signing.
    """

    def __init__(
        self,
        base_url: str,
        client_id: str,
        hmac_key: str,
        http_client_cls: Callable[..., httpx2.AsyncClient] = httpx2.AsyncClient,
    ):
        self.client_id = client_id
        self.signer = RequestSigner(hmac_key)
        self._client = http_client_cls(base_url=base_url)
        self.is_closed = False

    async def request(self, method: str, url: str, json: Optional[Dict[str, Any]] = None, **kwargs) -> httpx2.Response:
        """
        Sends a signed HTTP request.

        Args:
            method (str): HTTP method.
            url (str): Request URL/path.
            json (Optional[Dict]): JSON body.
            **kwargs: Additional arguments for httpx2.request.

        Returns:
            httpx2.Response: The response.
        """
        headers, content = self.signer.sign_request(self.client_id, method, url, json)

        # Merge headers if provided in kwargs
        request_headers = kwargs.pop("headers", {})
        request_headers.update(headers)

        if json is not None:
            request_headers["Content-Type"] = "application/json"

        return await self._client.request(method, url, headers=request_headers, content=content, **kwargs)

    async def get(self, url: str, **kwargs) -> httpx2.Response:
        """Sends a GET request."""
        return await self.request("GET", url, **kwargs)

    async def post(self, url: str, json: Optional[Dict[str, Any]] = None, **kwargs) -> httpx2.Response:
        """Sends a POST request."""
        return await self.request("POST", url, json=json, **kwargs)

    @asynccontextmanager
    async def stream(self, method: str, url: str, **kwargs) -> AsyncIterator[httpx2.Response]:
        """
        An async context manager that makes a signed, streaming HTTP request.
        """
        headers = kwargs.pop("headers", {})

        # Strip query parameters (if any) to get the correct path for HMAC signing
        signing_path = url.split("?")[0]

        timestamp, signature = self.signer.sign(method.upper(), signing_path)
        headers.update(
            {
                "x-dffmpeg-client-id": self.client_id,
                "x-dffmpeg-timestamp": str(timestamp),
                "x-dffmpeg-signature": signature,
            }
        )

        async with self._client.stream(method.upper(), url, headers=headers, **kwargs) as response:
            yield response

    async def post_binary(self, url: str, content: bytes, **kwargs) -> httpx2.Response:
        """
        Sends a signed POST request with raw binary content.
        """
        headers = kwargs.pop("headers", {})

        # Strip query parameters (if any) to get the correct path for HMAC signing
        signing_path = url.split("?")[0]

        timestamp, signature = self.signer.sign("POST", signing_path, payload=content)
        headers.update(
            {
                "x-dffmpeg-client-id": self.client_id,
                "x-dffmpeg-timestamp": str(timestamp),
                "x-dffmpeg-signature": signature,
                "Content-Type": "application/octet-stream",
            }
        )
        return await self._client.post(url, content=content, headers=headers, **kwargs)

    async def aclose(self):
        """Closes the underlying client."""
        await self._client.aclose()
        self.is_closed = True
