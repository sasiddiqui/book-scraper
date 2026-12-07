"""HTTP client shared by the scrapers.

Default is an honest non-browser client (curl User-Agent, HTTP/2). Shopify's
bot check returns 403 to clients that claim to be a browser but never run its
JavaScript, and rate limits Python's own TLS fingerprint with 429. A curl-like
client gets neither.

Cloudflare-fronted stores reject non-browser clients outright; those set
`impersonate = "safari"` on the scraper.
"""

from curl_cffi import requests as curl_requests
from curl_cffi.requests import AsyncSession
from curl_cffi.requests.exceptions import Timeout

USER_AGENT = "curl/8.7.1"

# Identity headers come from the client mode. Mixing in another browser's
# values makes the request inconsistent and gets it flagged.
_IDENTITY_HEADERS = {
    "user-agent",
    "accept-language",
    "accept-encoding",
    "connection",
    "upgrade-insecure-requests",
    "cache-control",
    "dnt",
    "sec-gpc",
}


def _headers(headers, impersonate):
    cleaned = {
        key: value
        for key, value in (headers or {}).items()
        if key.lower() not in _IDENTITY_HEADERS and not key.lower().startswith("sec-")
    }
    if not impersonate:
        cleaned["User-Agent"] = USER_AGENT
        cleaned.setdefault("Accept", "*/*")
    return cleaned


def get(url, headers=None, impersonate=None, **kwargs):
    return curl_requests.get(
        url,
        headers=_headers(headers, impersonate),
        impersonate=impersonate,
        **kwargs,
    )


class _Body:
    def __init__(self, data: bytes):
        self._data = data

    async def read(self) -> bytes:
        return self._data


class _Response:
    def __init__(self, response):
        self.status = response.status_code
        self.headers = response.headers
        self.content = _Body(response.content)
        self._response = response

    async def text(self) -> str:
        return self._response.text

    async def json(self):
        return self._response.json()


class _Request:
    def __init__(self, session: AsyncSession, url, kwargs):
        self._session = session
        self._url = url
        self._kwargs = kwargs

    async def __aenter__(self) -> _Response:
        response = await self._session.get(self._url, **self._kwargs)
        return _Response(response)

    async def __aexit__(self, *_exc):
        return False


class Session:
    """Drop-in for the subset of aiohttp.ClientSession the scrapers use."""

    def __init__(self, impersonate=None):
        self._impersonate = impersonate

    async def __aenter__(self):
        self._session = AsyncSession(impersonate=self._impersonate)
        return self

    async def __aexit__(self, *_exc):
        await self._session.close()
        return False

    def get(self, url, headers=None, **kwargs) -> _Request:
        return _Request(
            self._session,
            url,
            {"headers": _headers(headers, self._impersonate), **kwargs},
        )


__all__ = ["Session", "Timeout", "get"]
