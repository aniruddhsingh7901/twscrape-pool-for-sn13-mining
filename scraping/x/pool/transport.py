"""curl_cffi transport swap (feature-flagged, opt-in via TWSCRAPE_USE_CURL_CFFI=1).

twscrape defaults to httpx.AsyncClient which leaks a stable JA3 fingerprint that
X's anti-bot stack flags as "non-browser" regardless of cookie / xclid quality.
curl_cffi impersonates Chrome's full TLS + HTTP/2 frame-order + cipher-suite
stack, so at the transport layer we look identical to Chrome.

This module patches twscrape.Account.make_client() to return an
`_HttpxLikeSession` — a thin wrapper around curl_cffi.AsyncSession that exposes
the subset of httpx.AsyncClient's API that twscrape's QueueClient / Ctx calls.

API surface we need to mirror (from reading twscrape/queue_client.py):
    client.request(method, url, params=..., headers=...)        -> Response
    client.aclose()                                             -> None
    Response.status_code                                         -> int
    Response.headers                                             -> dict-like
    Response.json()                                              -> parsed obj
    Response.text                                                -> str
    Response.content                                             -> bytes
    Response.raise_for_status()                                  -> raises HTTPStatusError
    Response.request.method / .url                               -> for dump_rep

Switch ON by setting TWSCRAPE_USE_CURL_CFFI=1 in env (or via config).
Switch OFF by unsetting; twscrape falls back to stock httpx.
"""

from __future__ import annotations

from typing import Any

from .config import settings
from .metrics import log


def _try_install() -> bool:
    """Monkey-patch twscrape.Account.make_client to use curl_cffi.

    Returns True if patch applied (or already applied); False if curl_cffi
    unavailable or use_curl_cffi disabled.
    """
    if not settings.use_curl_cffi:
        return False
    try:
        from curl_cffi import AsyncSession  # noqa: F401
    except ImportError:
        log.warning("TWSCRAPE_USE_CURL_CFFI=1 but curl_cffi not installed — falling back to httpx")
        return False

    from twscrape.account import Account, TOKEN  # noqa: E402

    if getattr(Account, "_curl_cffi_patched", False):
        return True

    _original_make_client = Account.make_client

    def _make_client_curl_cffi(self, proxy: str | None = None):
        # resolve proxy (same order as twscrape): arg > env TWS_PROXY > stored
        import os
        proxies = [proxy, os.getenv("TWS_PROXY"), self.proxy]
        proxies = [x for x in proxies if x is not None]
        chosen_proxy = proxies[0] if proxies else None

        return _HttpxLikeSession(
            cookies=dict(self.cookies),
            headers=_base_headers(self.cookies, self.headers, self.user_agent),
            proxy=chosen_proxy,
            impersonate=settings.curl_cffi_impersonate,
        )

    Account.make_client = _make_client_curl_cffi
    Account._curl_cffi_patched = True
    log.info(f"curl_cffi transport installed (impersonate={settings.curl_cffi_impersonate})")
    return True


def _base_headers(cookies: dict, stored_headers: dict, user_agent: str) -> dict:
    """Build the header set twscrape's Account.make_client normally produces."""
    from twscrape.account import TOKEN
    h = dict(stored_headers or {})
    h.setdefault("user-agent", user_agent)
    h.setdefault("content-type", "application/json")
    h.setdefault("authorization", TOKEN)
    h.setdefault("x-twitter-active-user", "yes")
    h.setdefault("x-twitter-client-language", "en")
    if "ct0" in cookies:
        h["x-csrf-token"] = cookies["ct0"]
    return h


class _HttpxLikeSession:
    """Thin wrapper over curl_cffi.AsyncSession exposing the httpx subset that
    twscrape's QueueClient/Ctx expects. Eagerly constructs the curl_cffi
    session; one session per account (same as httpx's per-account client)."""

    def __init__(self, *, cookies: dict, headers: dict,
                 proxy: str | None, impersonate: str):
        from curl_cffi import AsyncSession
        # curl_cffi accepts proxy as string OR {scheme: url} dict; use dict form
        # to ensure HTTPS goes through the same proxy.
        proxies = ({"http": proxy, "https": proxy} if proxy else None)
        self._session = AsyncSession(
            impersonate=impersonate,
            proxies=proxies,
            headers=headers,
            default_headers=False,  # don't add curl_cffi's own defaults on top
            timeout=60,
            allow_redirects=True,
        )
        # mirror httpx client-level cookies/headers attrs (twscrape reads them)
        self._cookies = dict(cookies)
        self._session.cookies.update(cookies)
        # keep a handle for the headers attr so twscrape-side code can patch them
        self._headers = dict(headers)

    @property
    def cookies(self):
        # twscrape only reads .cookies["ct0"] — return a dict-like
        return self._session.cookies

    @property
    def headers(self):
        return self._headers

    async def request(self, method: str, url: str, params=None, headers=None, **kwargs):
        merged_headers = {**self._headers, **(headers or {})}
        resp = await self._session.request(
            method.upper(), url,
            params=params, headers=merged_headers, **kwargs,
        )
        return _WrappedResponse(resp, method=method, url=url)

    async def aclose(self):
        await self._session.close()

    # alias for symmetry; twscrape uses aclose but this is defensive
    async def close(self):
        await self._session.close()


class _WrappedResponse:
    """Adapt curl_cffi.Response to httpx.Response's read API."""

    def __init__(self, resp: Any, *, method: str, url: str):
        self._r = resp
        # twscrape's dump_rep() reads rep.request.method and rep.request.url
        self.request = _FakeRequest(method=method, url=url)

    @property
    def status_code(self) -> int:
        return int(self._r.status_code)

    @property
    def headers(self):
        # curl_cffi returns a case-insensitive dict via .headers; fine as-is
        return self._r.headers

    @property
    def text(self) -> str:
        return self._r.text

    @property
    def content(self) -> bytes:
        return self._r.content

    def json(self):
        # curl_cffi's .json() is sync; httpx's too — no change needed
        return self._r.json()

    def raise_for_status(self):
        return self._r.raise_for_status()


class _FakeRequest:
    def __init__(self, *, method: str, url: str):
        self.method = method.upper()
        self.url = url
        self.headers = {}  # twscrape's dump_rep reads .headers too; keep empty

    def __repr__(self):
        return f"<Request {self.method} {self.url}>"


# Install at import time if config says so
_try_install()
