"""
shorteners.py — Async URL shortener client for VPLinks (vplink.in) and AroLinks (arolinks.com).

Generates shortened URLs from BOTH providers for every channel link so users
always receive 2 working shortener buttons (VPLinks + AroLinks) inside the bot.
"""

from __future__ import annotations

import asyncio
import logging
from typing import Optional

import httpx

logger = logging.getLogger(__name__)

DEFAULT_VPLINK_API_URL = "https://vplink.in/api"
DEFAULT_AROLINK_API_URL = "https://arolinks.com/api"


class ShortenerError(RuntimeError):
    """Raised when a URL shortener API returns an error."""


class LinkShortenerClient:
    """Async client managing VPLinks and AroLinks URL shortening."""

    def __init__(
        self,
        vplink_token: str = "",
        arolink_token: str = "",
        vplink_api_url: str = DEFAULT_VPLINK_API_URL,
        arolink_api_url: str = DEFAULT_AROLINK_API_URL,
    ) -> None:
        self._vplink_token = (vplink_token or "").strip()
        self._arolink_token = (arolink_token or "").strip()
        self._vplink_api_url = (vplink_api_url or DEFAULT_VPLINK_API_URL).strip()
        self._arolink_api_url = (arolink_api_url or DEFAULT_AROLINK_API_URL).strip()
        self._client: Optional[httpx.AsyncClient] = None

    @property
    def vplink_configured(self) -> bool:
        return bool(self._vplink_token)

    @property
    def arolink_configured(self) -> bool:
        return bool(self._arolink_token)

    def _sanitize(self, text: str) -> str:
        out = str(text or "")
        for tok in (self._vplink_token, self._arolink_token):
            if tok:
                out = out.replace(tok, "<REDACTED>")
        return out

    def _get_client(self) -> httpx.AsyncClient:
        if self._client is None or self._client.is_closed:
            self._client = httpx.AsyncClient(
                timeout=httpx.Timeout(20.0, connect=10.0),
                follow_redirects=True,
                limits=httpx.Limits(max_connections=32, max_keepalive_connections=16),
                headers={"User-Agent": "Mozilla/5.0 (compatible; ChannelLinkBot/2.0)"},
            )
        return self._client

    async def close(self) -> None:
        if self._client is not None and not self._client.is_closed:
            try:
                await self._client.aclose()
            except Exception:
                pass
        self._client = None

    async def _shorten_one(
        self,
        provider_name: str,
        api_url: str,
        api_token: str,
        destination_url: str,
        alias: Optional[str] = None,
    ) -> str:
        """Call a GET-based shortener API (JSON first, plain-text fallback) with 1 retry."""
        if not api_token:
            raise ShortenerError(f"{provider_name} API token is not configured.")

        clean_dest = (destination_url or "").strip()
        if not clean_dest:
            raise ShortenerError("Destination URL is empty.")

        params: dict[str, str] = {"api": api_token, "url": clean_dest}
        if alias:
            params["alias"] = alias.strip()

        client = self._get_client()
        last_err = "Unknown error"

        for attempt in range(2):
            try:
                resp = await client.get(api_url, params=params)
                if resp.status_code == 200:
                    body = resp.text.strip()
                    # Prefer JSON response: {"status":"success","shortenedUrl":"https://..."}
                    try:
                        data = resp.json()
                        if isinstance(data, dict):
                            status = str(data.get("status") or "").lower()
                            short_url = str(data.get("shortenedUrl") or "").strip().strip('"').strip("'")
                            if status == "success" and short_url.startswith(("http://", "https://")):
                                return short_url
                            msg = str(data.get("message") or data)
                            last_err = f"{provider_name} returned status={status!r}: {msg}"
                    except Exception:
                        # Fallback if response was plain text URL
                        plain = body.strip('"').strip("'")
                        if plain.startswith(("http://", "https://")):
                            return plain
                        last_err = f"{provider_name} non-JSON response: {body[:120]}"
                else:
                    last_err = f"{provider_name} HTTP {resp.status_code}"

                # Second attempt fallback: try &format=text
                if attempt == 0:
                    text_params = dict(params)
                    text_params["format"] = "text"
                    resp_txt = await client.get(api_url, params=text_params)
                    if resp_txt.status_code == 200:
                        plain = resp_txt.text.strip().strip('"').strip("'")
                        if plain.startswith(("http://", "https://")):
                            return plain
                    await asyncio.sleep(0.8)
            except Exception as exc:
                last_err = self._sanitize(f"{provider_name} network error: {exc}")
                if attempt == 0:
                    await asyncio.sleep(0.8)

        raise ShortenerError(self._sanitize(last_err))

    async def shorten_vplink(self, destination_url: str, alias: Optional[str] = None) -> str:
        return await self._shorten_one(
            "VPLinks", self._vplink_api_url, self._vplink_token, destination_url, alias=alias
        )

    async def shorten_arolink(self, destination_url: str, alias: Optional[str] = None) -> str:
        return await self._shorten_one(
            "AroLinks", self._arolink_api_url, self._arolink_token, destination_url, alias=alias
        )

    async def shorten_both(self, destination_url: str) -> tuple[str, str]:
        """
        Shorten `destination_url` concurrently on BOTH VPLinks and AroLinks.
        Returns `(vplink_url, arolink_url)` — empty string for either if it fails.
        """
        vp_task = self.shorten_vplink(destination_url) if self.vplink_configured else _empty_str()
        ar_task = self.shorten_arolink(destination_url) if self.arolink_configured else _empty_str()
        vp_res, ar_res = await asyncio.gather(vp_task, ar_task, return_exceptions=True)

        vp_url = ""
        ar_url = ""
        if isinstance(vp_res, Exception):
            logger.warning("VPLinks shorten failed for %s: %s", destination_url, self._sanitize(str(vp_res)))
        elif isinstance(vp_res, str):
            vp_url = vp_res.strip()

        if isinstance(ar_res, Exception):
            logger.warning("AroLinks shorten failed for %s: %s", destination_url, self._sanitize(str(ar_res)))
        elif isinstance(ar_res, str):
            ar_url = ar_res.strip()

        return vp_url, ar_url


async def _empty_str() -> str:
    return ""
