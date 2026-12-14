"""
payments.py — Telegram Stars (XTR) payment wallet client for Channel Link Provider Bot.

All payments are collected natively via Telegram Stars (currency="XTR") using a
dedicated Telegram Wallet Bot (e.g. @Stars_wallet1_bot) so 100% of collected Stars
are stored directly in the wallet bot's Telegram Stars balance.

Uses httpx.AsyncClient directly against the Telegram Bot HTTP API so every Stars
endpoint (createInvoiceLink, answerPreCheckoutQuery, getStarTransactions,
getMyStarBalance, refundStarPayment, getUpdates) works consistently across all
python-telegram-bot versions.
"""

from __future__ import annotations

import logging
import secrets
import time
from typing import Any, Optional

import httpx

logger = logging.getLogger(__name__)

TELEGRAM_API_BASE = "https://api.telegram.org"
STARS_CURRENCY = "XTR"
STARS_PAYLOAD_PREFIX = "stars:"


class StarsAPIError(RuntimeError):
    """Raised when the Telegram Bot API returns an error for a Stars request."""

    def __init__(
        self,
        method: str,
        description: str,
        error_code: Optional[int] = None,
        status_code: Optional[int] = None,
    ) -> None:
        self.method = method
        self.description = description
        self.error_code = error_code
        self.status_code = status_code
        super().__init__(
            f"Telegram Stars API error on {method} "
            f"(code={error_code or status_code}): {description}"
        )


def normalize_stars_amount(amount: float | int) -> int:
    """
    Telegram Stars (XTR) require whole positive integers (no fractional Stars).
    Returns 0 for free/non-positive prices and at least 1 for paid channels.
    """
    val = float(amount or 0)
    if val <= 0:
        return 0
    return max(1, int(round(val)))


def make_order_id(channel_id: int) -> str:
    """
    Generate a compact, unique order reference ID (<= 32 chars) suitable for both
    Telegram invoice_payload (<= 128 bytes) and inline callback_data (<= 64 bytes).
    """
    return f"st_{int(channel_id)}_{int(time.time())}_{secrets.token_hex(3)}"


def build_invoice_payload(order_id: str) -> str:
    """Build the Telegram invoice_payload string bound to a DB order_id."""
    raw = str(order_id or "").strip()
    if raw.startswith(STARS_PAYLOAD_PREFIX):
        payload = raw
    else:
        payload = f"{STARS_PAYLOAD_PREFIX}{raw}"
    return payload[:128]


def extract_order_id_from_payload(payload: str) -> str:
    """Extract our DB order_id from an invoice_payload string."""
    raw = str(payload or "").strip()
    if raw.startswith(STARS_PAYLOAD_PREFIX):
        return raw[len(STARS_PAYLOAD_PREFIX):].strip()
    return raw


def parse_incoming_star_transaction(tx: dict[str, Any]) -> Optional[dict[str, Any]]:
    """
    Normalize a raw Telegram StarTransaction dict into a flat incoming-payment dict.
    Returns None for outgoing transactions (refunds / withdrawals) or non-user sources.
    """
    if not isinstance(tx, dict):
        return None
    if tx.get("receiver"):
        return None
    source = tx.get("source")
    if not isinstance(source, dict) or source.get("type") != "user":
        return None

    charge_id = str(tx.get("id") or "").strip()
    invoice_payload = str(source.get("invoice_payload") or "").strip()
    order_id = extract_order_id_from_payload(invoice_payload)
    user = source.get("user") if isinstance(source.get("user"), dict) else {}

    return {
        "charge_id": charge_id,
        "order_id": order_id,
        "invoice_payload": invoice_payload,
        "amount": int(tx.get("amount") or 0),
        "nanostar_amount": int(tx.get("nanostar_amount") or 0),
        "date": int(tx.get("date") or 0),
        "user_id": user.get("id"),
        "username": user.get("username") or "",
        "first_name": user.get("first_name") or "",
        "transaction_type": str(source.get("transaction_type") or "invoice_payment"),
    }


class StarsWalletClient:
    """
    Async client for the dedicated Telegram Stars Wallet Bot (e.g. @Stars_wallet1_bot).

    Because Telegram credits Stars to whichever bot issues the invoice, all
    createInvoiceLink / answerPreCheckoutQuery / getStarTransactions / getMyStarBalance
    calls run through this wallet bot token.
    """

    def __init__(self, bot_token: str, default_username: str = "Stars_wallet1_bot") -> None:
        self._token = (bot_token or "").strip()
        self.username = (default_username or "Stars_wallet1_bot").lstrip("@").strip()
        self.bot_id: int = int(self._token.split(":")[0]) if ":" in self._token else 0
        self._api_client: Optional[httpx.AsyncClient] = None
        self._poll_client: Optional[httpx.AsyncClient] = None
        # High-water mark for chronological getStarTransactions tail pagination
        self._tx_tail_offset: int = 0

    @property
    def configured(self) -> bool:
        return bool(self._token and ":" in self._token)

    def _sanitize(self, text: str) -> str:
        if self._token:
            return text.replace(self._token, "<REDACTED>")
        return text

    def _get_client(self, long_poll: bool = False) -> httpx.AsyncClient:
        if long_poll:
            if self._poll_client is None or self._poll_client.is_closed:
                self._poll_client = httpx.AsyncClient(
                    timeout=httpx.Timeout(45.0, connect=15.0),
                    limits=httpx.Limits(max_connections=8, max_keepalive_connections=4),
                )
            return self._poll_client

        if self._api_client is None or self._api_client.is_closed:
            self._api_client = httpx.AsyncClient(
                timeout=httpx.Timeout(20.0, connect=10.0),
                limits=httpx.Limits(max_connections=32, max_keepalive_connections=16),
            )
        return self._api_client

    async def close(self) -> None:
        """Close underlying HTTP connection pools cleanly."""
        for attr in ("_api_client", "_poll_client"):
            client = getattr(self, attr, None)
            if client is not None and not client.is_closed:
                try:
                    await client.aclose()
                except Exception:
                    pass
            setattr(self, attr, None)

    async def _call(
        self,
        method: str,
        payload: Optional[dict[str, Any]] = None,
        *,
        long_poll: bool = False,
    ) -> Any:
        if not self.configured:
            raise StarsAPIError(method, "STARS_WALLET_BOT_TOKEN is not configured")

        url = f"{TELEGRAM_API_BASE}/bot{self._token}/{method}"
        client = self._get_client(long_poll=long_poll)
        try:
            resp = await client.post(url, json=payload or {})
        except Exception as exc:
            raise StarsAPIError(
                method,
                self._sanitize(f"Network error: {exc}"),
            ) from None

        try:
            data = resp.json()
        except Exception:
            raise StarsAPIError(
                method,
                self._sanitize(f"Non-JSON response (HTTP {resp.status_code})"),
                status_code=resp.status_code,
            ) from None

        if not data.get("ok"):
            raise StarsAPIError(
                method,
                self._sanitize(str(data.get("description") or "Unknown API error")),
                error_code=data.get("error_code"),
                status_code=resp.status_code,
            )
        return data.get("result")

    # ── Bot Identity & Long-Polling ────────────────────────────────────────────

    async def get_me(self) -> dict[str, Any]:
        me = await self._call("getMe")
        if isinstance(me, dict):
            if me.get("id"):
                self.bot_id = int(me["id"])
            if me.get("username"):
                self.username = str(me["username"]).lstrip("@")
        return me

    async def delete_webhook(self, drop_pending_updates: bool = False) -> bool:
        result = await self._call(
            "deleteWebhook",
            {"drop_pending_updates": bool(drop_pending_updates)},
        )
        return bool(result)

    async def get_updates(
        self,
        offset: Optional[int] = None,
        timeout: int = 25,
        allowed_updates: Optional[list[str]] = None,
    ) -> list[dict[str, Any]]:
        payload: dict[str, Any] = {
            "timeout": max(0, min(int(timeout), 30)),
            "allowed_updates": allowed_updates or ["pre_checkout_query", "message"],
        }
        if offset is not None:
            payload["offset"] = int(offset)
        result = await self._call("getUpdates", payload, long_poll=True)
        return result if isinstance(result, list) else []

    async def send_message(
        self,
        chat_id: int,
        text: str,
        parse_mode: str = "HTML",
        reply_markup: Optional[dict[str, Any]] = None,
        disable_web_page_preview: bool = True,
    ) -> dict[str, Any]:
        payload: dict[str, Any] = {
            "chat_id": int(chat_id),
            "text": text,
            "parse_mode": parse_mode,
            "disable_web_page_preview": disable_web_page_preview,
        }
        if reply_markup is not None:
            payload["reply_markup"] = reply_markup
        return await self._call("sendMessage", payload)

    # ── Telegram Stars Payments (XTR) ──────────────────────────────────────────

    async def create_invoice_link(
        self,
        title: str,
        description: str,
        order_id: str,
        stars_amount: int | float,
        label: str = "VIP Channel Access",
    ) -> str:
        """
        Create a Telegram Stars (XTR) invoice link owned by the Stars Wallet Bot.
        When any user pays this link, Telegram credits 100% of the Stars to the
        wallet bot's balance and sends pre_checkout_query + successful_payment to it.
        """
        amount = normalize_stars_amount(stars_amount)
        if amount < 1:
            raise ValueError("Telegram Stars invoice amount must be at least 1 Star.")

        clean_title = (title or "VIP Channel Access").strip()
        if len(clean_title) > 32:
            clean_title = clean_title[:31].rstrip() + "…"

        clean_desc = (description or f"Instant access to {clean_title}").strip()
        if len(clean_desc) > 255:
            clean_desc = clean_desc[:252].rstrip() + "..."

        clean_label = (label or "VIP Access").strip()[:32] or "VIP Access"
        payload_str = build_invoice_payload(order_id)

        result = await self._call(
            "createInvoiceLink",
            {
                "title": clean_title,
                "description": clean_desc,
                "payload": payload_str,
                "provider_token": "",
                "currency": STARS_CURRENCY,
                "prices": [{"label": clean_label, "amount": amount}],
            },
        )
        if not isinstance(result, str) or not result.startswith("http"):
            raise StarsAPIError("createInvoiceLink", f"Unexpected invoice URL: {result!r}")
        return result

    async def answer_pre_checkout_query(
        self,
        pre_checkout_query_id: str,
        ok: bool = True,
        error_message: Optional[str] = None,
    ) -> bool:
        """Respond to Telegram's pre_checkout_query (must be answered within 10s)."""
        payload: dict[str, Any] = {
            "pre_checkout_query_id": str(pre_checkout_query_id),
            "ok": bool(ok),
        }
        if not ok:
            payload["error_message"] = (
                error_message or "This payment could not be processed. Please try again."
            )[:255]
        result = await self._call("answerPreCheckoutQuery", payload)
        return bool(result)

    async def get_my_star_balance(self) -> Optional[dict[str, int]]:
        """
        Fetch the wallet bot's current Telegram Stars balance via getMyStarBalance.
        Returns {'amount': int, 'nanostar_amount': int} or None if unavailable.
        """
        try:
            res = await self._call("getMyStarBalance")
            if isinstance(res, dict) and "amount" in res:
                return {
                    "amount": int(res.get("amount") or 0),
                    "nanostar_amount": int(res.get("nanostar_amount") or 0),
                }
        except StarsAPIError as exc:
            logger.debug("getMyStarBalance unavailable: %s", exc)
        return None

    async def get_star_transactions(
        self,
        offset: int = 0,
        limit: int = 100,
    ) -> list[dict[str, Any]]:
        """
        Return raw StarTransaction objects in chronological order (oldest first).
        """
        res = await self._call(
            "getStarTransactions",
            {
                "offset": max(0, int(offset)),
                "limit": max(1, min(int(limit), 100)),
            },
        )
        if isinstance(res, dict):
            txs = res.get("transactions")
            if isinstance(txs, list):
                return txs
        return []

    async def get_recent_incoming_transactions(
        self,
        tail_window: int = 100,
        max_pages: int = 20,
    ) -> list[dict[str, Any]]:
        """
        Efficiently fetch the most recent incoming user Star payments.

        Because Telegram's getStarTransactions is chronological (oldest first),
        this advances and caches `_tx_tail_offset` to the tail of the ledger while
        always keeping at least `tail_window` transactions in view.
        Returns normalized dicts ordered newest-first.
        """
        start_offset = max(0, self._tx_tail_offset - max(50, int(tail_window)))
        offset = start_offset
        collected: list[dict[str, Any]] = []

        for _ in range(max_pages):
            batch = await self.get_star_transactions(offset=offset, limit=100)
            if not batch:
                break
            collected.extend(batch)
            offset += len(batch)
            if len(batch) < 100:
                break

        if offset > self._tx_tail_offset:
            self._tx_tail_offset = offset

        parsed: list[dict[str, Any]] = []
        for raw_tx in reversed(collected):
            item = parse_incoming_star_transaction(raw_tx)
            if item:
                parsed.append(item)
        return parsed

    async def find_star_payment(
        self,
        ref_id: str,
        *,
        full_scan_if_missing: bool = False,
        max_full_pages: int = 25,
    ) -> Optional[dict[str, Any]]:
        """
        Search incoming Telegram Star payments by order_id, invoice_payload,
        or telegram_payment_charge_id.
        """
        needle = str(ref_id or "").strip()
        if not needle:
            return None
        needle_order = extract_order_id_from_payload(needle)
        needle_payload = build_invoice_payload(needle_order)

        def _matches(item: dict[str, Any]) -> bool:
            return (
                item["charge_id"] == needle
                or item["order_id"] == needle
                or item["order_id"] == needle_order
                or item["invoice_payload"] == needle
                or item["invoice_payload"] == needle_payload
            )

        recent = await self.get_recent_incoming_transactions(tail_window=150)
        for item in recent:
            if _matches(item):
                return item

        if full_scan_if_missing and self._tx_tail_offset > 150:
            offset = 0
            for _ in range(max_full_pages):
                batch = await self.get_star_transactions(offset=offset, limit=100)
                if not batch:
                    break
                for raw_tx in reversed(batch):
                    item = parse_incoming_star_transaction(raw_tx)
                    if item and _matches(item):
                        return item
                offset += len(batch)
                if len(batch) < 100 or offset >= self._tx_tail_offset:
                    break

        return None

    async def refund_star_payment(
        self,
        user_id: int,
        telegram_payment_charge_id: str,
    ) -> bool:
        """Refund a Telegram Stars payment by user_id and charge ID."""
        result = await self._call(
            "refundStarPayment",
            {
                "user_id": int(user_id),
                "telegram_payment_charge_id": str(telegram_payment_charge_id),
            },
        )
        return bool(result)
