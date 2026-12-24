"""
bot.py — Channel Link Provider Bot (Free Private Access + Batch Queue + IST Day/Night Auto-Poster)

Admin commands:
  /add_links      — Save a batch of channel links into DB queue with sequential numbering (#1, #2, #3...)
  /queue          — View pending/posted numbered links & control IST Day/Night auto-posting
  /postnow        — Immediately inspect & publish the next queued link to Main Channel
  /dellink        — Remove a numbered link from the queue
  /setinterval    — Configure Day/Night IST auto-post intervals (default: Day 60m = 1h, Night 180m = 3h)
  /freshstart     — Reset channels, queue & post numbering cleanly from #1 (keeps users & settings)
  /post           — Manually create & publish a post to Main Channel
  /posts          — List published broadcast posts
  /setmainchannel — Set default channel for broadcasts
  /addchannel     — Add a single channel directly
  /editchannel    — Edit channel name / link / description / chat_id
  /delchannel     — Deactivate a channel
  /channels       — List all channels
  /checklinks     — Validate channel links & detect duplicates
  /newlinks       — Compare links against active channels
  /getid          — Get Chat ID of current chat or forwarded channel post
  /broadcast      — Broadcast a message to all bot users
  /stats          — Full statistics dashboard
  /users          — List recent users
  /ban / /unban   — Manage user blacklist

User commands:
  /start          — Welcome + register (supports deep-linking q_{queue_id}, c_{channel_id}, buy_{post_id})
  /menu           — Browse available channels (100% Free, private protected delivery for bot users only)
  /help           — Instructions & FAQ guide
"""

import asyncio
import base64
import html
import io
import json
import logging
import os
import re
import shutil
import subprocess
import sys
import time
import unicodedata
from datetime import datetime, timedelta, timezone
from typing import Optional

from PIL import Image, ImageOps

import httpx
from dotenv import load_dotenv
from telegram import (
    Update, InlineKeyboardButton, InlineKeyboardMarkup,
    BotCommand, ChatJoinRequest, Bot, CallbackQuery, Message,
)
from telegram.error import BadRequest, Forbidden, TimedOut, NetworkError, RetryAfter
from telegram.constants import ParseMode, ChatMemberStatus
from telegram.request import HTTPXRequest
from telegram.ext import (
    Application, ApplicationHandlerStop, CommandHandler, CallbackQueryHandler,
    MessageHandler, filters, ContextTypes, ConversationHandler,
    ChatJoinRequestHandler, ChatMemberHandler, TypeHandler,
)

import database as db
import channel_inspector as inspector
from broadcast import broadcast_message

# ──────────────────────────────────────────────────────────────────────────────
load_dotenv()
logging.basicConfig(
    format="%(asctime)s [%(levelname)s] %(name)s: %(message)s",
    level=logging.INFO,
)
logger = logging.getLogger(__name__)

# ── Config ─────────────────────────────────────────────────────────────────────
BOT_TOKEN                  = os.getenv("BOT_TOKEN", "")
BOT_ID                     = int(BOT_TOKEN.split(":")[0]) if ":" in BOT_TOKEN else 0
BOT_USERNAME               = os.getenv("BOT_USERNAME", "DirectChannelLink_A1_bot")
IST_TZ                           = timezone(timedelta(hours=5, minutes=30), name="IST")
AUTO_POST_DAY_INTERVAL_MINUTES   = max(1, int(os.getenv("AUTO_POST_DAY_INTERVAL_MINUTES", "60") or "60"))
AUTO_POST_NIGHT_INTERVAL_MINUTES = max(1, int(os.getenv("AUTO_POST_NIGHT_INTERVAL_MINUTES", "180") or "180"))
AUTO_POST_DAY_START_HOUR         = int(os.getenv("AUTO_POST_DAY_START_HOUR", "7") or "7") % 24
AUTO_POST_NIGHT_START_HOUR       = int(os.getenv("AUTO_POST_NIGHT_START_HOUR", "23") or "23") % 24
ADMIN_IDS                  = [int(x) for x in os.getenv("ADMIN_IDS", "").split(",") if x.strip()]
DB_PATH                    = os.getenv("DATABASE_PATH", "bot_data.db")
BROADCAST_DELAY    = float(os.getenv("BROADCAST_DELAY", "0.05"))
MAIN_CHANNEL_ID    = os.getenv("MAIN_CHANNEL_ID", "")
MANDATORY_CHANNELS_RAW = os.getenv("MANDATORY_CHANNELS", "-1003833649347,-1003962377737,-1004296919279")
MANDATORY_CHANNELS = [
    int(x.strip()) for x in MANDATORY_CHANNELS_RAW.split(",") if x.strip()
]
ADMIN_CONTACT      = os.getenv("ADMIN_CONTACT", "@videos69_Admin_Bot")

SHARED_DB_PATH = os.getenv("SHARED_PREMIUM_DB", "/home/ubuntu/premium_shared.db")
_known_users_cache: dict[int, str] = {}

# --- Active channel TTL cache (60 s) -----------------------------------------
_active_channels_cache: list = []
_active_channels_cache_time: float = 0.0
_CHANNEL_CACHE_TTL: float = 60.0

def get_channel_no(c) -> int:
    """Return the single canonical channel `#` tag shared across Posts, Unlock Card, /menu & Admin."""
    val = row_get(c, "channel_no")
    if val is not None:
        try:
            return int(val)
        except (TypeError, ValueError):
            pass
    try:
        return int(c["id"])
    except Exception:
        return 0


def get_channel_admin_tag(c) -> str:
    """Display `#<channel_no>` cleanly (or `Old #<id>` for unnumbered inactive legacy channels)."""
    val = row_get(c, "channel_no")
    if val is not None:
        try:
            return f"#{int(val)}"
        except (TypeError, ValueError):
            pass
    try:
        return f"Old #{int(c['id'])}"
    except Exception:
        return "#?"


def get_active_channels_cached() -> list:
    """Return active deduplicated channels from memory sorted by canonical `#` tag; refresh every 60 s."""
    global _active_channels_cache, _active_channels_cache_time
    if not _active_channels_cache or (time.time() - _active_channels_cache_time > _CHANNEL_CACHE_TTL):
        rows = db.get_active_channels(DB_PATH)
        seen_links: set[str] = set()
        deduped: list = []
        for r in sorted(rows, key=lambda x: (get_channel_no(x), int(x["id"])), reverse=True):
            lnk = (r["link"] or "").strip().rstrip("/").lower()
            key = _canonical_telegram_link_key(lnk) if "_canonical_telegram_link_key" in globals() else lnk
            if not key or key in seen_links:
                continue
            seen_links.add(key)
            deduped.append(r)
        deduped.sort(key=lambda x: (get_channel_no(x), int(x["id"])))
        _active_channels_cache = deduped
        _active_channels_cache_time = time.time()
    return _active_channels_cache

def invalidate_channel_cache() -> None:
    """Force cache refresh on next access (call after add/edit/delete channel)."""
    global _active_channels_cache_time, _active_channels_cache
    _active_channels_cache_time = 0.0
    _active_channels_cache = []

# ── Async DB helpers (run blocking DB calls off the event loop) ──────────────
async def db_get_channel(channel_id: int):
    """Non-blocking: fetch channel from DB in thread pool."""
    return await asyncio.to_thread(db.get_channel, DB_PATH, channel_id)

async def db_has_access(user_id: int, channel_id: int) -> bool:
    """Non-blocking: check user access in thread pool."""
    return await asyncio.to_thread(db.has_access, DB_PATH, user_id, channel_id)

async def db_get_post(post_id: int):
    """Non-blocking: fetch post in thread pool."""
    return await asyncio.to_thread(db.get_post, DB_PATH, post_id)

async def db_get_user_purchases(user_id: int) -> list:
    """Non-blocking: fetch user purchases in thread pool."""
    return await asyncio.to_thread(db.get_user_purchases, DB_PATH, user_id)

async def db_get_queue_link(queue_id: int):
    """Non-blocking: fetch queued link row by ID."""
    return await asyncio.to_thread(db.get_queue_link_by_id, DB_PATH, queue_id)


# --- Mandatory-channel membership TTL cache ----------------------------------
# {user_id: (timestamp, [unjoined_list])}
_mandatory_cache: dict[int, tuple] = {}
_MANDATORY_CACHE_TTL: float = 0.0          # Always verify live so leaving ANY mandatory channel blocks access immediately
_MANDATORY_CACHE_TTL_PARTIAL: float = 0.0  # Always verify live on re-check/interaction
_mandatory_inflight: dict[int, asyncio.Lock] = {}

# Shared persistent AsyncClient for non-Telegram HTTP calls (e.g. OCR fallback)
_ASYNC_HTTP_CLIENT = httpx.AsyncClient(
    timeout=httpx.Timeout(12.0, connect=5.0),
    follow_redirects=True,
    limits=httpx.Limits(max_connections=20, max_keepalive_connections=10),
    headers={
        "User-Agent": (
            "Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
            "AppleWebKit/537.36 (KHTML, like Gecko) Chrome/122.0.0.0 Safari/537.36"
        )
    },
)

_TG_WEB_USER_AGENTS = (
    "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/124.0.0.0 Safari/537.36",
    "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/124.0.0.0 Safari/537.36",
    "Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/123.0.0.0 Safari/537.36",
)
_TG_WEB_UA_COUNTER = 0
# Bounded pool of recently confirmed-live private invite URLs: [(url, confirmed_ts), ...]
_CONFIRMED_LIVE_INVITES: list[tuple[str, float]] = []
_CONFIRMED_LIVE_INVITES_MAX = 10
# Global t.me soft-throttle cooldown timestamp (epoch seconds) used to pause background monitors
_TME_THROTTLE_UNTIL: float = 0.0
_TME_THROTTLE_COOLDOWN_SECONDS = int(os.getenv("TME_THROTTLE_COOLDOWN_SECONDS", "180"))


def _is_private_invite_url(url: str) -> bool:
    u = (url or "").strip().lower()
    return "/+" in u or "joinchat/" in u


def _record_confirmed_live_invite(url: str) -> None:
    """Record a private invite URL confirmed alive on t.me (newest first, capped)."""
    clean = (url or "").strip()
    if not clean or not _is_private_invite_url(clean):
        return
    now_ts = time.time()
    _CONFIRMED_LIVE_INVITES[:] = [
        (u, ts) for (u, ts) in _CONFIRMED_LIVE_INVITES if u != clean
    ]
    _CONFIRMED_LIVE_INVITES.insert(0, (clean, now_ts))
    del _CONFIRMED_LIVE_INVITES[_CONFIRMED_LIVE_INVITES_MAX:]


def _discard_confirmed_live_invite(url: str) -> None:
    """Remove a stale/expired invite URL from the confirmed-live canary pool."""
    clean = (url or "").strip()
    if not clean:
        return
    _CONFIRMED_LIVE_INVITES[:] = [
        (u, ts) for (u, ts) in _CONFIRMED_LIVE_INVITES if u != clean
    ]


def _mark_tme_throttled(seconds: Optional[int] = None) -> None:
    """Pause background t.me scans briefly so Telegram's IP soft-throttle window can reset."""
    global _TME_THROTTLE_UNTIL
    wait = int(seconds if seconds is not None else _TME_THROTTLE_COOLDOWN_SECONDS)
    _TME_THROTTLE_UNTIL = max(_TME_THROTTLE_UNTIL, time.time() + max(30, wait))


def _tme_throttle_remaining() -> float:
    mtproto_rem = float(inspector.get_mtproto_flood_wait_remaining())
    return max(0.0, _TME_THROTTLE_UNTIL - time.time(), mtproto_rem)


# Round-robin recency tracker for 10-minute background monitor: {canonical_link_key: last_checked_ts}
_MONITOR_LAST_CHECKED: dict[str, float] = {}


def _collect_invite_canaries(exclude_url: str, max_count: int = 3) -> list[tuple[str, bool, bool]]:
    """
    Collect up to `max_count` distinct private invite URLs to distinguish a genuinely
    expired link from Telegram t.me IP soft-throttling.

    Returns a list of `(canary_url, is_trusted_source, is_recently_confirmed)`:
      - `is_trusted_source=True` for invites previously confirmed alive in memory or
        currently active in `channels` (can prove throttling if 2+ fail simultaneously).
      - `is_trusted_source=False` for unverified pending queue links (only used to
        DISPROVE throttling if any of them returns live preview metadata).
    """
    exclude_norm = (exclude_url or "").strip()
    candidates: list[tuple[str, bool, bool]] = []
    seen: set[str] = {exclude_norm}
    now_ts = time.time()

    # 1. Recently confirmed-live invites in this process (newest first)
    for url, confirmed_ts in list(_CONFIRMED_LIVE_INVITES):
        if url and url not in seen and _is_private_invite_url(url):
            seen.add(url)
            candidates.append((url, True, (now_ts - confirmed_ts) <= 900.0))
            if len(candidates) >= max_count:
                return candidates

    # 2. Active posted channels from SQLite
    try:
        active_rows = db.get_active_channels(DB_PATH)
        for ch in sorted(active_rows, key=lambda r: int(r["id"]), reverse=True):
            raw = (row_get(ch, "link") or "").strip()
            if not raw or not _is_private_invite_url(raw):
                continue
            norm_link, is_inv, _ = inspector.normalize_telegram_link(raw)
            if is_inv and norm_link and norm_link not in seen:
                seen.add(norm_link)
                candidates.append((norm_link, True, False))
                if len(candidates) >= max_count:
                    return candidates
    except Exception:
        pass

    # 3. Pending queue invite links (unverified — only disprove throttling if live)
    try:
        pending_rows = db.get_queue_links(DB_PATH, "pending", 10)
        for qr in pending_rows:
            raw = (row_get(qr, "link") or "").strip()
            if not raw or not _is_private_invite_url(raw):
                continue
            norm_link, is_inv, _ = inspector.normalize_telegram_link(raw)
            if is_inv and norm_link and norm_link not in seen:
                seen.add(norm_link)
                candidates.append((norm_link, False, False))
                if len(candidates) >= max_count:
                    return candidates
    except Exception:
        pass

    return candidates


async def _tg_web_get(url: str) -> httpx.Response:
    """
    Fetch a t.me web page using a fresh cookie-less HTTP client so Telegram's
    `stel_ssid` session cookie is NEVER persisted or reused across link checks.
    (Reusing one `stel_ssid` cookie across dozens of t.me/+ checks causes Telegram
    to soft-throttle that session into generic 200 OK 'Join group chat on Telegram' pages.)
    """
    global _TG_WEB_UA_COUNTER
    ua = _TG_WEB_USER_AGENTS[_TG_WEB_UA_COUNTER % len(_TG_WEB_USER_AGENTS)]
    _TG_WEB_UA_COUNTER += 1
    headers = {
        "User-Agent": ua,
        "Accept": "text/html,application/xhtml+xml,application/xml;q=0.9,*/*;q=0.8",
        "Accept-Language": "en-US,en;q=0.9",
        "Cache-Control": "no-cache",
        "Pragma": "no-cache",
    }
    async with httpx.AsyncClient(
        timeout=httpx.Timeout(12.0, connect=5.0),
        follow_redirects=True,
        headers=headers,
    ) as client:
        return await client.get(url)

# ── Resilient Telegram API wrappers (suppress expired queries, unmodified edits & timeouts) ──
_orig_callback_query_answer = CallbackQuery.answer
_orig_callback_query_edit = CallbackQuery.edit_message_text
_orig_message_edit_text = Message.edit_text

async def _resilient_callback_query_answer(self, *args, **kwargs):
    try:
        return await _orig_callback_query_answer(self, *args, **kwargs)
    except BadRequest as exc:
        msg = str(exc).lower()
        if "query is too old" in msg or "query id is invalid" in msg:
            logger.debug("Silently ignored expired/invalid callback query: %s", exc)
            return None
        raise
    except (TimedOut, NetworkError) as exc:
        logger.debug("Silently ignored timeout on callback query answer: %s", exc)
        return None

async def _resilient_callback_query_edit(self, *args, **kwargs):
    try:
        return await _orig_callback_query_edit(self, *args, **kwargs)
    except BadRequest as exc:
        msg = str(exc).lower()
        if "message is not modified" in msg or "message to edit not found" in msg:
            logger.debug("Silently ignored benign BadRequest in query edit: %s", exc)
            return None
        raise

async def _resilient_message_edit_text(self, *args, **kwargs):
    try:
        return await _orig_message_edit_text(self, *args, **kwargs)
    except BadRequest as exc:
        msg = str(exc).lower()
        if "message is not modified" in msg or "message to edit not found" in msg:
            logger.debug("Silently ignored benign BadRequest in msg edit: %s", exc)
            return self
        raise

CallbackQuery.answer = _resilient_callback_query_answer
CallbackQuery.edit_message_text = _resilient_callback_query_edit
Message.edit_text = _resilient_message_edit_text


async def track_user_action_fast(update: Update, ctx: ContextTypes.DEFAULT_TYPE) -> None:
    """Zero-load user tracker: updates database only when user is new or username changed."""
    user = update.effective_user
    if not user or user.is_bot:
        return
    uid = user.id
    raw_uname = user.username
    uname = f"@{raw_uname.lstrip('@')}" if raw_uname else ""
    if uid in _known_users_cache and _known_users_cache[uid] == uname:
        return
    _known_users_cache[uid] = uname
    fname = user.first_name or ""
    lname = user.last_name or ""
    try:
        loop = asyncio.get_running_loop()
        loop.run_in_executor(None, db.upsert_user, DB_PATH, uid, uname, fname, lname)
        if SHARED_DB_PATH and os.path.isfile(SHARED_DB_PATH):
            loop.run_in_executor(None, db.upsert_central_user, SHARED_DB_PATH, uid, uname, fname)
    except Exception:
        pass


# ── Conversation states ────────────────────────────────────────────────────────
(
    AC_NAME, AC_LINK, AC_PRICE, AC_DESC, AC_CHAT_ID,   # add channel
    EC_FIELD, EC_VALUE,                                 # edit channel
    BC_MSG,                                             # broadcast
    ADD_LINKS_WAIT,                                     # batch /add_links queue saver
    POST_PHOTO, POST_TEXT, POST_CHANNEL, POST_PRICE, POST_CROSS_PRICE, POST_TARGET, POST_PREVIEW, # channel broadcast wizard
    CHECKLINKS_WAIT,                                    # interactive /checklinks link validator
    NEWLINKS_WAIT,                                      # interactive /newlinks active-link comparator
) = range(18)

# ── Helpers ────────────────────────────────────────────────────────────────────

def get_admin_ids() -> list[int]:
    """Read admin IDs dynamically from environment and defaults."""
    raw = os.getenv("ADMIN_IDS", "")
    ids = []
    for x in raw.split(","):
        x = x.strip()
        if x.isdigit():
            ids.append(int(x))
    for aid in ADMIN_IDS:
        if aid not in ids:
            ids.append(aid)
    return ids


def is_admin(user_id: int) -> bool:
    try:
        return int(user_id) in get_admin_ids()
    except Exception:
        return False


async def is_user_banned(user_id: int) -> bool:
    """Return True if a non-admin user is banned from accessing the bot."""
    if is_admin(user_id):
        return False
    return await asyncio.to_thread(db.is_user_banned, DB_PATH, int(user_id))


_SPOTLIGHT_EMBLEMS = [
    "👑", "💎", "🌹", "⚡", "✨", "🎯",
    "🌟", "🏆", "💫", "🔮", "🎀", "💠",
]

_TITLE_LOWER_CONNECTORS = {
    "a", "an", "and", "at", "by", "for", "in", "of", "on", "or", "the", "to", "with",
}


def _stylize_channel_name_spotlight(raw_name: str) -> str:
    """
    Convert plain ASCII letters/digits in a channel name into Unicode Mathematical Bold
    Serif so the Channel Name renders in a visually distinct, eye-catching typeface
    separate from all surrounding Telegram sans-serif instructions.
    Non-Latin scripts, emojis, and already-stylized Unicode characters pass through untouched.
    """
    text = re.sub(r"\s+", " ", (raw_name or "VIP Channel").strip())
    if not text:
        text = "VIP Channel"

    # Smart-capitalize plain all-lowercase ASCII words (e.g. "Newly merried" -> "Newly Merried")
    # while preserving mixed-case/uppercase brand names (e.g. "oiMALIBOGonly", "XXX DESI").
    tokens = text.split(" ")
    normalized_tokens: list[str] = []
    for idx, tok in enumerate(tokens):
        if tok.isascii() and tok.isalpha() and tok.islower():
            if idx == 0 or (len(tok) > 1 and tok not in _TITLE_LOWER_CONNECTORS):
                tok = tok[0].upper() + tok[1:]
        normalized_tokens.append(tok)
    pretty = " ".join(normalized_tokens)

    out: list[str] = []
    for ch in pretty:
        code = ord(ch)
        if 0x41 <= code <= 0x5A:      # A-Z -> 𝐀-𝐙
            out.append(chr(0x1D400 + (code - 0x41)))
        elif 0x61 <= code <= 0x7A:    # a-z -> 𝐚-𝐳
            out.append(chr(0x1D41A + (code - 0x61)))
        elif 0x30 <= code <= 0x39:    # 0-9 -> 𝟎-𝟗
            out.append(chr(0x1D7CE + (code - 0x30)))
        else:
            out.append(ch)
    return "".join(out)


def build_channel_post_caption(
    channel_name: str,
    videos: str = "",
    photos: str = "",
    *,
    channel_number: Optional[int] = None,
    custom_text: str = "",
) -> str:
    """
    Build a high-converting Main Channel post where the Channel Name is isolated in the
    ONLY spotlight blockquote with unique Mathematical Bold Serif + bold + underline
    styling and rotating framing emblems, while all instructions stay visually quieter
    outside the spotlight card so user attention goes straight to the Channel Name.
    """
    num_int = int(channel_number) if channel_number is not None else 0
    num_tag = f"#{num_int}" if num_int > 0 else "VIP"
    accent = _ADULT_MENU_EMOJIS[(max(1, num_int) - 1) % len(_ADULT_MENU_EMOJIS)]
    emblem = _SPOTLIGHT_EMBLEMS[(max(1, num_int) - 1) % len(_SPOTLIGHT_EMBLEMS)]
    styled_name = html.escape(_stylize_channel_name_spotlight(channel_name))

    extra_block = f"\n{custom_text.strip()}\n" if custom_text and custom_text.strip() else ""

    return (
        f"{accent} <b>NEW VIP DROP  •  {num_tag}</b>\n\n"
        f"<blockquote><i>✦ CHANNEL NAME ✦</i>\n"
        f"{emblem} <b><u>{styled_name}</u></b> {emblem}</blockquote>\n"
        f"{extra_block}\n"
        f"<i>💎 100% Free  •  Private Bot-Users-Only Access</i>\n"
        f"<i>✅ Verified Active Link  •  No Ads</i>\n\n"
        f"👇 <i>Tap below to open the private channel link inside the bot:</i>"
    )


def build_channel_post_keyboard(
    deep_link: str,
    channel_number: Optional[int] = None,
) -> InlineKeyboardMarkup:
    """
    Build the shared inline keyboard attached to every Main Channel post:
      Row 1: [🔓 Get Channel #<N> Link Now 🚀] -> bot deep link
    """
    num_int = (
        int(channel_number)
        if (channel_number is not None and str(channel_number).isdigit())
        else 0
    )
    num_badge = f" #{num_int}" if num_int > 0 else ""
    rows: list[list[InlineKeyboardButton]] = [
        [InlineKeyboardButton(f"🔓 Get Channel{num_badge} Link Now 🚀", url=deep_link)]
    ]
    return InlineKeyboardMarkup(rows)


def build_bot_channel_delivery_card(
    channel_name: str,
    join_url: str = "",
    *,
    channel_number: Optional[int] = None,
    is_join_request: bool = False,
) -> tuple[str, InlineKeyboardMarkup]:
    """
    Build the private inside-bot delivery card with Spotlight Channel Name,
    100% Free private access notice, zero plaintext URLs, and anti-leak cues.
    Intended strictly to be sent with `protect_content=True`.
    """
    num_int = int(channel_number) if channel_number is not None else 0
    num_badge = f" #{num_int}" if num_int > 0 else ""
    emblem = _SPOTLIGHT_EMBLEMS[(max(1, num_int) - 1) % len(_SPOTLIGHT_EMBLEMS)]
    styled_name = html.escape(_stylize_channel_name_spotlight(channel_name))

    access_note = (
        "<i>🔒 Personal Join-Request Link (15-min expiry • Bot Users Only)</i>\n"
        if is_join_request
        else "<i>🔒 Private Protected Link (Bot Users Only)</i>\n"
    )

    text = (
        f"🔓 <b>PRIVATE CHANNEL{num_badge} ACCESS</b> 🆓\n\n"
        f"<blockquote><i>✦ CHANNEL NAME ✦</i>\n"
        f"{emblem} <b><u>{styled_name}</u></b> {emblem}</blockquote>\n\n"
        f"<i>💎 100% Free  •  ✅ Verified Active Link</i>\n"
        f"{access_note}"
        f"<i>🛡️ Protected: Cannot be forwarded or copied</i>\n"
        f"──────────────────────────\n"
        f"🏆 <i>Admin - {ADMIN_CONTACT}</i>"
    )

    rows: list[list[InlineKeyboardButton]] = []
    if join_url and join_url.startswith(("http://", "https://")):
        rows.append([InlineKeyboardButton(f"🔒 Join Private Channel{num_badge} Now 🔓", url=join_url)])
    rows.append([InlineKeyboardButton("🛍️ Browse All Channels", callback_data="back_menu")])
    return text, InlineKeyboardMarkup(rows)


_ADULT_MENU_EMOJIS = [
    "🔞", "🍑", "🥵", "💦", "🍒", "💋", "👅", "🍆",
    "🔥", "😈", "👙", "👠", "💃", "🌶️", "🫦", "🍓",
    "🍌", "🥂", "🦊", "😏",
]

# Strip decorative emojis from channel title while preserving squared Latin letters (e.g. 🅳🅴🆂🅸)
_STRIP_TITLE_EMOJIS_RE = re.compile(
    r"[\U0001F190-\U0010FFFF\U0001F000-\U0001F16F\u2600-\u27BF\uFE0F\u200D]+"
)


def _format_media_badge(media_counts: str) -> str:
    """Extract and format ONLY the video count (no images/photos count and no extra emojis)."""
    raw = (media_counts or "").strip()
    if not raw:
        return ""
    m_v = re.search(
        r"(\d[\d,\s.]*[kKmM]?)\s*(?:videos?|v[iI1l!|]?[dD][eEcC0oO][oO0]?s?|vids?)\b"
        r"|\b(?:videos?|vids?)\s*[:\-]?\s*(\d[\d,\s.]*[kKmM]?)",
        raw,
        re.IGNORECASE,
    )
    v_num = re.sub(r"[\s,]+", "", (m_v.group(1) or m_v.group(2) or "")) if m_v else ""
    if v_num:
        return f"{v_num} Videos"
    return ""


def _extract_videos_count_num(media_counts: str) -> float:
    """Parse numeric video count from channel media_counts (supports commas and K/M suffixes)."""
    badge = _format_media_badge(media_counts)
    if not badge:
        return 0.0
    token = badge.split()[0].strip().lower()
    mult = 1.0
    if token.endswith("k"):
        mult = 1_000.0
        token = token[:-1]
    elif token.endswith("m"):
        mult = 1_000_000.0
        token = token[:-1]
    try:
        return float(token) * mult
    except ValueError:
        return 0.0


def _visual_em_width(text: str) -> float:
    """Estimate visual proportional-font width (in em units relative to \u2800 Braille blank = 1.0)."""
    total = 0.0
    for ch in text:
        code = ord(ch)
        if ch in ("\u200e", "\u200f", "\u2066", "\u2069", "\ufe0f", "\u200d"):
            continue
        if ch in "1ilI.,:!|' ":
            total += 0.45
        elif ch in "frtJ()-":
            total += 0.60
        elif ch in "MWm@":
            total += 1.25
        elif "A" <= ch <= "Z":
            total += 1.05
        elif code > 0x2E80:
            total += 1.75
        else:
            total += 0.85
    return total


MENU_PAGE_SIZE = 20
ADMIN_PAGE_SIZE = 20
PURCHASES_PAGE_SIZE = 20
TELEGRAM_MAX_REPLY_MARKUP_BYTES = 9200  # Telegram hard limit is 10,240 bytes


def _markup_json_size(markup: InlineKeyboardMarkup) -> int:
    """Measure serialized JSON size using ASCII escaping (worst-case PTB wire size)."""
    return len(json.dumps(markup.to_dict(), ensure_ascii=True).encode("utf-8"))


def build_menu_text(
    total_channels: int, page: int = 0, page_size: int = MENU_PAGE_SIZE
) -> str:
    """Build the /menu header text including current page range when paginated."""
    if total_channels <= 0:
        return "😔 No channels available right now."
    total_pages = max(1, (total_channels + page_size - 1) // page_size)
    page = max(0, min(page, total_pages - 1))
    start_num = page * page_size + 1
    end_num = min(total_channels, (page + 1) * page_size)
    page_line = (
        f"📄 <i>Showing {start_num}–{end_num} of {total_channels} channels (Page {page + 1}/{total_pages})</i>\n"
        if total_pages > 1
        else f"📊 <i>Total Active Channels: {total_channels}</i>\n"
    )
    return (
        "<blockquote><b>🔞 EXCLUSIVE VIP CHANNELS DIRECTORY 🔥</b></blockquote>\n"
        "<blockquote>✨ Select any channel below to open its private link:\n\n"
        "💎 <i>100% Free • Private Protected Links (Bot Users Only)</i>\n"
        f"{page_line}"
        "──────────────────────────\n"
        f"🏆 Admin - {ADMIN_CONTACT}</blockquote>"
    )


def format_channel_menu_label(c, index: Optional[int] = None, target_em: float = 50.0) -> str:
    """
    Format /menu button label using the channel's canonical `#tag` so the number and
    accent emoji match Main Channel Posts & Unlock Cards 100%, with left-aligned Braille padding.
    """
    ch_no = int(index) if index is not None else get_channel_no(c)
    raw_name = unicodedata.normalize("NFKC", (row_get(c, "name") or "").strip())
    clean_name = _STRIP_TITLE_EMOJIS_RE.sub("", raw_name)
    clean_name = re.sub(r"\s+", " ", clean_name).strip(" •-—:|")
    if not clean_name or re.match(r"^(?:VIP\s*)?Channel\s*#?\d+$", clean_name, re.IGNORECASE):
        clean_name = "VIP Exclusive"
    if len(clean_name) > 35:
        clean_name = clean_name[:34].rstrip() + "…"

    lead_emoji = _ADULT_MENU_EMOJIS[(max(1, ch_no) - 1) % len(_ADULT_MENU_EMOJIS)]
    videos_badge = _format_media_badge(row_get(c, "media_counts") or "")
    safe_name = f"\u2066{clean_name}\u2069\u200e"

    if videos_badge:
        core_label = f"\u200e#{ch_no} {lead_emoji} {safe_name} • {videos_badge}"
    else:
        core_label = f"\u200e#{ch_no} {lead_emoji} {safe_name}"

    if target_em > 0:
        cur_em = _visual_em_width(core_label)
        pad_count = max(0, int(round(target_em - cur_em)))
        if pad_count > 0:
            return core_label + ("\u2800" * pad_count) + "\u200e"
    return core_label + "\u200e"


def channel_list_keyboard(
    channels: list,
    prefix: str = "view",
    sort_by: str = "num_asc",
    page: int = 0,
    page_size: int = MENU_PAGE_SIZE,
) -> InlineKeyboardMarkup:
    sorted_channels = list(channels)
    if sort_by == "newest":
        sorted_channels.sort(key=lambda c: (-get_channel_no(c), -int(c["id"])))
    else:
        # Default: Canonical Channel #1, #2, #3... matching Main Channel Posts 1:1
        sorted_channels.sort(key=lambda c: (get_channel_no(c), int(c["id"])))

    total = len(sorted_channels)
    total_pages = max(1, (total + page_size - 1) // page_size)
    page = max(0, min(page, total_pages - 1))
    start = page * page_size
    page_channels = sorted_channels[start : start + page_size]

    def _build_markup(target_em: float, items: list) -> InlineKeyboardMarkup:
        buttons = []
        if prefix == "view" and total > 1:
            asc_txt = "✅ 🔢 Order: #1 → Latest" if sort_by != "newest" else "🔢 Order: #1 → Latest"
            new_txt = "✅ 🆕 Latest First" if sort_by == "newest" else "🆕 Latest First"
            buttons.append([
                InlineKeyboardButton(asc_txt, callback_data="menu_sort:num_asc"),
                InlineKeyboardButton(new_txt, callback_data="menu_sort:newest"),
            ])

        for c in items:
            buttons.append([InlineKeyboardButton(
                format_channel_menu_label(c, target_em=target_em),
                callback_data=f"{prefix}:{c['id']}"
            )])

        if prefix == "view" and total_pages > 1:
            nav_row = []
            if page > 0:
                nav_row.append(InlineKeyboardButton("⬅️ Prev", callback_data=f"menu_page:{page - 1}"))
            nav_row.append(InlineKeyboardButton(f"📄 Page {page + 1}/{total_pages}", callback_data="menu_noop"))
            if page < total_pages - 1:
                nav_row.append(InlineKeyboardButton("Next ➡️", callback_data=f"menu_page:{page + 1}"))
            buttons.append(nav_row)

        return InlineKeyboardMarkup(buttons)

    # Keep full left-alignment padding (50.0 em) whenever it fits under Telegram's 10 KB limit;
    # gracefully reduce padding only if a page has unusually long multi-byte titles.
    for target_em in (50.0, 38.0, 26.0, 0.0):
        markup = _build_markup(target_em, page_channels)
        if _markup_json_size(markup) <= TELEGRAM_MAX_REPLY_MARKUP_BYTES:
            return markup

    # Absolute last-resort safety cap so Telegram never rejects with "Reply markup is too long"
    trimmed = list(page_channels)
    while len(trimmed) > 1:
        trimmed.pop()
        markup = _build_markup(0.0, trimmed)
        if _markup_json_size(markup) <= TELEGRAM_MAX_REPLY_MARKUP_BYTES:
            return markup
    return _build_markup(0.0, trimmed)


def admin_channel_keyboard(
    channels: list,
    prefix: str,
    page: int = 0,
    page_size: int = ADMIN_PAGE_SIZE,
) -> InlineKeyboardMarkup:
    ordered = sorted(
        channels,
        key=lambda c: (
            0 if row_get(c, "is_active", 1) else 1,
            0 if row_get(c, "channel_no") is not None else 1,
            get_channel_no(c),
            int(c["id"]),
        ),
    )
    total = len(ordered)
    total_pages = max(1, (total + page_size - 1) // page_size)
    page = max(0, min(page, total_pages - 1))
    start = page * page_size
    page_channels = ordered[start : start + page_size]

    buttons = [
        [InlineKeyboardButton(
            f"[{get_channel_admin_tag(c)}] {(c['name'] or '')[:30]} ({'✅' if c['is_active'] else '❌'})",
            callback_data=f"{prefix}:{c['id']}"
        )]
        for c in page_channels
    ]
    if total_pages > 1:
        nav_row = []
        if page > 0:
            nav_row.append(InlineKeyboardButton("⬅️ Prev", callback_data=f"adm_ch_page:{prefix}:{page - 1}"))
        nav_row.append(InlineKeyboardButton(f"📄 {page + 1}/{total_pages}", callback_data="menu_noop"))
        if page < total_pages - 1:
            nav_row.append(InlineKeyboardButton("Next ➡️", callback_data=f"adm_ch_page:{prefix}:{page + 1}"))
        buttons.append(nav_row)
    return InlineKeyboardMarkup(buttons)


def build_mypurchases_keyboard(
    purchases: list,
    page: int = 0,
    page_size: int = PURCHASES_PAGE_SIZE,
) -> InlineKeyboardMarkup:
    total = len(purchases)
    total_pages = max(1, (total + page_size - 1) // page_size)
    page = max(0, min(page, total_pages - 1))
    start = page * page_size
    page_items = purchases[start : start + page_size]

    buttons = [
        [InlineKeyboardButton(f"✨ {(p['name'] or '')[:36]} 🔓", callback_data=f"getlink:{p['id']}")]
        for p in page_items
    ]
    if total_pages > 1:
        nav_row = []
        if page > 0:
            nav_row.append(InlineKeyboardButton("⬅️ Prev", callback_data=f"mypurch_page:{page - 1}"))
        nav_row.append(InlineKeyboardButton(f"📄 {page + 1}/{total_pages}", callback_data="menu_noop"))
        if page < total_pages - 1:
            nav_row.append(InlineKeyboardButton("Next ➡️", callback_data=f"mypurch_page:{page + 1}"))
        buttons.append(nav_row)
    buttons.append([InlineKeyboardButton("🛍️ Browse More Channels", callback_data="back_menu")])
    return InlineKeyboardMarkup(buttons)


def build_post_channel_keyboard(
    channels: list,
    is_free: bool = False,
    page: int = 0,
    page_size: int = ADMIN_PAGE_SIZE,
) -> InlineKeyboardMarkup:
    ordered = sorted(channels, key=lambda c: (get_channel_no(c), int(c["id"])))
    total = len(ordered)
    total_pages = max(1, (total + page_size - 1) // page_size)
    page = max(0, min(page, total_pages - 1))
    start = page * page_size
    page_channels = ordered[start : start + page_size]

    buttons = [[InlineKeyboardButton("➕ Paste New Invite Link", callback_data="post_ch:new")]]
    for c in page_channels:
        buttons.append([InlineKeyboardButton(
            f"📌 [{get_channel_admin_tag(c)}] {(c['name'] or '')[:30]}",
            callback_data=f"post_ch:{c['id']}"
        )])
    if total_pages > 1:
        nav_row = []
        if page > 0:
            nav_row.append(InlineKeyboardButton("⬅️ Prev", callback_data=f"post_ch_page:{page - 1}"))
        nav_row.append(InlineKeyboardButton(f"📄 {page + 1}/{total_pages}", callback_data="menu_noop"))
        if page < total_pages - 1:
            nav_row.append(InlineKeyboardButton("Next ➡️", callback_data=f"post_ch_page:{page + 1}"))
        buttons.append(nav_row)
    return InlineKeyboardMarkup(buttons)


# ──────────────────────────────────────────────────────────────────────────────
# MANDATORY CHANNELS (FORCE SUBSCRIBE)
# ──────────────────────────────────────────────────────────────────────────────

CHANNEL_INFO_CACHE: dict[int, dict] = {}
_UNREACHABLE_MANDATORY_UNTIL: dict[int, float] = {}


async def get_channel_info(bot: Bot, chat_id: int) -> dict:
    """Fetch title and invite link for a channel, with smart caching."""
    now = time.time()
    if chat_id in CHANNEL_INFO_CACHE:
        cached = CHANNEL_INFO_CACHE[chat_id]
        ttl = 3600.0 if cached.get("invite_link") else 600.0
        if now - cached["updated_at"] < ttl:
            return cached

    title = f"Channel {chat_id}"
    invite_link = None

    try:
        chat = await bot.get_chat(chat_id)
        if chat.title:
            title = chat.title

        if chat.invite_link:
            invite_link = chat.invite_link
        elif chat.username:
            invite_link = f"https://t.me/{chat.username}"
        else:
            try:
                invite = await bot.create_chat_invite_link(chat_id=chat_id, name="Mandatory Join")
                invite_link = invite.invite_link
            except Exception as e:
                logger.debug("Could not create invite link for %s: %s", chat_id, e)
    except Exception as exc:
        logger.warning("Could not get chat details for %s: %s (ensure bot is added as admin)", chat_id, exc)
        err_low = str(exc).lower()
        if any(k in err_low for k in ("chat not found", "not a member", "bot was kicked", "not enough rights", "forbidden")):
            _UNREACHABLE_MANDATORY_UNTIL[chat_id] = now + 60.0

    info = {
        "chat_id": chat_id,
        "title": title,
        "invite_link": invite_link,
        "updated_at": now,
    }
    CHANNEL_INFO_CACHE[chat_id] = info
    return info


async def is_user_in_channel(bot: Bot, user_id: int, chat_id: int) -> bool:
    """Check in real time if user is currently an active member/admin in the specified channel."""
    now = time.time()
    if _UNREACHABLE_MANDATORY_UNTIL.get(chat_id, 0.0) > now:
        return True

    try:
        member = await bot.get_chat_member(chat_id=chat_id, user_id=user_id)
        if member.status in (
            ChatMemberStatus.MEMBER,
            ChatMemberStatus.ADMINISTRATOR,
            ChatMemberStatus.OWNER,
        ):
            return True
        if member.status == ChatMemberStatus.RESTRICTED:
            # Restricted users who left the chat still have status=RESTRICTED with is_member=False
            return bool(getattr(member, "is_member", False))
        return False
    except Exception as exc:
        err_msg = str(exc).lower()
        if "user not found" in err_msg or "member not found" in err_msg or "participant" in err_msg:
            return False
        if any(
            k in err_msg
            for k in (
                "chat not found",
                "not a member",
                "bot was kicked",
                "not enough rights",
                "member list is inaccessible",
                "forbidden",
            )
        ):
            # Bot is not an admin in this mandatory channel yet — suppress briefly (60s) to avoid API spam
            logger.warning("Bot is not an admin in mandatory channel %s: %s", chat_id, exc)
            _UNREACHABLE_MANDATORY_UNTIL[chat_id] = now + 60.0
            return True
        return False


async def get_unjoined_mandatory_channels(bot: Bot, user_id: int, bypass_cache: bool = True) -> list[dict]:
    """Return list of mandatory channels the user has NOT joined (or has left). Admins bypass.
    Checks all mandatory channels live and concurrently via `asyncio.gather` so leaving ANY
    mandatory channel immediately blocks bot access until the user rejoins.
    """
    if is_admin(user_id) or not MANDATORY_CHANNELS:
        return []

    now = time.time()
    if not bypass_cache and _MANDATORY_CACHE_TTL > 0:
        cached = _mandatory_cache.get(user_id)
        if cached:
            ts, unjoined_cached = cached
            ttl = _MANDATORY_CACHE_TTL if not unjoined_cached else _MANDATORY_CACHE_TTL_PARTIAL
            if ttl > 0 and (now - ts) < ttl:
                return unjoined_cached

    lock = _mandatory_inflight.get(user_id)
    if lock is None:
        lock = asyncio.Lock()
        _mandatory_inflight[user_id] = lock

    async with lock:
        now = time.time()
        if not bypass_cache and _MANDATORY_CACHE_TTL > 0:
            cached = _mandatory_cache.get(user_id)
            if cached:
                ts, unjoined_cached = cached
                ttl = _MANDATORY_CACHE_TTL if not unjoined_cached else _MANDATORY_CACHE_TTL_PARTIAL
                if ttl > 0 and (now - ts) < ttl:
                    return unjoined_cached

        results = await asyncio.gather(
            *(is_user_in_channel(bot, user_id, cid) for cid in MANDATORY_CHANNELS),
            return_exceptions=True,
        )

        unjoined_cids = [
            cid for cid, joined in zip(MANDATORY_CHANNELS, results)
            if not (isinstance(joined, bool) and joined)
        ]

        if unjoined_cids:
            infos = await asyncio.gather(
                *(get_channel_info(bot, cid) for cid in unjoined_cids),
                return_exceptions=True,
            )
            unjoined = [info for info in infos if isinstance(info, dict)]
        else:
            unjoined = []

        _mandatory_cache[user_id] = (time.time(), unjoined)
        return unjoined


async def handle_mandatory_chat_member(update: Update, ctx: ContextTypes.DEFAULT_TYPE) -> None:
    """Real-time chat_member listener: immediately invalidate cache when a user leaves/joins a mandatory channel."""
    cm = update.chat_member
    if not cm or not cm.chat or cm.chat.id not in MANDATORY_CHANNELS:
        return
    affected = getattr(cm.new_chat_member, "user", None) or getattr(cm.old_chat_member, "user", None)
    if not affected:
        return
    uid = int(affected.id)
    _mandatory_cache.pop(uid, None)
    new_st = getattr(cm.new_chat_member, "status", None)
    if new_st in (ChatMemberStatus.LEFT, ChatMemberStatus.BANNED, "left", "kicked") or (
        new_st == ChatMemberStatus.RESTRICTED and not getattr(cm.new_chat_member, "is_member", False)
    ):
        logger.info("[MANDATORY] User %d left mandatory channel %d (%s).", uid, cm.chat.id, cm.chat.title or "")


def _infer_mandatory_resume_action(update: Update) -> str:
    """Determine the resume_action token to continue seamlessly after the user joins mandatory channels."""
    if update.callback_query and update.callback_query.data:
        cb_data = update.callback_query.data.strip()
        if cb_data.startswith(("view:", "getlink:", "buy:")):
            parts = cb_data.split(":", 1)
            if len(parts) == 2 and parts[1].isdigit():
                return f"c_{parts[1]}"
        if cb_data == "guide_help":
            return "help"
        return "menu"

    msg = update.effective_message
    txt = (getattr(msg, "text", None) or "").strip()
    if txt.startswith("/start"):
        parts = txt.split(maxsplit=1)
        if len(parts) == 2 and parts[1].strip():
            return parts[1].strip()[:48]
        return "start"
    if txt.startswith(("/help", "/instructions")):
        return "help"
    return "menu"


async def enforce_mandatory_channels_gate(update: Update, ctx: ContextTypes.DEFAULT_TYPE) -> None:
    """
    Global pre-handler (group=-5): enforces MANDATORY_CHANNELS on EVERY private user interaction
    (commands, text/media messages, and inline button clicks). If a user hasn't joined OR has left
    any mandatory channel, prompts them to join first and halts all downstream handlers.
    """
    if not MANDATORY_CHANNELS:
        return
    chat = update.effective_chat
    user = update.effective_user
    if not chat or not user or chat.type != "private":
        return
    if is_admin(user.id):
        return

    # Only gate user messages and inline button callbacks (allow check_sub:* through to verify)
    query = update.callback_query
    if query is None and update.effective_message is None:
        return
    if query is not None and (query.data or "").startswith("check_sub:"):
        return

    if await is_user_banned(user.id):
        deny_txt = "🚫 Access denied. You are restricted from using this bot."
        if query is not None:
            try:
                await query.answer(deny_txt, show_alert=True)
            except Exception:
                pass
        else:
            await reply_or_send_text(update, ctx, deny_txt, protect_content=True)
        raise ApplicationHandlerStop

    unjoined = await get_unjoined_mandatory_channels(ctx.bot, user.id, bypass_cache=True)
    if unjoined:
        resume_action = _infer_mandatory_resume_action(update)
        if query is not None:
            try:
                await query.answer(
                    "⚠️ Please join all mandatory channels first to use this bot!",
                    show_alert=True,
                )
            except Exception:
                pass
            await send_mandatory_channels_prompt(query, ctx, unjoined, resume_action)
        else:
            await send_mandatory_channels_prompt(update, ctx, unjoined, resume_action)
        raise ApplicationHandlerStop


def format_user_display(username: Optional[str], fallback: str = "—") -> str:
    """Format a username for display with exactly one @ prefix, or return fallback."""
    if not username:
        return fallback
    clean = str(username).strip().lstrip("@")
    return f"@{clean}" if clean else fallback


def row_get(row, key: str, default=None):
    """Safely get a value from sqlite3.Row, dict, or object without raising AttributeError."""
    if row is None:
        return default
    if isinstance(row, dict):
        return row.get(key, default)
    try:
        if key in row.keys():
            val = row[key]
            return val if val is not None else default
    except Exception:
        pass
    return default


async def reply_or_send_text(
    update: Update,
    ctx: ContextTypes.DEFAULT_TYPE,
    text: str,
    reply_markup: Optional[InlineKeyboardMarkup] = None,
    protect_content: bool = False,
    parse_mode: str = ParseMode.HTML,
):
    """Safe text sender — returns the sent Message object."""
    chat_id = update.effective_chat.id if update.effective_chat else (update.effective_user.id if update.effective_user else None)
    if update.message:
        try:
            return await update.message.reply_text(
                text=text,
                parse_mode=parse_mode,
                reply_markup=reply_markup,
                protect_content=protect_content,
            )
        except Exception:
            pass
    if chat_id:
        return await ctx.bot.send_message(
            chat_id=chat_id,
            text=text,
            parse_mode=parse_mode,
            reply_markup=reply_markup,
            protect_content=protect_content,
        )
    return None


async def reply_or_send_photo(
    update: Update,
    ctx: ContextTypes.DEFAULT_TYPE,
    photo,
    caption: str,
    reply_markup: Optional[InlineKeyboardMarkup] = None,
    protect_content: bool = False,
    parse_mode: str = ParseMode.HTML,
):
    """Safe photo sender — returns the sent Message object."""
    chat_id = update.effective_chat.id if update.effective_chat else (update.effective_user.id if update.effective_user else None)
    if update.message:
        try:
            return await update.message.reply_photo(
                photo=photo,
                caption=caption,
                parse_mode=parse_mode,
                reply_markup=reply_markup,
                protect_content=protect_content,
            )
        except Exception:
            pass
    if chat_id:
        return await ctx.bot.send_photo(
            chat_id=chat_id,
            photo=photo,
            caption=caption,
            parse_mode=parse_mode,
            reply_markup=reply_markup,
            protect_content=protect_content,
        )
    return None



async def send_mandatory_channels_prompt(
    target,
    ctx: ContextTypes.DEFAULT_TYPE,
    unjoined_channels: list[dict],
    resume_action: str = "menu"
) -> None:
    """Prompt user to join (or rejoin) all mandatory channels before using the bot."""
    keyboard_buttons = []
    text_lines = []

    for i, ch in enumerate(unjoined_channels, 1):
        raw_title = (ch.get("title") or f"Official Channel #{i}").strip()
        safe_title = html.escape(raw_title)
        link = ch.get("invite_link")
        text_lines.append(f"{i}️⃣ <b>{safe_title}</b>")
        if link:
            keyboard_buttons.append([InlineKeyboardButton(f"📢 Join {raw_title[:36]}", url=link)])

    keyboard_buttons.append([
        InlineKeyboardButton("✅ I've Joined — Verify & Continue", callback_data=f"check_sub:{resume_action}")
    ])

    text = (
        "<blockquote><b>🛡️ MANDATORY CHANNELS REQUIRED 🛡️</b></blockquote>\n"
        "<blockquote>👋 To use this bot and access private channels, you must join and stay subscribed to all required channels below:\n\n"
        + "\n".join(text_lines) + "\n"
        "──────────────────────────\n"
        "⚠️ <i>If you left any of these channels, please rejoin them first to restore access.</i>\n\n"
        "📌 <b>HOW TO UNLOCK:</b>\n"
        "1️⃣ Tap each <b>📢 Join</b> button above and join the channel\n"
        "2️⃣ Return here and tap <b>'✅ I've Joined — Verify &amp; Continue'</b></blockquote>"
    )

    markup = InlineKeyboardMarkup(keyboard_buttons)

    # 1. Direct CallbackQuery
    if hasattr(target, "edit_message_text"):
        msg_obj = getattr(target, "message", None)
        if getattr(msg_obj, "has_protected_content", False):
            try:
                await target.edit_message_text(text, parse_mode=ParseMode.HTML, reply_markup=markup)
                return
            except Exception:
                pass
        elif msg_obj is not None:
            try:
                await msg_obj.delete()
            except Exception:
                pass

    # 2. Update object with callback_query
    if hasattr(target, "callback_query") and target.callback_query:
        cb_msg = getattr(target.callback_query, "message", None)
        if getattr(cb_msg, "has_protected_content", False):
            try:
                await target.callback_query.edit_message_text(text, parse_mode=ParseMode.HTML, reply_markup=markup)
                return
            except Exception:
                pass
        elif cb_msg is not None:
            try:
                await cb_msg.delete()
            except Exception:
                pass

    # 3. Private DM Message object (send directly to user ID with protect_content=True)
    user_id = None
    if hasattr(target, "from_user") and target.from_user:
        user_id = target.from_user.id
    elif hasattr(target, "effective_user") and target.effective_user:
        user_id = target.effective_user.id

    chat_id = user_id
    if not chat_id:
        if hasattr(target, "effective_chat") and target.effective_chat:
            chat_id = target.effective_chat.id
        elif hasattr(target, "chat_id") and target.chat_id:
            chat_id = target.chat_id

    if chat_id:
        await ctx.bot.send_message(
            chat_id=chat_id,
            text=text,
            parse_mode=ParseMode.HTML,
            reply_markup=markup,
            protect_content=True,
            disable_web_page_preview=True,
        )


async def cb_check_subscription(update: Update, ctx: ContextTypes.DEFAULT_TYPE) -> None:
    """Callback when user taps 'I've Joined — Verify & Continue'."""
    query = update.callback_query
    user_id = query.from_user.id
    data = query.data
    resume_action = data.split(":", 1)[1] if ":" in data else "menu"

    if await is_user_banned(user_id):
        await query.answer("🚫 Access denied. You are restricted from using this bot.", show_alert=True)
        return

    unjoined = await get_unjoined_mandatory_channels(ctx.bot, user_id, bypass_cache=True)
    if unjoined:
        await query.answer(
            f"❌ Still missing {len(unjoined)} mandatory channel(s)! Please join ALL channels above first.",
            show_alert=True,
        )
        await send_mandatory_channels_prompt(query, ctx, unjoined, resume_action)
        return

    await query.answer("🎉 Verified! All mandatory channels joined — access unlocked.", show_alert=True)
    try:
        await query.message.delete()
    except Exception:
        pass

    if resume_action.startswith("q_"):
        try:
            queue_id = int(resume_action.split("_")[1])
            return await handle_start_queue_link(update, ctx, queue_id)
        except Exception as exc:
            logger.error("Error resuming queue link %s: %s", resume_action, exc)
    elif resume_action.startswith("buy_") or resume_action.startswith("post_") or resume_action.startswith("free_"):
        try:
            post_id = int(resume_action.split("_")[1])
            return await handle_start_buy_post(update, ctx, post_id)
        except Exception as exc:
            logger.error("Error resuming post %s: %s", resume_action, exc)
    elif resume_action.startswith("c_"):
        try:
            channel_id = int(resume_action.split("_")[1])
            return await handle_start_buy_channel(update, ctx, channel_id)
        except Exception as exc:
            logger.error("Error resuming channel %s: %s", resume_action, exc)
    elif resume_action == "help":
        return await cmd_help(update, ctx)
    elif resume_action == "mypurchases":
        return await cmd_mypurchases(update, ctx)
    elif resume_action == "start":
        return await cmd_start(update, ctx)

    return await cmd_menu(update, ctx)


async def cmd_mandatory(update: Update, ctx: ContextTypes.DEFAULT_TYPE) -> None:
    """Admin command: view status of mandatory channels."""
    if not is_admin(update.effective_user.id):
        return

    lines = ["🔒 <b>Configured Mandatory Channels:</b>\n"]
    for i, cid in enumerate(MANDATORY_CHANNELS, 1):
        info = await get_channel_info(ctx.bot, cid)
        title = info.get("title") or f"Channel {cid}"
        link = info.get("invite_link") or "None"
        try:
            member = await ctx.bot.get_chat_member(chat_id=cid, user_id=ctx.bot.id)
            is_adm = member.status in (ChatMemberStatus.ADMINISTRATOR, ChatMemberStatus.OWNER)
            status_emoji = "✅ Bot is Admin" if is_adm else "⚠️ Bot is Member (not admin)"
        except Exception as exc:
            status_emoji = f"❌ Error: {exc}"

        lines.append(
            f"{i}️⃣ <b>{title}</b>\n"
            f"   • ID: <code>{cid}</code>\n"
            f"   • Status: {status_emoji}\n"
            f"   • Link: {link}\n"
        )

    lines.append(
        "💡 <i>Tip: For any channel showing 'Chat not found', please make sure this bot is added "
        "as an Administrator with 'Post Messages' and 'Invite Users via Link' permissions.</i>"
    )

    await reply_or_send_text(update, ctx, "\n".join(lines), parse_mode=ParseMode.HTML)


# ──────────────────────────────────────────────────────────────────────────────
# COMMON
# ──────────────────────────────────────────────────────────────────────────────

async def _resolve_private_join_url(
    bot: Bot,
    user_id: int,
    channel_name: str,
    fallback_link: str,
    *,
    channel_id: Optional[int] = None,
    chat_id: Optional[str] = None,
) -> tuple[str, bool]:
    """
    Resolve the private join URL for an authorized bot user:
    - Records free user access in `user_channel_access`.
    - When `chat_id` is configured on the channel (and bot is admin), creates a
      personal 15-minute expiring Join-Request invite link (`creates_join_request=True`)
      so non-bot users cannot use it even if leaked.
    - Otherwise returns the private stored link.
    """
    clean_link = (fallback_link or "").strip()
    if channel_id is not None:
        try:
            await asyncio.to_thread(db.grant_free_access, DB_PATH, int(user_id), int(channel_id))
        except Exception as exc:
            logger.debug("Could not record free access for user %d channel %s: %s", user_id, channel_id, exc)

    if chat_id:
        try:
            try:
                target_chat_id = int(chat_id)
            except (ValueError, TypeError):
                target_chat_id = chat_id
            invite = await bot.create_chat_invite_link(
                chat_id=target_chat_id,
                name=f"BotUser_{user_id}_{int(time.time())}",
                creates_join_request=True,
                expire_date=int(time.time()) + 900,
            )
            logger.info("Generated private join-request link for bot user %d in chat %s", user_id, chat_id)
            return invite.invite_link, True
        except Exception as exc:
            logger.warning("Could not create join-request link for chat %s: %s (falling back to stored link)", chat_id, exc)

    return clean_link, False


async def send_protected_channel_link(bot: Bot, user_id: int, channel: db.sqlite3.Row) -> None:
    """
    Deliver a free private channel link directly to `user_id` with `protect_content=True`
    (not forwardable, text not copiable, preview disabled, bot-users only).
    """
    ch_id = int(channel["id"])
    ch_no = get_channel_no(channel)
    join_url, is_join_req = await _resolve_private_join_url(
        bot,
        user_id,
        channel["name"] or f"VIP Channel #{ch_no}",
        channel["link"] or "",
        channel_id=ch_id,
        chat_id=row_get(channel, "chat_id"),
    )
    text, keyboard = build_bot_channel_delivery_card(
        channel_name=channel["name"] or f"VIP Channel #{ch_no}",
        join_url=join_url,
        channel_number=ch_no,
        is_join_request=is_join_req,
    )
    await bot.send_message(
        chat_id=user_id,
        text=text,
        parse_mode=ParseMode.HTML,
        protect_content=True,
        disable_web_page_preview=True,
        reply_markup=keyboard,
    )


# ──────────────────────────────────────────────────────────────────────────────
# IST DAY/NIGHT BATCH LINK QUEUE AUTO-POSTER (Free Private Bot-Only Delivery)
# ──────────────────────────────────────────────────────────────────────────────

_QUEUE_POST_LOCK = asyncio.Lock()


def is_ist_daytime(ist_dt: datetime) -> bool:
    """Return True during configured India Time (IST) daytime hours (default 07:00–22:59 IST)."""
    h = ist_dt.hour
    start = AUTO_POST_DAY_START_HOUR
    night = AUTO_POST_NIGHT_START_HOUR
    if start == night:
        return True
    if start < night:
        return start <= h < night
    return h >= start or h < night


def get_auto_post_day_interval_minutes() -> int:
    raw = db.get_setting(DB_PATH, "auto_post_day_interval_minutes")
    if raw and str(raw).strip().isdigit():
        return max(1, int(str(raw).strip()))
    return max(1, AUTO_POST_DAY_INTERVAL_MINUTES)


def get_auto_post_night_interval_minutes() -> int:
    raw = db.get_setting(DB_PATH, "auto_post_night_interval_minutes")
    if raw and str(raw).strip().isdigit():
        return max(1, int(str(raw).strip()))
    return max(1, AUTO_POST_NIGHT_INTERVAL_MINUTES)


def get_auto_post_interval_info(now_ts: Optional[float] = None) -> tuple[int, str, datetime]:
    """
    Return `(interval_minutes, period_label, ist_datetime)` for the given UTC epoch timestamp.
    - Daytime IST (default 07:00–22:59 IST): `AUTO_POST_DAY_INTERVAL_MINUTES` (default 60 min = 1 hour)
    - Nighttime IST (default 23:00–06:59 IST): `AUTO_POST_NIGHT_INTERVAL_MINUTES` (default 180 min = 3 hours)
    """
    ts = time.time() if now_ts is None else now_ts
    ist_now = datetime.fromtimestamp(ts, tz=IST_TZ)
    if is_ist_daytime(ist_now):
        return get_auto_post_day_interval_minutes(), "Day", ist_now
    return get_auto_post_night_interval_minutes(), "Night", ist_now


def get_auto_post_interval_minutes(now_ts: Optional[float] = None) -> int:
    mins, _, _ = get_auto_post_interval_info(now_ts)
    return mins


def format_interval_label(minutes: int) -> str:
    """Format an auto-post interval cleanly (e.g. 60 -> '1 hour (60 min)', 180 -> '3 hours (180 min)')."""
    mins = max(1, int(minutes))
    if mins >= 60 and mins % 60 == 0:
        hrs = mins // 60
        unit = "hour" if hrs == 1 else "hours"
        return f"{hrs} {unit} ({mins} min)"
    if mins > 60:
        hrs, rem = divmod(mins, 60)
        return f"{hrs}h {rem}m ({mins} min)"
    return f"{mins} min"


def format_short_interval(minutes: int) -> str:
    """Compact interval label (e.g. 60 -> '1h', 180 -> '3h', 90 -> '1h 30m')."""
    mins = max(1, int(minutes))
    if mins >= 60 and mins % 60 == 0:
        return f"{mins // 60}h"
    if mins > 60:
        hrs, rem = divmod(mins, 60)
        return f"{hrs}h {rem}m"
    return f"{mins}m"


def format_schedule_summary() -> str:
    """Human-readable IST Day/Night schedule summary."""
    day_m = get_auto_post_day_interval_minutes()
    night_m = get_auto_post_night_interval_minutes()
    return (
        f"☀️ Day ({AUTO_POST_DAY_START_HOUR:02d}:00–{AUTO_POST_NIGHT_START_HOUR:02d}:00 IST): "
        f"every <b>{format_interval_label(day_m)}</b> • "
        f"🌙 Night ({AUTO_POST_NIGHT_START_HOUR:02d}:00–{AUTO_POST_DAY_START_HOUR:02d}:00 IST): "
        f"every <b>{format_interval_label(night_m)}</b>"
    )


def is_auto_post_enabled() -> bool:
    raw = (db.get_setting(DB_PATH, "auto_post_enabled", "1") or "1").strip().lower()
    return raw not in ("0", "false", "no", "off", "paused")


async def _notify_admins_queue_alert(bot: Bot, text: str) -> None:
    for aid in get_admin_ids():
        try:
            await bot.send_message(
                chat_id=aid,
                text=text,
                parse_mode=ParseMode.HTML,
                disable_web_page_preview=True,
            )
        except Exception as exc:
            logger.debug("Could not send queue alert to admin %d: %s", aid, exc)


async def publish_queued_link(
    bot: Bot,
    queue_id: Optional[int] = None,
) -> tuple[bool, str, Optional[dict]]:
    """
    Process and publish one numbered link from `link_queue` to the Main Channel:
      1. Inspects the channel automatically to verify it is active and extract Channel Name.
      2. Syncs the canonical `channels` record (`price_inr = 0.0`) so /menu & monitor stay updated.
      3. Posts to Main Channel with spotlight Channel Name and deep-link buttons opening the bot
         (?start=c_<channel_id>) where verified bot users receive the private protected link.

    Returns (ok, status_message, info_dict_or_None).
    """
    async with _QUEUE_POST_LOCK:
        row = (
            await asyncio.to_thread(db.get_queue_link_by_id, DB_PATH, queue_id)
            if queue_id is not None
            else await asyncio.to_thread(db.get_next_pending_queue_link, DB_PATH)
        )
        if not row:
            return False, "No pending links in queue. Use /add_links to add a batch of links.", None

        qid = int(row["id"])
        raw_link = (row["link"] or "").strip()
        default_main = await asyncio.to_thread(db.get_setting, DB_PATH, "main_channel_id") or MAIN_CHANNEL_ID
        if not default_main:
            return False, "No Main Channel configured. Use /setmainchannel first.", None

        # Check if we already have this link in `channels` to reuse any stored media_counts if needed
        existing_ch = await asyncio.to_thread(db.get_channel_by_link, DB_PATH, raw_link)
        existing_name = (
            row_get(row, "channel_name")
            or (existing_ch["name"] if existing_ch else "")
            or ""
        )
        existing_media = (existing_ch["media_counts"] if existing_ch else "") or ""

        # 1. Inspect channel automatically (public t.me/s/ + Telethon MTProto for private invites)
        details = await inspector.fetch_channel_details(
            raw_link,
            bot=bot,
            alive_checker=check_channel_link_alive,
            existing_name=existing_name,
            existing_media=existing_media,
        )
        clean_link = details.get("clean_link") or raw_link

        if not details.get("is_alive", True):
            reason = str(details.get("status_reason") or "Expired or banned")
            reason_low = reason.lower()
            is_transient = any(
                k in reason_low
                for k in ("rate limit", "connection error", "busy", "timeout", "timed out", "throttling")
            )
            if is_transient:
                logger.warning("[QUEUE POSTER] Transient error checking #%d (%s): %s — will retry.", qid, clean_link, reason)
                return False, f"Transient check error on #{qid}: {reason}", None

            await asyncio.to_thread(db.delete_queue_link, DB_PATH, qid)
            logger.warning("[QUEUE POSTER] Auto-deleted expired queued link #%d (%s): %s", qid, clean_link, reason)
            asyncio.create_task(
                _notify_admins_queue_alert(
                    bot,
                    f"🗑️ <b>Expired Queued Link #{qid} Deleted Automatically</b>\n\n"
                    f"🔗 <code>{html.escape(clean_link)}</code>\n"
                    f"❌ <b>Reason:</b> <i>{html.escape(reason)}</i>\n"
                    f"<i>Moving on to the next active link in queue.</i>",
                )
            )
            return False, f"EXPIRED:#{qid}:{reason}", None

        ch_name = (details.get("name") or f"VIP Channel #{qid}").strip()
        videos_str = str(details.get("videos") or row_get(row, "videos_count") or "").strip()
        photos_str = str(details.get("photos") or row_get(row, "photos_count") or "").strip()
        subs_str = str(details.get("subscribers") or row_get(row, "subscribers") or "").strip()
        media_summary = details.get("media_counts") or inspector.format_media_counts_summary(photos_str, videos_str)

        # 2. Ensure a canonical `channels` row exists & obtain the ONE shared `channel_no` (#1, #2, ...)
        #    Note: Newly created rows start with `is_active=0` until the Telegram send succeeds so a
        #    failed send never leaks an unposted channel into /menu or wastes a channel # tag on retry.
        admin_owner = int(row_get(row, "added_by") or (ADMIN_IDS[0] if ADMIN_IDS else 0))
        was_existing_active = bool(existing_ch and row_get(existing_ch, "is_active", 0))
        if existing_ch:
            channel_id = int(existing_ch["id"])
            ch_no = await asyncio.to_thread(db.ensure_channel_number, DB_PATH, channel_id)
            ch_updates: dict = {"name": ch_name, "link": clean_link, "price_inr": 0.0}
            if media_summary:
                ch_updates["media_counts"] = media_summary
            await asyncio.to_thread(db.update_channel, DB_PATH, channel_id, **ch_updates)
        else:
            channel_id = await asyncio.to_thread(
                db.add_channel,
                DB_PATH,
                ch_name,
                clean_link,
                0.0,
                "🌟 Exclusive VIP Channel • 100% Free Private Protected Access (Bot Users Only)",
                admin_owner,
                None,
                media_summary or None,
            )
            ch_no = await asyncio.to_thread(db.ensure_channel_number, DB_PATH, channel_id)
            await asyncio.to_thread(db.update_channel, DB_PATH, channel_id, is_active=0)

        if re.match(r"^(?:VIP\s*)?Channel\s*#?\d+$", ch_name, re.IGNORECASE):
            ch_name = f"VIP Channel #{ch_no}"
            await asyncio.to_thread(db.update_channel, DB_PATH, channel_id, name=ch_name)

        # 3. Build attractive Main Channel post using the canonical `#ch_no` & deep link `?start=c_<channel_id>`
        post_text = build_channel_post_caption(ch_name, videos_str, photos_str, channel_number=ch_no)
        deep_link = f"https://t.me/{BOT_USERNAME}?start=c_{channel_id}"
        post_markup = build_channel_post_keyboard(deep_link, channel_number=ch_no)

        try:
            try:
                target_chat_id = int(default_main)
            except (ValueError, TypeError):
                target_chat_id = default_main

            sent_msg = await bot.send_message(
                chat_id=target_chat_id,
                text=post_text,
                parse_mode=ParseMode.HTML,
                reply_markup=post_markup,
                disable_web_page_preview=True,
            )
        except Exception as send_exc:
            logger.error("[QUEUE POSTER] Failed posting Channel #%d (Q#%d) to %s: %s", ch_no, qid, default_main, send_exc)
            return False, f"Failed to post to {default_main}: {send_exc}", None

        if not was_existing_active:
            await asyncio.to_thread(db.update_channel, DB_PATH, channel_id, is_active=1)
        invalidate_channel_cache()

        now_iso = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
        await asyncio.to_thread(
            db.update_queue_link,
            DB_PATH,
            qid,
            link=clean_link,
            channel_name=ch_name,
            videos_count=videos_str,
            photos_count=photos_str,
            subscribers=subs_str,
            status="posted",
            target_channel=str(default_main),
            channel_msg_id=sent_msg.message_id,
            channel_id=channel_id,
            channel_no=ch_no,
            error_note="",
            posted_at=now_iso,
        )
        # Also log in `posts` so /delpost & 10-min monitor know the Main Channel message ID
        try:
            await asyncio.to_thread(
                db.create_post,
                DB_PATH,
                admin_owner,
                channel_id,
                ch_name,
                "",
                None,
                0.0,
                str(default_main),
                sent_msg.message_id,
                None,
            )
        except Exception:
            pass

        await asyncio.to_thread(db.set_setting, DB_PATH, "last_queue_post_ts", str(int(time.time())))

        info = {
            "queue_id": qid,
            "channel_id": channel_id,
            "channel_no": ch_no,
            "channel_name": ch_name,
            "videos": videos_str,
            "photos": photos_str,
            "target": str(default_main),
            "msg_id": sent_msg.message_id,
            "source": details.get("source", ""),
        }
        logger.info(
            "[QUEUE POSTER] Posted Channel #%d (Q#%d, id=%d) '%s' to %s (Msg #%d) | Mode=Free-Private",
            ch_no, qid, channel_id, ch_name,
            default_main, sent_msg.message_id,
        )
        return True, f"Posted Channel #{ch_no} to {default_main} (Msg #{sent_msg.message_id})", info


async def hourly_link_queue_poster_worker(bot: Bot) -> None:
    """
    Background scheduler: posts queued links from `link_queue` one by one using
    India Time (IST) Day/Night intervals (default: Day 60m = 1h, Night 180m = 3h).
    Persists `last_queue_post_ts` in SQLite settings so restarts never double-post.
    """
    active_min, period_lbl, ist_now = get_auto_post_interval_info()
    logger.info(
        "Batch Link Queue Auto-Poster started (IST=%s [%s], active=%s, day=%s [%02d:00–%02d:00], night=%s, Telethon=%s).",
        ist_now.strftime("%H:%M"),
        period_lbl,
        format_interval_label(active_min),
        format_short_interval(get_auto_post_day_interval_minutes()),
        AUTO_POST_DAY_START_HOUR,
        AUTO_POST_NIGHT_START_HOUR,
        format_short_interval(get_auto_post_night_interval_minutes()),
        "ON" if inspector.is_telethon_configured() else "web-fallback",
    )
    # Short startup settle delay so bot profile & DB are fully initialized
    await asyncio.sleep(15)

    while True:
        try:
            if is_auto_post_enabled():
                next_item = await asyncio.to_thread(db.get_next_pending_queue_link, DB_PATH)
                if next_item:
                    now_ts = time.time()
                    interval_sec = get_auto_post_interval_minutes(now_ts) * 60
                    last_ts_raw = await asyncio.to_thread(db.get_setting, DB_PATH, "last_queue_post_ts", "0")
                    try:
                        last_ts = float(last_ts_raw or 0)
                    except ValueError:
                        last_ts = 0.0

                    if (now_ts - last_ts) >= interval_sec:
                        # Try up to 5 items in a cycle if expired links are skipped
                        for _ in range(5):
                            ok, msg, _ = await publish_queued_link(bot)
                            if ok:
                                break
                            if msg.startswith("EXPIRED:"):
                                await asyncio.sleep(2)
                                continue
                            # Transient error or missing target: stop and retry next tick
                            break
            await asyncio.sleep(30)
        except asyncio.CancelledError:
            logger.info("Batch Link Queue Auto-Poster stopped.")
            break
        except Exception as exc:
            logger.error("Error in hourly_link_queue_poster_worker: %s", exc)
            await asyncio.sleep(60)

# ── Channel Link Periodic Health Monitor & Safe Deactivation ─────────────────

# In-memory consecutive failure counter: {channel_id: fail_count}
_channel_consecutive_failures: dict[int, int] = {}
# Positive cache of recently verified working channel links: {channel_id: verified_at_ts}
_LINK_ALIVE_CACHE: dict[int, float] = {}


# In-memory cache of OCR results per Telegram photo file_id: {file_id: (channel_name, media_counts)}
_IMAGE_OCR_CACHE: dict[str, tuple[str, str]] = {}
_OCR_NOISE_WORDS = {
    "media", "links", "files", "voice", "gifs", "music", "members",
    "subscribers", "rec", "4g", "5g", "lte", "volte", "wifi",
}


def parse_channel_header_ocr_text(ocr_text: str) -> tuple[str, str]:
    """
    Parse OCR text from a Telegram channel screenshot header.
    Returns (channel_name, media_counts_str) e.g. ('福利精选中心', '11642 photos, 28905 videos')
    or ('White couple', '730 videos').
    """
    if not ocr_text:
        return "", ""

    clean_lines: list[str] = []
    for raw_line in ocr_text.splitlines():
        line = raw_line.strip()
        if not line:
            continue
        if line.startswith("[Note:") or "ocr.space" in line.lower():
            continue
        # Strip leading back-arrow symbols from mobile header
        line = re.sub(r"^[←⬅<«\-—•*+~|\\/:\s]+", "", line).strip()
        if not line:
            continue
        clean_lines.append(line)

    media_line_idx: Optional[int] = None
    photos_str = ""
    videos_str = ""
    inline_title_prefix = ""

    for idx, line in enumerate(clean_lines):
        m_p = re.search(
            r"(\d[\d,\s.]*[kKmM]?)\s*(?:photos?|p[hH]?[oO0][tT][oO0]s?|pics?)\b"
            r"|\b(?:photos?|pics?)\s*[:\-]?\s*(\d[\d,\s.]*[kKmM]?)",
            line,
            re.IGNORECASE,
        )
        m_v = re.search(
            r"(\d[\d,\s.]*[kKmM]?)\s*(?:videos?|v[iI1l!|]?[dD][eEcC0oO][oO0]?s?|vids?)\b"
            r"|\b(?:videos?|vids?)\s*[:\-]?\s*(\d[\d,\s.]*[kKmM]?)",
            line,
            re.IGNORECASE,
        )
        if m_p or m_v:
            media_line_idx = idx
            if m_p:
                raw_p = m_p.group(1) or m_p.group(2) or ""
                photos_str = re.sub(r"[\s,]+", "", raw_p)
            if m_v:
                raw_v = m_v.group(1) or m_v.group(2) or ""
                videos_str = re.sub(r"[\s,]+", "", raw_v)
            first_pos = min(
                [m.start() for m in (m_p, m_v) if m is not None],
                default=0,
            )
            if first_pos > 1:
                cand_prefix = line[:first_pos].strip(" ,•-—:|")
                if len(cand_prefix) >= 2 and not cand_prefix.isdigit():
                    inline_title_prefix = cand_prefix
            break

    parts: list[str] = []
    if photos_str:
        parts.append(f"{photos_str} photos")
    if videos_str:
        parts.append(f"{videos_str} videos")
    media_counts = ", ".join(parts)

    def _is_valid_title_line(candidate: str) -> bool:
        c = candidate.strip()
        if len(c) < 2:
            return False
        if c.lower() in _OCR_NOISE_WORDS:
            return False
        # Skip pure clock times or battery percentages (e.g. "20:10", "98%")
        if re.match(r"^\d{1,2}:\d{2}(?:\s*[APap][Mm])?$", c):
            return False
        if re.match(r"^\d{1,3}%$", c):
            return False
        if re.match(r"^[\d\s,.:;+\-*/=%]+$", c):
            return False
        return True

    extracted_name = ""
    if media_line_idx is not None and media_line_idx > 0:
        for i in range(media_line_idx - 1, -1, -1):
            if _is_valid_title_line(clean_lines[i]):
                extracted_name = clean_lines[i]
                break

    if not extracted_name and inline_title_prefix and _is_valid_title_line(inline_title_prefix):
        extracted_name = inline_title_prefix

    if not extracted_name and media_line_idx is None:
        for line in clean_lines[:3]:
            if _is_valid_title_line(line):
                extracted_name = line
                break

    return extracted_name[:80].strip(), media_counts


_TESSERACT_CHECKED = False


def _ensure_local_tesseract_sync() -> Optional[str]:
    """Return path to local tesseract binary; auto-install on Ubuntu Linux if missing."""
    global _TESSERACT_CHECKED
    path = shutil.which("tesseract")
    if path:
        return path
    for win_cand in (
        r"C:\Program Files\Tesseract-OCR\tesseract.exe",
        r"C:\Program Files (x86)\Tesseract-OCR\tesseract.exe",
    ):
        if os.path.isfile(win_cand):
            return win_cand

    if not _TESSERACT_CHECKED and sys.platform.startswith("linux"):
        _TESSERACT_CHECKED = True
        try:
            subprocess.run(
                ["sudo", "-n", "apt-get", "update", "-qq"],
                stdout=subprocess.DEVNULL,
                stderr=subprocess.DEVNULL,
                timeout=30,
            )
            subprocess.run(
                ["sudo", "-n", "apt-get", "install", "-y", "-qq", "tesseract-ocr"],
                stdout=subprocess.DEVNULL,
                stderr=subprocess.DEVNULL,
                timeout=60,
            )
        except Exception:
            pass
        return shutil.which("tesseract")

    _TESSERACT_CHECKED = True
    return None


def _run_local_tesseract_sync(raw_bytes: bytes) -> str:
    """Run local tesseract CLI on enhanced dark/light full image variants (offline, zero rate limits)."""
    tess_bin = _ensure_local_tesseract_sync()
    if not tess_bin:
        return ""
    try:
        im = Image.open(io.BytesIO(raw_bytes)).convert("L")
        w, h = im.size
        if max(w, h) > 1200:
            scale = 1200.0 / max(w, h)
            im_up = im.resize((max(1, int(w * scale)), max(1, int(h * scale))), Image.LANCZOS)
        elif max(w, h) < 700:
            im_up = im.resize((w * 2, h * 2), Image.LANCZOS)
        else:
            im_up = im
        # Invert dark-mode screenshot (white/grey text on dark background -> dark text on light background)
        im_inv = ImageOps.autocontrast(ImageOps.invert(im_up))

        collected: list[str] = []
        for variant in (im_inv, ImageOps.autocontrast(im_up)):
            buf = io.BytesIO()
            variant.save(buf, format="PNG")
            proc = subprocess.run(
                [tess_bin, "stdin", "stdout", "--psm", "6"],
                input=buf.getvalue(),
                stdout=subprocess.PIPE,
                stderr=subprocess.DEVNULL,
                timeout=12,
            )
            txt = proc.stdout.decode("utf-8", errors="ignore").strip()
            if txt:
                collected.append(txt)
                _, media = parse_channel_header_ocr_text(txt)
                if media:
                    break
        return "\n".join(collected)
    except Exception:
        return ""


async def _ocr_image_bytes(img_bytes: bytes) -> str:
    """Extract text from image bytes using local Tesseract first, then OCR.space HTTP API fallback."""
    local_text = await asyncio.to_thread(_run_local_tesseract_sync, img_bytes)
    if local_text:
        _, local_media = parse_channel_header_ocr_text(local_text)
        if local_media:
            return local_text

    b64 = "data:image/jpeg;base64," + base64.b64encode(img_bytes).decode("ascii")
    api_key = os.getenv("OCR_SPACE_API_KEY", "helloworld").strip() or "helloworld"
    for engine in ("2", "1"):
        try:
            resp = await _ASYNC_HTTP_CLIENT.post(
                "https://api.ocr.space/parse/image",
                data={
                    "apikey": api_key,
                    "base64Image": b64,
                    "OCREngine": engine,
                },
                timeout=18.0,
            )
            if resp.status_code != 200:
                continue
            data = resp.json()
            if data.get("IsErroredOnProcessing"):
                continue
            results = data.get("ParsedResults") or []
            if results and isinstance(results, list):
                remote_txt = str(results[0].get("ParsedText") or "").strip()
                if remote_txt:
                    return f"{remote_txt}\n{local_text}".strip() if local_text else remote_txt
        except Exception:
            continue
    return local_text


def _prepare_image_crops_for_ocr(raw_bytes: bytes) -> list[bytes]:
    """
    Prepare full image JPEG payload for OCR (keeping the entire screenshot so photo/video
    counts in the middle of Channel Info screens are never cropped out).
    """
    im = Image.open(io.BytesIO(raw_bytes)).convert("RGB")
    w, h = im.size

    if max(w, h) > 1400:
        scale = 1400.0 / max(w, h)
        im = im.resize((max(1, int(w * scale)), max(1, int(h * scale))), Image.LANCZOS)

    buf_full = io.BytesIO()
    im.save(buf_full, format="JPEG", quality=88)
    return [buf_full.getvalue()]


async def extract_channel_metadata_from_file_id(bot, photo_file_id: str) -> tuple[str, str]:
    """
    Download Telegram photo by file_id and extract (channel_name, media_counts) via OCR.
    Returns ('', '') if photo cannot be processed.
    """
    if not bot or not photo_file_id:
        return "", ""
    clean_fid = str(photo_file_id).split("-100")[0].strip()
    if not clean_fid.startswith("AgAC"):
        return "", ""

    if clean_fid in _IMAGE_OCR_CACHE:
        return _IMAGE_OCR_CACHE[clean_fid]

    try:
        tg_file = await bot.get_file(clean_fid)
        raw_bytearray = await tg_file.download_as_bytearray()
        raw_bytes = bytes(raw_bytearray)
        payloads = await asyncio.to_thread(_prepare_image_crops_for_ocr, raw_bytes)

        best_name = ""
        best_media = ""
        for payload in payloads:
            ocr_text = await _ocr_image_bytes(payload)
            name, media = parse_channel_header_ocr_text(ocr_text)
            if name and not best_name:
                best_name = name
            if media and not best_media:
                best_media = media
            if best_name and best_media:
                break

        if best_name or best_media:
            _IMAGE_OCR_CACHE[clean_fid] = (best_name, best_media)
            logger.info(
                "[IMAGE OCR] Extracted from %s -> name=%r, media=%r",
                clean_fid[:24], best_name, best_media,
            )
        return best_name, best_media
    except Exception as exc:
        logger.warning("[IMAGE OCR] Could not extract metadata from %s: %s", clean_fid[:24], exc)
        return "", ""


def extract_clean_title_from_alive_detail(detail: str) -> str:
    """Extract clean channel title from check_channel_link_alive detail string."""
    if not detail:
        return ""
    cleaned = re.sub(
        r"\s*\((?:\d[\d\s,]*\s*(?:subscribers?|members?|online)[^)]*|18\+\s*Sensitive\s*Content|Active)\)\s*$",
        "",
        detail,
        flags=re.I,
    ).strip()
    if cleaned.lower() in (
        "active", "active (invite link valid)", "active (telegram invite page)",
        "join group chat on telegram", "telegram", "18+", "sensitive content",
    ) or cleaned.lower().startswith("active ("):
        return ""
    return cleaned


_GENERIC_TG_PAGE_TITLES = {
    "not available",
    "unavailable",
    "join group chat on telegram",
    "telegram",
    "channel not found",
    "group not found",
}

_ADULT_RESTRICTION_REASONS = {"porno", "porn", "sensitive", "adult", "nsfw", "18+", "age"}


def _extract_floodwait_cooldown(detail: str) -> Optional[int]:
    """Parse FloodWait duration (in seconds) from an MTProto rate-limit message if present."""
    m = re.search(r"floodwait\s+(\d+)\s*s", detail or "", re.IGNORECASE)
    if m:
        return max(60, int(m.group(1)) + 15)
    return None


def _normalize_tg_html_text(raw_html: str) -> str:
    """Unescape HTML entities, normalize curly apostrophes and collapse whitespace to lowercase."""
    if not raw_html:
        return ""
    unescaped = html.unescape(raw_html)
    norm = re.sub(r"[\u2018\u2019`´]", "'", unescaped)
    return re.sub(r"\s+", " ", norm).lower()


def _is_telegram_adult_sensitive_notice(raw_html: str) -> bool:
    """
    Detect Telegram's 18+ / sensitive / adult content warning or filter notice
    (e.g. '18+ This chat may contain sensitive content suitable only for adults.
    Do you still want to view it? Always show 18+ media / View Anyway', or
    web-preview 'used to spread pornographic content').
    Channels showing these notices ARE ACTIVE/LIVE — never expired or ToS-banned.
    """
    norm = _normalize_tg_html_text(raw_html)
    if not norm:
        return False

    direct_phrases = (
        "may contain sensitive content",
        "sensitive content suitable only for adults",
        "suitable only for adults",
        "always show 18+ media",
        "show 18+ media",
        "contains sensitive content",
        "marked as sensitive",
        "spread pornographic content",
        "pornographic content",
        "contains pornographic",
        "contains adult content",
        "adult-only content",
        "adults-only content",
        "nsfw content",
    )
    if any(p in norm for p in direct_phrases):
        return True

    # Combined signals from Telegram's 18+ / sensitive modal or preview gates
    if "18+" in norm and any(k in norm for k in ("sensitive", "adults", "view anyway", "media", "age-restricted", "age restricted")):
        return True
    if "sensitive content" in norm and any(k in norm for k in ("this chat", "this channel", "this group", "adults", "view it", "view anyway", "can't be displayed", "cannot be displayed")):
        return True
    if ("adult content" in norm or "age-restricted" in norm or "age restricted" in norm) and any(
        k in norm for k in ("this chat", "this channel", "this group", "can't be displayed", "cannot be displayed", "18+", "view anyway")
    ):
        return True

    return False


def _detect_telegram_ban_reason(raw_html: str, *, allow_web_porn_notice: bool = True) -> str:
    """
    Detect Telegram Terms of Service bans, copyright/law blocks, and unavailable notices
    after unescaping HTML entities (e.g. &#39;, &rsquo;) and normalizing apostrophes.
    Explicitly treats 18+ / sensitive / pornographic content warnings as ACTIVE (returns '').
    Returns a human-readable dead reason string, or '' if no ban notice is detected.
    """
    norm = _normalize_tg_html_text(raw_html)
    if not norm:
        return ""

    # 1. Hard Terms of Service / permanent bans (always dead on any surface)
    if (
        "violated telegram's terms of service" in norm
        or "violated telegrams terms of service" in norm
        or "violated telegram" in norm
        or (
            "terms of service" in norm
            and any(k in norm for k in ("can't be displayed", "cannot be displayed", "not available", "violated", "blocked"))
        )
    ):
        return "Not available: Violated Telegram's Terms of Service"

    if "copyright infringement" in norm or "violated copyright" in norm:
        return "Not available: Blocked for copyright infringement"

    if "because it was blocked" in norm or "channel has been blocked" in norm or "group has been blocked" in norm:
        return "Channel is blocked/banned by Telegram"

    if "channel with username" in norm and "not found" in norm:
        return "Channel not found"

    # 2. Live 18+ / sensitive / adult content gates are NEVER considered expired or banned
    if allow_web_porn_notice and _is_telegram_adult_sensitive_notice(raw_html):
        return ""

    if "violated local laws" in norm or "unavailable in your country" in norm or "restricted in your region" in norm:
        return "Not available: Blocked due to local laws"

    if any(
        phrase in norm
        for phrase in (
            "channel is inaccessible",
            "group is inaccessible",
            "chat is inaccessible",
            "channel is unavailable",
            "chat is unavailable",
            "this channel is not available",
            "this chat is not available",
            "this group is not available",
        )
    ):
        return "Channel is not available / inaccessible"

    # 3. Generic channel/group "can't be displayed" notices (only reached if NOT an 18+/sensitive notice above)
    if any(
        phrase in norm
        for phrase in (
            "this channel can't be displayed",
            "this channel cannot be displayed",
            "this group can't be displayed",
            "this group cannot be displayed",
            "this chat can't be displayed",
            "this chat cannot be displayed",
        )
    ):
        return "Not available: Channel can't be displayed (Banned/Restricted)"

    return ""


async def _check_link_via_mtproto_optional(
    clean_link: str, is_invite: bool, public_slug: str
) -> Optional[tuple[bool, str]]:
    """
    Shared read-only MTProto check via `channel_inspector.check_link_via_telethon`
    (active when TG_API_ID, TG_API_HASH, and TG_STRING_SESSION are configured in .env).
    Uses ONE unified Telethon client & lock across the entire bot (preventing AuthKeyDuplicatedError),
    never joins/leaves channels, and bypasses t.me web preview IP throttling completely.
    """
    return await inspector.check_link_via_telethon(clean_link, is_invite, public_slug)


async def check_channel_link_alive(
    link: str,
    bot=None,
    chat_id=None,
    *,
    max_attempts: int = 2,
) -> tuple[bool, str]:
    """
    Check if a Telegram channel link is active and valid.
    Detects expired/revoked links, deleted channels, and Terms of Service bans
    ('Not available — This channel can't be displayed because it violated Telegram's Terms of Service.').
    Explicitly treats 18+ / sensitive content warning gates ('This chat may contain sensitive content
    suitable only for adults', 'Always show 18+ media', web NSFW/pornographic preview notices) as ACTIVE.
    Returns (is_alive: bool, detail_or_reason: str).
    Never deletes any channel messages or deactivates database records.
    """
    # 1. Normalize the link (preserving exact case of invite hashes)
    clean_link = (link or "").strip()
    if not clean_link and not (bot and chat_id):
        return False, "Empty channel link"

    if clean_link:
        if clean_link.startswith("@"):
            clean_link = f"https://t.me/{clean_link.lstrip('@')}"
        elif not clean_link.startswith(("http://", "https://")):
            if clean_link.lower().startswith(("t.me/", "telegram.me/")):
                clean_link = f"https://t.me/{clean_link.split('/', 1)[1]}"
            else:
                clean_link = f"https://t.me/{clean_link.lstrip('@')}"
        else:
            clean_link = re.sub(
                r"^https?://(?:www\.)?(?:t\.me|telegram\.me)/",
                "https://t.me/",
                clean_link,
                flags=re.IGNORECASE,
            )
        # Normalize preview URLs like https://t.me/s/username -> https://t.me/username
        clean_link = re.sub(r"^https://t\.me/s/([A-Za-z0-9_]{4,})(?:[/?].*)?$", r"https://t.me/\1", clean_link, flags=re.IGNORECASE)

    is_invite = "/+" in clean_link or "joinchat/" in clean_link.lower()
    public_slug = ""
    if not is_invite and "t.me/" in clean_link:
        tail = clean_link.split("t.me/", 1)[1].split("?", 1)[0].strip("/")
        first_seg = tail.split("/", 1)[0].strip()
        if first_seg and not first_seg.startswith("+") and first_seg.lower() not in ("c", "s", "addlist", "joinchat", "proxy", "socks"):
            public_slug = first_seg.lstrip("@")
            clean_link = f"https://t.me/{public_slug}"

    # 2. Bot API check (do NOT return True early when clean_link is available, because Telegram
    #    Bot API getChat still returns ok=true for channels banned for Terms of Service!)
    api_title = ""
    if bot and chat_id:
        try:
            try:
                target_chat_id = int(chat_id)
            except (ValueError, TypeError):
                target_chat_id = chat_id
            chat = await bot.get_chat(target_chat_id)
            api_title = chat.title or ""
            if not clean_link:
                return True, api_title or "Active"
        except Exception as exc:
            err_msg = str(exc).lower()
            if (
                not _is_telegram_adult_sensitive_notice(err_msg)
                and any(k in err_msg for k in ("chat not found", "deactivated", "channel_banned", "chat_restricted", "terms of service", "violated"))
            ):
                return False, f"Telegram API confirmed banned/unavailable: {exc}"

    if bot and public_slug:
        try:
            chat = await bot.get_chat(f"@{public_slug}")
            api_title = api_title or (chat.title or "")
        except Exception as exc:
            err_msg = str(exc).lower()
            if (
                not _is_telegram_adult_sensitive_notice(err_msg)
                and any(k in err_msg for k in ("deactivated", "channel_banned", "chat_restricted", "terms of service", "violated"))
            ):
                return False, f"Channel banned/deactivated ({exc})"

    # 3. Optional MTProto check (if user session is configured in .env)
    mtproto_res = await _check_link_via_mtproto_optional(clean_link, is_invite, public_slug)
    if mtproto_res is not None:
        return mtproto_res

    # 4. For public channels, check Telegram's ?embed=1 widget endpoint FIRST (with retry) because it explicitly
    #    distinguishes:
    #      - Terms of Service / copyright / law bans -> non-empty ban text in tgme_widget_message_error (DEAD)
    #      - Nonexistent / deleted username          -> "Channel with username @... not found" (DEAD)
    #      - Live 18+ / sensitive-content channels   -> 200 OK with NO ban reason (e.g. empty error div on @oiMALIBOGonly,
    #                                                   pornographic/sensitive notice, "Post not found", or live data-peer) (ACTIVE)
    embed_ban_reason = ""
    embed_confirmed_adult = False
    embed_confirmed_live_peer = False
    embed_empty_sensitive_gate = False
    embed_post_not_found = False
    embed_checked_clean = False
    embed_transient_error = False
    embed_status_code = None
    embed_err_snippet = ""
    if public_slug:
        for emb_attempt in range(2):
            try:
                emb_resp = await _tg_web_get(f"https://t.me/{public_slug}/1?embed=1")
                embed_status_code = emb_resp.status_code
                if emb_resp.status_code in (429, 500, 502, 503, 504):
                    if emb_attempt == 0:
                        await asyncio.sleep(1.2)
                        continue
                    embed_transient_error = True
                    break
                if emb_resp.status_code == 200:
                    emb_text = emb_resp.text
                    m_emb_err = re.search(
                        r'class=["\'][^"\']*\btgme_widget_message_error\b[^"\']*["\'][^>]*>(.*?)</div>',
                        emb_text,
                        re.S,
                    )
                    emb_err_txt = (
                        html.unescape(re.sub(r"<[^>]+>", "", m_emb_err.group(1)).strip())
                        if m_emb_err is not None
                        else None
                    )
                    embed_err_snippet = (emb_err_txt or "")[:140]

                    embed_ban_reason = _detect_telegram_ban_reason(emb_text, allow_web_porn_notice=True)
                    if embed_ban_reason:
                        logger.info(
                            "[LINK CHECK] DEAD %s via embed -> %s (emb_err=%r)",
                            clean_link, embed_ban_reason, embed_err_snippet,
                        )
                        return False, embed_ban_reason

                    embed_checked_clean = True
                    if _is_telegram_adult_sensitive_notice(emb_text):
                        embed_confirmed_adult = True
                    elif m_emb_err is not None:
                        if emb_err_txt == "":
                            # Telegram suppresses embed text with an empty error div on live 18+/sensitive channels
                            embed_empty_sensitive_gate = True
                        elif emb_err_txt.lower() in ("post not found", "message not found"):
                            # Channel exists (not ToS-banned, not "channel not found"), only post #1 was deleted
                            embed_post_not_found = True
                    elif (
                        re.search(r'data-peer=["\']c\d+', emb_text)
                        or "please open telegram to view this post" in emb_text.lower()
                    ):
                        embed_confirmed_live_peer = True
                break
            except Exception as exc:
                if emb_attempt == 0:
                    await asyncio.sleep(1.0)
                    continue
                embed_transient_error = True
                logger.debug("[LINK CHECK] Embed check transient failure for @%s: %s", public_slug, exc)

    # 5. Check the web preview of the link on t.me (cookie-less to prevent stel_ssid soft-throttling)
    def _extract_tme_title_and_extra(page_html: str) -> tuple[str, str]:
        m_t = re.search(
            r'class=["\'][^"\']*\btgme_page_title\b[^"\']*["\'][^>]*>\s*(?:<span[^>]*>)?(.*?)(?:</span>)?\s*</div>',
            page_html,
            re.S,
        )
        t_val = html.unescape(re.sub(r"<[^>]+>", "", m_t.group(1)).strip()) if m_t else ""
        if not t_val:
            m_og = re.search(
                r'<meta[^>]+property=["\']og:title["\'][^>]+content=["\']([^"\']+)["\']',
                page_html,
                re.I,
            )
            if m_og:
                t_val = html.unescape(m_og.group(1).strip())
        m_e = re.search(
            r'class=["\'][^"\']*\btgme_page_extra\b[^"\']*["\'][^>]*>(.*?)</div>',
            page_html,
            re.S,
        )
        e_val = html.unescape(re.sub(r"<[^>]+>", "", m_e.group(1)).strip()) if m_e else ""
        return t_val, e_val

    attempts_count = max(1, int(max_attempts))
    for attempt in range(attempts_count):
        try:
            resp = await _tg_web_get(clean_link)
            if resp.status_code in (429, 500, 502, 503, 504):
                if attempt + 1 < attempts_count:
                    await asyncio.sleep(1.5)
                    continue
                if resp.status_code == 429:
                    _mark_tme_throttled()
                return False, f"Telegram rate limit / server busy (HTTP {resp.status_code})"

            if resp.status_code == 404:
                return False, "Link not found (HTTP 404)"

            if resp.status_code != 200:
                return False, f"Unexpected HTTP status {resp.status_code}"

            # If Telegram redirected an invalid username link away from t.me to telegram.org homepage
            final_host = (resp.url.host or "").lower()
            if final_host and "telegram.org" in final_host and "t.me" not in final_host:
                return False, "Invalid or deleted channel (redirected to telegram.org)"

            text = resp.text

            # Check for Terms of Service ban, copyright/law blocks, and unavailable notices (entity-decoded).
            # 18+ / sensitive / pornographic content notices are explicitly allowed and treated as ACTIVE.
            ban_reason = _detect_telegram_ban_reason(text, allow_web_porn_notice=True)
            if ban_reason:
                logger.info("[LINK CHECK] DEAD %s via main page -> %s", clean_link, ban_reason)
                return False, ban_reason

            is_adult_page = _is_telegram_adult_sensitive_notice(text)

            # Extract channel title (tgme_page_title or og:title) and subscriber/member count from t.me preview
            title_str, extra_str = _extract_tme_title_and_extra(text)

            # Reject error / placeholder titles such as "Not available" or "Join group chat on Telegram"
            if title_str and (
                title_str.lower() in _GENERIC_TG_PAGE_TITLES
                or title_str.lower().startswith("telegram: contact @")
            ):
                if (
                    not (is_adult_page or embed_confirmed_adult or embed_empty_sensitive_gate)
                    and ("not available" in title_str.lower() or "unavailable" in title_str.lower())
                ):
                    return False, "Not available (Channel banned or restricted)"
                title_str = ""

            if title_str or extra_str:
                if is_invite:
                    _record_confirmed_live_invite(clean_link)
                display_title = title_str or api_title
                if display_title and extra_str:
                    return True, f"{display_title} ({extra_str})"
                if display_title:
                    if is_adult_page or embed_confirmed_adult or embed_empty_sensitive_gate:
                        return True, f"{display_title} (18+ Sensitive Content)"
                    return True, display_title
                return True, f"Active ({extra_str})"

            # Check if t.me/<slug> confirms an existing public channel stub ("View in Telegram" / "Preview channel")
            text_low = text.lower()
            main_is_channel_stub = bool(public_slug) and (
                'class="tgme_page_context_link"' in text
                or "preview channel" in text_low
                or "view in telegram" in text_low
                or "you can view posts" in text_low
            )

            # Live 18+ / sensitive content channel where Telegram hides public title/subscriber preview
            # (e.g. https://t.me/oiMALIBOGonly -> "18+ sensitive content" modal in app, clean/empty embed on web)
            if (
                is_adult_page
                or embed_confirmed_adult
                or (embed_empty_sensitive_gate and main_is_channel_stub)
                or (embed_checked_clean and main_is_channel_stub)
            ):
                display = api_title or (f"@{public_slug}" if public_slug else "Active")
                return True, f"{display} (18+ Sensitive Content)"

            # Public channel confirmed live by embed widget peer data or "Post not found" on an existing channel stub
            if embed_confirmed_live_peer or (embed_post_not_found and main_is_channel_stub):
                display = api_title or (f"@{public_slug}" if public_slug else "Active")
                return True, f"{display} (Active)"

            # If embed check suffered a transient network/rate-limit error on a real channel stub,
            # trust Bot API confirmation if available, otherwise report transient error (never falsely mark banned!)
            if embed_transient_error and main_is_channel_stub:
                if api_title:
                    return True, f"{api_title} (18+ Sensitive Content)"
                return False, "Telegram rate limit / connection error (embed check busy)"

            # For private invite links returning the generic placeholder page ("Join group chat on Telegram"):
            # Retry once after brief pause on a fresh cookie-less connection, then verify against up to 3
            # independent live/active invite canaries so a single stale/expired canary can NEVER poison checks!
            if is_invite:
                if attempt + 1 < attempts_count:
                    await asyncio.sleep(1.5)
                    continue

                canaries = await asyncio.to_thread(_collect_invite_canaries, clean_link, 3)
                blank_trusted: list[tuple[str, bool]] = []
                canary_confirmed_live = False

                for c_idx, (canary_url, is_trusted, is_recent_mem) in enumerate(canaries):
                    if c_idx > 0:
                        await asyncio.sleep(0.35)
                    try:
                        c_resp = await _tg_web_get(canary_url)
                        if c_resp.status_code in (429, 500, 502, 503, 504):
                            _mark_tme_throttled()
                            logger.warning(
                                "[LINK CHECK] HTTP %d on canary %s while checking %s — t.me throttling.",
                                c_resp.status_code, canary_url, clean_link,
                            )
                            return False, "Telegram rate limit (t.me temporarily throttling previews — retry in 1–2 min)"
                        if c_resp.status_code == 200:
                            c_title, c_extra = _extract_tme_title_and_extra(c_resp.text)
                            if c_title and c_title.lower() in _GENERIC_TG_PAGE_TITLES:
                                c_title = ""
                            if c_title or c_extra:
                                # t.me invite previews ARE responding normally — drop any stale canaries that failed above
                                for stale_url, _ in blank_trusted:
                                    _discard_confirmed_live_invite(stale_url)
                                _record_confirmed_live_invite(canary_url)
                                canary_confirmed_live = True
                                break
                            if is_trusted:
                                blank_trusted.append((canary_url, is_recent_mem))
                    except Exception:
                        continue

                if not canary_confirmed_live and blank_trusted:
                    has_recent_canary = any(is_rec for _, is_rec in blank_trusted)
                    if len(blank_trusted) >= 2 or has_recent_canary:
                        # If only a single trusted canary existed and went blank, discard it so
                        # a single expired link can never permanently lock future checks!
                        if len(blank_trusted) == 1:
                            _discard_confirmed_live_invite(blank_trusted[0][0])
                        _mark_tme_throttled()
                        logger.warning(
                            "[LINK CHECK] Soft-throttle detected on t.me (%d trusted canaries returned generic page) while checking %s",
                            len(blank_trusted), clean_link,
                        )
                        return False, "Telegram rate limit (t.me temporarily throttling previews — retry in 1–2 min)"
                    # Only 1 older/uncorroborated trusted canary failed — prune it from memory
                    _discard_confirmed_live_invite(blank_trusted[0][0])

                _discard_confirmed_live_invite(clean_link)
                logger.info(
                    "[LINK CHECK] DEAD %s -> no preview metadata (is_invite=True, api_title=%r, canary_ok=%s)",
                    clean_link, api_title, canary_confirmed_live,
                )
                return False, "Invite link is expired, banned, or invalid"

            logger.info(
                "[LINK CHECK] DEAD %s -> no preview metadata (is_invite=False, api_title=%r, emb_status=%s, emb_err=%r, stub=%s)",
                clean_link, api_title, embed_status_code, embed_err_snippet, main_is_channel_stub,
            )
            return False, embed_ban_reason or "Channel not available, banned, or not found"

        except Exception as exc:
            if attempt + 1 < attempts_count:
                await asyncio.sleep(1.0)
                continue
            logger.warning("[LINK CHECK] Network exception for %s: %s", clean_link, exc)
            return False, f"Connection error ({exc})"

    return False, "Could not verify link"


async def cleanup_dead_channel(bot, channel: dict, reason: str) -> dict:
    """
    Directly delete published promotional post(s) for an expired/banned channel from
    the Main Channel (preserving post metadata & photo_file_id in DB for reactivation)
    and deactivate the channel so it is removed from /menu.
    """
    cid = channel["id"]
    ch_name = (channel.get("name") or f"Channel #{cid}").strip()
    link = (channel.get("link") or "").strip()

    default_main = await asyncio.to_thread(db.get_setting, DB_PATH, "main_channel_id") or MAIN_CHANNEL_ID
    posts = await asyncio.to_thread(db.get_posts_for_channel_exact, DB_PATH, cid, link)
    msg_posts = [p for p in posts if p["channel_msg_id"]]

    # Also include any posted Main Channel message tracked on `link_queue`
    q_match = await asyncio.to_thread(db.get_queue_link_for_channel, DB_PATH, cid, link)
    msg_targets: list[tuple[Optional[int], int, str]] = [
        (int(p["id"]), int(p["channel_msg_id"]), (p["target_channel"] or "").strip() or default_main)
        for p in msg_posts
    ]
    if q_match and row_get(q_match, "channel_msg_id"):
        q_mid = int(q_match["channel_msg_id"])
        q_tgt = (row_get(q_match, "target_channel") or "").strip() or default_main
        if not any(mid == q_mid for _, mid, _ in msg_targets):
            msg_targets.append((None, q_mid, q_tgt))

    deleted_msg_ids: list[int] = []
    already_gone_ids: list[int] = []
    delete_errors: list[str] = []
    attempted_targets: set[tuple[str, int]] = set()

    for post_row_id, msg_id, target in msg_targets:
        if not target:
            delete_errors.append(f"Msg #{msg_id}: no Main Channel configured")
            continue

        try:
            target_chat_id = int(target)
        except (ValueError, TypeError):
            target_chat_id = target

        dedup_key = (str(target_chat_id), msg_id)
        if dedup_key in attempted_targets:
            if post_row_id is not None:
                await asyncio.to_thread(db.clear_post_msg_id, DB_PATH, post_row_id)
            continue
        attempted_targets.add(dedup_key)

        try:
            await bot.delete_message(chat_id=target_chat_id, message_id=msg_id)
            deleted_msg_ids.append(msg_id)
            if post_row_id is not None:
                await asyncio.to_thread(db.clear_post_msg_id, DB_PATH, post_row_id)
            logger.info(
                "[AUTO-CLEANUP] Deleted Main Channel post #%d (chat=%s) for dead channel #%d (%s).",
                msg_id, target_chat_id, cid, ch_name,
            )
        except BadRequest as exc:
            err_low = str(exc).lower()
            if (
                "message to delete not found" in err_low
                or "message_id_invalid" in err_low
                or "message identifier is not specified" in err_low
            ):
                already_gone_ids.append(msg_id)
                if post_row_id is not None:
                    await asyncio.to_thread(db.clear_post_msg_id, DB_PATH, post_row_id)
                logger.info(
                    "[AUTO-CLEANUP] Post #%d for channel #%d already absent from Telegram; cleared msg_id in DB.",
                    msg_id, cid,
                )
            else:
                delete_errors.append(f"Msg #{msg_id}: {exc}")
                logger.warning(
                    "[AUTO-CLEANUP] Could not delete post #%d (chat=%s) for channel #%d: %s",
                    msg_id, target_chat_id, cid, exc,
                )
        except Exception as exc:
            delete_errors.append(f"Msg #{msg_id}: {exc}")
            logger.warning(
                "[AUTO-CLEANUP] Error deleting post #%d (chat=%s) for channel #%d: %s",
                msg_id, target_chat_id, cid, exc,
            )

    # Deactivate channel in DB & mark any linked posted queue entry deleted so it won't re-alert
    await asyncio.to_thread(db.deactivate_channel, DB_PATH, cid, link)
    await asyncio.to_thread(db.mark_queue_link_deleted, DB_PATH, channel_id=cid, link=link)
    invalidate_channel_cache()
    _MONITOR_NOTIFIED_DEAD.pop(cid, None)
    logger.warning(
        "[AUTO-CLEANUP] Deactivated dead channel #%d (%s) — reason: %s | deleted_posts=%s",
        cid, ch_name, reason, deleted_msg_ids,
    )

    return {
        "deleted_count": len(deleted_msg_ids),
        "deleted_msg_ids": deleted_msg_ids,
        "already_gone_ids": already_gone_ids,
        "had_posts": len(msg_posts),
        "delete_errors": delete_errors,
    }


async def republish_channel_post(
    bot,
    channel_id: int,
    custom_photo_file_id: Optional[str] = None,
    custom_media_type: Optional[str] = None,
    allow_text_only: bool = False,
) -> tuple[bool, str, Optional[int]]:
    """
    Reactivates a channel (keeping the same channel_id so all previous buyers retain access
    and never have to pay again) and re-publishes its promotional post (with its original
    deleted photo/video, price, and buy button) to the Main Channel.

    Returns (success: bool, status_or_error: str, message_id: Optional[int]).
    If no saved photo/video is found and allow_text_only is False, returns (False, "NEED_MEDIA", None).
    """
    channel = await asyncio.to_thread(db.get_channel, DB_PATH, channel_id)
    if not channel:
        return False, "Channel not found in database.", None

    # 1. Reactivate channel in DB & ensure canonical `#` tag matches everywhere
    await asyncio.to_thread(db.update_channel, DB_PATH, channel_id, is_active=1)
    ch_no = await asyncio.to_thread(db.ensure_channel_number, DB_PATH, channel_id)
    invalidate_channel_cache()
    _MONITOR_NOTIFIED_DEAD.pop(channel_id, None)

    # 2. Fetch latest post record for this channel (or recover from SQLite raw bytes if previously deleted)
    post = await asyncio.to_thread(
        db.get_latest_post_for_channel, DB_PATH, channel_id, row_get(channel, "link", ""), channel["name"]
    )
    if not post or not post["photo_file_id"]:
        await asyncio.to_thread(db.recover_deleted_posts_from_sqlite_bytes, DB_PATH)
        post = await asyncio.to_thread(
            db.get_latest_post_for_channel, DB_PATH, channel_id, row_get(channel, "link", ""), channel["name"]
        )

    photo_file_id = custom_photo_file_id or (post["photo_file_id"] if post else None)
    if not photo_file_id and not allow_text_only:
        return False, "NEED_MEDIA", None

    default_main = await asyncio.to_thread(db.get_setting, DB_PATH, "main_channel_id") or MAIN_CHANNEL_ID
    target = (post["target_channel"] if post and post["target_channel"] else None) or default_main
    if not target:
        return False, "No Main Channel configured. Use /setmainchannel first.", None

    price = (post["price_inr"] if post and post["price_inr"] is not None else channel["price_inr"]) or 0.0
    if price <= 0 and channel["price_inr"] > 0:
        price = channel["price_inr"]
    cross_price = row_get(post, "cross_price_inr") if post else None
    custom_text = (post["caption"] if post and post["caption"] else "") or ""
    is_free = price <= 0
    ch_name = channel["name"]

    # 3. Ensure a post entry exists in DB linked to this exact channel_id
    if post:
        post_id = post["id"]
        if custom_photo_file_id:
            conn = db.get_connection(DB_PATH)
            conn.execute("UPDATE posts SET photo_file_id = ? WHERE id = ?", (custom_photo_file_id, post_id))
            conn.commit()
    else:
        admin_id = row_get(channel, "created_by") or (ADMIN_IDS[0] if ADMIN_IDS else 0)
        post_id = await asyncio.to_thread(
            db.create_post,
            DB_PATH,
            admin_id,
            channel_id,
            ch_name,
            custom_text,
            photo_file_id,
            price,
            target,
            None,
            cross_price,
        )

    # 4. Build caption & button using canonical `#ch_no` -> bot ?start=c_<channel_id>
    bot_username = BOT_USERNAME
    photos_val, videos_val = inspector.parse_counts_from_media_text(row_get(channel, "media_counts") or "")
    final_caption = build_channel_post_caption(
        ch_name,
        videos_val,
        photos_val,
        channel_number=ch_no,
        custom_text=custom_text,
    )
    channel_keyboard = build_channel_post_keyboard(
        f"https://t.me/{bot_username}?start=c_{channel_id}",
        channel_number=ch_no,
    )
    if photo_file_id and len(final_caption) > 1024:
        final_caption = final_caption[:1020] + "..."

    # 5. Send to Main Channel (auto-detecting Photo / Video / Animation file_id)
    try:
        try:
            target_chat_id = int(target)
        except (ValueError, TypeError):
            target_chat_id = target

        msg = None
        if photo_file_id:
            if custom_media_type == "video" or photo_file_id.startswith(("BAAC", "BQAC", "DQAC")):
                send_order = ("video", "photo", "animation")
            elif custom_media_type == "animation" or photo_file_id.startswith("CgAC"):
                send_order = ("animation", "video", "photo")
            else:
                send_order = ("photo", "video", "animation")

            last_err = None
            for mtype in send_order:
                try:
                    if mtype == "video":
                        msg = await bot.send_video(
                            chat_id=target_chat_id,
                            video=photo_file_id,
                            caption=final_caption,
                            parse_mode=ParseMode.HTML,
                            reply_markup=channel_keyboard,
                        )
                    elif mtype == "animation":
                        msg = await bot.send_animation(
                            chat_id=target_chat_id,
                            animation=photo_file_id,
                            caption=final_caption,
                            parse_mode=ParseMode.HTML,
                            reply_markup=channel_keyboard,
                        )
                    else:
                        msg = await bot.send_photo(
                            chat_id=target_chat_id,
                            photo=photo_file_id,
                            caption=final_caption,
                            parse_mode=ParseMode.HTML,
                            reply_markup=channel_keyboard,
                        )
                    break
                except Exception as media_exc:
                    last_err = media_exc
                    continue

            if msg is None:
                logger.warning("Could not send recovered media (%s), falling back to text: %s", photo_file_id[:20], last_err)
                msg = await bot.send_message(
                    chat_id=target_chat_id,
                    text=final_caption,
                    parse_mode=ParseMode.HTML,
                    reply_markup=channel_keyboard,
                )
        else:
            msg = await bot.send_message(
                chat_id=target_chat_id,
                text=final_caption,
                parse_mode=ParseMode.HTML,
                reply_markup=channel_keyboard,
            )

        await asyncio.to_thread(db.update_post_msg_id, DB_PATH, post_id, msg.message_id)
        return True, str(target), msg.message_id
    except Exception as exc:
        logger.error("Failed to republish post for channel #%d to %s: %s", channel_id, target, exc)
        return False, str(exc), None


# Track already-alerted dead channels: {channel_id: (link, last_alert_ts)}
_MONITOR_NOTIFIED_DEAD: dict[int, tuple[str, float]] = {}


async def _get_admin_mention_html(bot, admin_id: int) -> str:
    """Build a clickable HTML mention (and @username if available) to ping the admin."""
    uname = ""
    display_name = "Admin"
    try:
        user_row = await asyncio.to_thread(db.get_user, DB_PATH, admin_id)
        if user_row:
            uname = (row_get(user_row, "username") or "").lstrip("@").strip()
            fn = (row_get(user_row, "first_name") or "").strip()
            if fn:
                display_name = fn
    except Exception:
        pass

    if not uname and bot:
        try:
            chat = await bot.get_chat(admin_id)
            if getattr(chat, "username", None):
                uname = str(chat.username).lstrip("@").strip()
            if getattr(chat, "first_name", None):
                display_name = str(chat.first_name).strip()
        except Exception:
            pass

    safe_name = html.escape(display_name or "Admin")
    mention_link = f'<a href="tg://user?id={admin_id}">{safe_name}</a>'
    if uname:
        return f"@{html.escape(uname)} ({mention_link})"
    return mention_link


_MONITOR_RUN_LOCK = asyncio.Lock()
_MONITOR_NOTIFIED_QUEUE_DEAD: dict[int, tuple[str, float]] = {}


def _build_telegram_post_url(target_channel: str, msg_id: int) -> str:
    """Build a direct clickable Telegram URL to a specific channel post."""
    tgt = str(target_channel or "").strip()
    if not tgt or not msg_id:
        return ""
    if tgt.startswith("-100") and tgt[4:].isdigit():
        return f"https://t.me/c/{tgt[4:]}/{int(msg_id)}"
    if tgt.startswith("@"):
        return f"https://t.me/{tgt.lstrip('@')}/{int(msg_id)}"
    if re.match(r"^[A-Za-z][A-Za-z0-9_]{3,}$", tgt):
        return f"https://t.me/{tgt}/{int(msg_id)}"
    return ""


async def _notify_admins_deleted_queue_links(
    bot, deleted_items: list[tuple[int, str, str]]
) -> None:
    """Inform admins whenever expired pending links are auto-deleted from `link_queue`."""
    if not deleted_items:
        return
    admin_ids = get_admin_ids()
    if not admin_ids:
        return

    lines = [
        f"🗑️ <b>Auto-Deleted {len(deleted_items)} Expired Link(s) from Queue</b>\n",
        "The link checker found expired/banned pending link(s) in the queue and removed them immediately:\n",
    ]
    for qid, link, reason in deleted_items[:25]:
        lines.append(
            f"• <b>Queue #{qid}</b>: <code>{html.escape(link)}</code>\n"
            f"  ❌ <i>{html.escape(reason)}</i>"
        )
    if len(deleted_items) > 25:
        lines.append(f"\n<i>…and {len(deleted_items) - 25} more expired queued link(s) deleted.</i>")

    text = "\n".join(lines)
    if len(text) > 4000:
        text = text[:3950] + "\n<i>…(use /queue to view remaining pending links)</i>"

    for aid in admin_ids:
        try:
            await bot.send_message(
                chat_id=aid,
                text=text,
                parse_mode=ParseMode.HTML,
                disable_web_page_preview=True,
            )
        except Exception as exc:
            logger.warning("Failed to send queue-deletion summary to admin %d: %s", aid, exc)


async def _notify_admins_of_dead_channels(
    bot, dead_items: list[dict]
) -> None:
    """
    Send mention alert(s) to all admins for expired/banned POSTED channels with full
    post details (Channel No, Channel Name, Target Channel, Msg ID, Posted At, clickable
    Post Link) so admin can inspect and delete the post in 1 click.
    Never auto-deletes already-sent Main Channel posts.
    """
    if not dead_items:
        return

    admin_ids = get_admin_ids()
    if not admin_ids:
        logger.warning("[10M LINK MONITOR] No ADMIN_IDS configured — cannot send expired-channel alert.")
        return

    batch_size = 5
    total_count = len(dead_items)
    total_batches = (total_count + batch_size - 1) // batch_size

    for batch_idx in range(total_batches):
        batch = dead_items[batch_idx * batch_size : (batch_idx + 1) * batch_size]
        start_num = batch_idx * batch_size + 1

        item_blocks: list[str] = []
        buttons: list[list[InlineKeyboardButton]] = []

        for offset, item in enumerate(batch):
            idx = start_num + offset
            cid = item.get("channel_id")
            qid = item.get("queue_id")
            ch_no = item.get("channel_no") or qid or cid
            display_tag = f"#{ch_no}" if ch_no else "#?"
            raw_name = (item.get("name") or f"Channel {display_tag}").strip()
            ch_name = html.escape(raw_name)
            short_name = raw_name[:18]
            safe_ch_name = f"\u2066{ch_name}\u2069\u200e"
            safe_short_name = f"\u2066{short_name}\u2069\u200e"
            link = (item.get("link") or "").strip()
            reason = str(item.get("reason") or "Expired or banned")
            post_msg_ids = item.get("post_msg_ids") or []
            target_ch = str(item.get("target_channel") or "").strip()
            posted_at = str(item.get("posted_at") or "").strip()

            id_meta = f"Channel Tag: <code>{display_tag}</code>"

            first_post_url = ""
            if post_msg_ids:
                msg_list = ", ".join(f"#{m}" for m in post_msg_ids[:5])
                first_post_url = _build_telegram_post_url(target_ch, post_msg_ids[0])
                post_details = f"📢 <b>Main Channel Post:</b> Msg <code>{msg_list}</code>"
                if target_ch:
                    post_details += f" in <code>{html.escape(target_ch)}</code>"
                if posted_at:
                    post_details += f" ({html.escape(posted_at[:16])})"
                if first_post_url:
                    post_details += f"\n🔗 <b>Post Link:</b> <a href=\"{html.escape(first_post_url)}\">Open Post #{post_msg_ids[0]}</a>"
            else:
                post_details = "ℹ️ <b>Main Channel Post:</b> No message ID recorded in DB"

            item_blocks.append(
                f"\u200e<b>{idx}. {safe_ch_name}</b> ({id_meta})\n"
                f"🔗 <b>Expired Link:</b> <code>{html.escape(link)}</code>\n"
                f"⚠️ <b>Status:</b> <i>{html.escape(reason)}</i>\n"
                f"{post_details}"
            )

            open_url = link if link.startswith(("http://", "https://")) else f"https://t.me/{link.lstrip('@')}"
            row_btns = []
            if open_url.startswith(("http://", "https://")):
                row_btns.append(InlineKeyboardButton(f"🔗 Open {display_tag}", url=open_url))
            if first_post_url:
                row_btns.append(InlineKeyboardButton(f"📢 View Post #{post_msg_ids[0]}", url=first_post_url))
            if cid:
                row_btns.append(InlineKeyboardButton("🔄 Re-check", callback_data=f"recheck_ch:{cid}"))
            buttons.append(row_btns)

            if cid:
                buttons.append([
                    InlineKeyboardButton(
                        f"\u200e🗑️ Delete Post & Deactivate {display_tag} ({safe_short_name})",
                        callback_data=f"deactivate_del_ch:{cid}",
                    )
                ])
            elif qid:
                buttons.append([
                    InlineKeyboardButton(
                        f"\u200e🗑️ Delete Main Channel Post {display_tag} ({safe_short_name})",
                        callback_data=f"deactivate_del_q:{qid}",
                    )
                ])

        body_details = "\n\n".join(item_blocks)
        reply_markup = InlineKeyboardMarkup(buttons) if buttons else None
        batch_suffix = f" ({batch_idx + 1}/{total_batches})" if total_batches > 1 else ""

        for aid in admin_ids:
            try:
                mention = await _get_admin_mention_html(bot, aid)
                alert_text = (
                    f"🚨 <b>Expired Posted Channel Alert — Delete Required{batch_suffix}</b> 🚨\n"
                    f"👤 Attention {mention}\n\n"
                    f"Detected <b>{total_count}</b> already-posted channel(s) whose link expired or got banned:\n\n"
                    f"{body_details}\n\n"
                    f"🛡️ <i>Posted channel messages were NOT auto-deleted. Inspect the post link above and tap "
                    f"<b>🗑️ Delete Post &amp; Deactivate</b> to remove it from the Main Channel.</i>"
                )
                if len(alert_text) > 4096:
                    alert_text = alert_text[:4000] + "\n\n<i>...run /channels to view full list.</i>"
                await bot.send_message(
                    chat_id=aid,
                    text=alert_text,
                    parse_mode=ParseMode.HTML,
                    reply_markup=reply_markup,
                    disable_web_page_preview=True,
                    disable_notification=False,
                )
                logger.info(
                    "Sent expired posted-channel alert%s (%d channel(s)) to admin %d.",
                    batch_suffix, len(batch), aid,
                )
            except Exception as exc:
                logger.warning("Failed to send dead-channel alert to admin %d: %s", aid, exc)


async def cb_deactivate_and_delete_queue_post(update: Update, ctx: ContextTypes.DEFAULT_TYPE) -> None:
    """Admin callback: delete a posted `link_queue` post from Main Channel & mark it deleted."""
    query = update.callback_query
    if not is_admin(query.from_user.id):
        await query.answer("⛔ Admin only.", show_alert=True)
        return
    try:
        qid = int(query.data.split(":", 1)[1])
    except (IndexError, ValueError):
        await query.answer("❌ Invalid queue ID.", show_alert=True)
        return

    q_row = await asyncio.to_thread(db.get_queue_link_by_id, DB_PATH, qid)
    if not q_row:
        await query.answer("❌ Queue record not found.", show_alert=True)
        return

    await query.answer("⏳ Deleting Main Channel post...")
    msg_id = row_get(q_row, "channel_msg_id")
    target = (row_get(q_row, "target_channel") or "").strip() or (
        await asyncio.to_thread(db.get_setting, DB_PATH, "main_channel_id") or MAIN_CHANNEL_ID
    )
    ch_no = row_get(q_row, "channel_no") or row_get(q_row, "channel_id") or qid
    if row_get(q_row, "channel_id"):
        ch_linked = await asyncio.to_thread(db.get_channel, DB_PATH, int(q_row["channel_id"]))
        if ch_linked:
            ch_no = get_channel_no(ch_linked)
    ch_name = html.escape((row_get(q_row, "channel_name") or f"Channel #{ch_no}").strip())
    post_note = "ℹ️ No message ID recorded"

    if msg_id and target:
        try:
            try:
                t_chat = int(target)
            except (ValueError, TypeError):
                t_chat = target
            await ctx.bot.delete_message(chat_id=t_chat, message_id=int(msg_id))
            post_note = f"🗑️ Deleted Main Channel Post Msg #{msg_id}"
        except Exception as exc:
            post_note = f"⚠️ Delete note (Msg #{msg_id}): {html.escape(str(exc)[:120])}"

    await asyncio.to_thread(db.mark_queue_link_deleted, DB_PATH, queue_id=qid)
    _MONITOR_NOTIFIED_QUEUE_DEAD.pop(qid, None)
    if row_get(q_row, "channel_id"):
        await asyncio.to_thread(db.deactivate_channel, DB_PATH, int(q_row["channel_id"]), q_row["link"] or "")
        invalidate_channel_cache()

    await ctx.bot.send_message(
        chat_id=query.message.chat_id,
        reply_to_message_id=query.message.message_id,
        text=(
            f"✅ <b>Expired Posted Channel #{ch_no} Cleaned Up!</b>\n\n"
            f"• <b>Channel:</b> <b>{ch_name}</b> (<code>#{ch_no}</code>)\n"
            f"• {post_note}"
        ),
        parse_mode=ParseMode.HTML,
    )


async def cb_deactivate_and_delete_channel(update: Update, ctx: ContextTypes.DEFAULT_TYPE) -> None:
    """
    Admin callback from monitor alert: deactivate the channel link (remove from /menu)
    AND delete its published post(s) from the Main Channel while preserving post media/price
    & previous buyers so admin can still Reactivate & Repost later if needed.
    """
    query = update.callback_query
    if not is_admin(query.from_user.id):
        await query.answer("⛔ Admin only.", show_alert=True)
        return

    try:
        cid = int(query.data.split(":", 1)[1])
    except (IndexError, ValueError):
        await query.answer("❌ Invalid channel ID.", show_alert=True)
        return

    ch = await asyncio.to_thread(db.get_channel, DB_PATH, cid)
    if not ch:
        await query.answer("❌ Channel not found in database.", show_alert=True)
        return

    await query.answer("⏳ Deactivating link & deleting channel post...")

    existing_rows = (
        query.message.reply_markup.inline_keyboard
        if (query.message and query.message.reply_markup)
        else []
    )
    action_targets = {
        btn.callback_data
        for row in existing_rows
        for btn in row
        if btn.callback_data and btn.callback_data.startswith("deactivate_del_ch:")
    }
    is_multi_alert = len(action_targets) > 1

    ch_dict = dict(ch)
    ch_no = get_channel_no(ch_dict)
    ch_safe_name = html.escape((ch_dict.get("name") or f"Channel #{ch_no}").strip())
    cleanup_info = await cleanup_dead_channel(
        ctx.bot, ch_dict, "Admin deactivated & deleted post from monitor alert"
    )

    del_ids = cleanup_info.get("deleted_msg_ids") or []
    gone_ids = cleanup_info.get("already_gone_ids") or []
    del_errs = cleanup_info.get("delete_errors") or []
    if del_ids:
        msg_list = ", ".join(f"#{m}" for m in del_ids[:5])
        post_line = f"🗑️ <b>Main Channel Post:</b> Deleted (Msg {msg_list})"
    elif gone_ids:
        msg_list = ", ".join(f"#{m}" for m in gone_ids[:5])
        post_line = f"🗑️ <b>Main Channel Post:</b> Already removed from Telegram (Msg {msg_list}; DB cleared)"
    elif del_errs:
        post_line = f"⚠️ <b>Main Channel Post Delete Error:</b> <code>{html.escape(del_errs[0][:140])}</code>"
    else:
        post_line = "ℹ️ <b>Main Channel Post:</b> No published post found in DB"

    result_text = (
        f"✅ <b>Channel Deactivated &amp; Post Removed!</b>\n\n"
        f"• <b>Channel:</b> <b>{ch_safe_name}</b> (Tag: <code>#{ch_no}</code>)\n"
        f"• <b>/menu Status:</b> 🔴 Deactivated (removed from /menu)\n"
        f"• {post_line}\n\n"
        f"💡 <i>Original post media &amp; details are preserved in DB. "
        f"You can re-check or reactivate &amp; repost anytime below:</i>"
    )
    result_markup = InlineKeyboardMarkup([
        [
            InlineKeyboardButton(f"🔄 Re-check #{ch_no}", callback_data=f"recheck_ch:{cid}"),
            InlineKeyboardButton(f"🟢 Reactivate & Repost #{ch_no}", callback_data=f"reactivate_ch:{cid}"),
        ]
    ])

    if is_multi_alert and query.message:
        new_rows = []
        for row in existing_rows:
            new_row = []
            for btn in row:
                if btn.callback_data == f"deactivate_del_ch:{cid}":
                    new_row.append(InlineKeyboardButton(
                        f"✅ Deactivated & Deleted #{ch_no}",
                        callback_data="menu_noop",
                    ))
                else:
                    new_row.append(btn)
            new_rows.append(new_row)
        try:
            await query.edit_message_reply_markup(reply_markup=InlineKeyboardMarkup(new_rows))
        except Exception:
            pass
        await ctx.bot.send_message(
            chat_id=query.message.chat_id,
            reply_to_message_id=query.message.message_id,
            text=result_text,
            parse_mode=ParseMode.HTML,
            reply_markup=result_markup,
        )
    else:
        await query.edit_message_text(
            result_text,
            parse_mode=ParseMode.HTML,
            reply_markup=result_markup,
        )


async def cb_recheck_channel(update: Update, ctx: ContextTypes.DEFAULT_TYPE) -> None:
    """Admin callback: re-validate a specific channel link on demand from a monitor alert."""
    query = update.callback_query
    if not is_admin(query.from_user.id):
        await query.answer("⛔ Admin only.", show_alert=True)
        return

    try:
        cid = int(query.data.split(":", 1)[1])
    except (IndexError, ValueError):
        await query.answer("❌ Invalid channel ID.", show_alert=True)
        return

    ch = await asyncio.to_thread(db.get_channel, DB_PATH, cid)
    if not ch:
        await query.answer("❌ Channel not found in database.", show_alert=True)
        return

    link = (row_get(ch, "link", "") or "").strip()
    ch_no = get_channel_no(ch)
    ch_name = (row_get(ch, "name", "") or f"Channel #{ch_no}").strip()
    is_alive, detail = await check_channel_link_alive(
        link, bot=ctx.bot, chat_id=row_get(ch, "chat_id")
    )
    if is_alive:
        _MONITOR_NOTIFIED_DEAD.pop(cid, None)
        await query.answer(f"✅ Channel #{ch_no} is WORKING!\n{detail[:140]}", show_alert=True)
        if not ch["is_active"] and query.message:
            try:
                await ctx.bot.send_message(
                    chat_id=query.message.chat_id,
                    reply_to_message_id=query.message.message_id,
                    text=(
                        f"✅ <b>Re-check Passed — Link is Working!</b>\n\n"
                        f"• <b>Channel:</b> <b>{html.escape(ch_name)}</b> (Tag: <code>#{ch_no}</code>)\n"
                        f"• <b>Link:</b> <code>{html.escape(link)}</code>\n"
                        f"• <b>Live Status:</b> <i>{html.escape(detail)}</i>\n\n"
                        f"Tap below to reactivate this channel and resend its post to the Main Channel:"
                    ),
                    parse_mode=ParseMode.HTML,
                    disable_web_page_preview=True,
                    reply_markup=InlineKeyboardMarkup([
                        [InlineKeyboardButton(
                            f"🟢 Reactivate & Repost #{ch_no} Now",
                            callback_data=f"reactivate_ch:{cid}",
                        )],
                        [InlineKeyboardButton(
                            f"🔄 Re-check Again #{ch_no}",
                            callback_data=f"recheck_ch:{cid}",
                        )],
                    ]),
                )
            except Exception as exc:
                logger.debug("Could not send recheck-passed reply for channel #%d: %s", cid, exc)
    else:
        await query.answer(f"❌ Channel #{ch_no} is STILL DEAD:\n{detail[:140]}", show_alert=True)


async def _is_tme_healthy() -> bool:
    """
    Verify Telegram's t.me preview endpoint is reachable and not soft-throttling
    by checking our recent confirmed-live invite canaries (if any) and https://t.me/telegram.
    """
    probes: list[str] = [u for u, _ in _CONFIRMED_LIVE_INVITES[:2]]
    probes.append("https://t.me/telegram")

    for url in probes:
        try:
            resp = await _tg_web_get(url)
            if resp.status_code == 200 and (
                'class="tgme_page_title"' in resp.text
                or "tgme_page_extra" in resp.text
                or "Telegram News" in resp.text
            ):
                return True
        except Exception:
            continue
    return False


async def clean_expired_pending_queue_links(
    bot,
    *,
    notify_admins: bool = True,
    ignore_cooldown: bool = False,
    max_checks: Optional[int] = None,
) -> dict:
    """
    Scan a rate-limit-safe batch of pending links in `link_queue` (ordered oldest-checked-first,
    prioritizing the next upcoming links to post) and IMMEDIATELY DELETE any confirmed
    expired/banned link from the DB.
    Caps checks per cycle so Telethon MTProto (`CheckChatInviteRequest`) never hits FloodWait.
    """
    # Always respect an active Telegram MTProto FloodWait — retrying early only extends it!
    fw_rem = inspector.get_mtproto_flood_wait_remaining()
    if fw_rem > 0:
        logger.info("[QUEUE CLEANER] Skipping scan — MTProto FloodWait active (%ds remaining).", fw_rem)
        return {
            "checked": 0,
            "total": 0,
            "alive": 0,
            "deleted": [],
            "transient_skips": 0,
            "throttled": True,
            "cooldown_remaining": fw_rem,
        }

    if not ignore_cooldown:
        rem = _tme_throttle_remaining()
        if rem > 0:
            logger.info("[QUEUE CLEANER] Skipping scan — cooldown active (%.0fs remaining).", rem)
            return {
                "checked": 0,
                "total": 0,
                "alive": 0,
                "deleted": [],
                "transient_skips": 0,
                "throttled": True,
                "cooldown_remaining": int(rem),
            }

    pending_rows = await asyncio.to_thread(db.get_queue_links, DB_PATH, "pending", 500)
    if not pending_rows:
        return {
            "checked": 0,
            "total": 0,
            "alive": 0,
            "deleted": [],
            "transient_skips": 0,
            "throttled": False,
            "cooldown_remaining": 0,
        }

    using_mtproto = inspector.is_telethon_configured()
    default_batch = int(os.getenv("MONITOR_QUEUE_BATCH_SIZE", "6" if using_mtproto else "12"))
    batch_limit = max(1, int(max_checks if max_checks is not None else default_batch))
    recheck_ttl = int(os.getenv("MONITOR_RECHECK_TTL_SECONDS", "1800"))
    step_delay = float(os.getenv("QUEUE_CLEANER_STEP_DELAY_SECONDS", "4.0" if using_mtproto else "2.5"))
    transient_keywords = ("rate limit", "connection error", "busy", "timeout", "timed out", "could not verify", "throttling")
    throttle_keywords = ("rate limit", "throttling", "429", "floodwait")

    # Prioritize oldest-checked / never-checked links (tie-break by queue ID so next-to-post goes first!)
    now_ts = time.time()
    candidates: list[tuple[float, int, Any]] = []
    for row in pending_rows:
        qid = int(row["id"])
        link = (row["link"] or "").strip()
        canon = _canonical_telegram_link_key(link) or f"q:{qid}"
        last_chk = _MONITOR_LAST_CHECKED.get(canon, 0.0)
        if not ignore_cooldown and last_chk > 0 and (now_ts - last_chk) < recheck_ttl:
            continue
        candidates.append((last_chk, qid, row))

    candidates.sort(key=lambda t: (t[0], t[1]))
    batch_rows = [t[2] for t in candidates[:batch_limit]]

    deleted_items: list[tuple[int, str, str]] = []
    alive_count = 0
    checked_count = 0
    transient_skips = 0
    throttled = False

    for idx, row in enumerate(batch_rows):
        if idx > 0:
            await asyncio.sleep(step_delay)
        qid = int(row["id"])
        link = (row["link"] or "").strip()
        canon = _canonical_telegram_link_key(link) or f"q:{qid}"
        if not link:
            if await asyncio.to_thread(db.delete_queue_link, DB_PATH, qid):
                deleted_items.append((qid, "", "Empty link"))
                logger.warning("[QUEUE CLEANER] Deleted empty pending queue link #%d immediately.", qid)
            continue

        checked_count += 1
        is_alive, detail = await check_channel_link_alive(link, bot=bot)
        if is_alive:
            alive_count += 1
            _MONITOR_LAST_CHECKED[canon] = time.time()
            continue

        low_detail = (detail or "").lower()
        if any(w in low_detail for w in transient_keywords):
            transient_skips += 1
            if any(w in low_detail for w in throttle_keywords):
                _mark_tme_throttled(_extract_floodwait_cooldown(detail))
                throttled = True
                logger.warning(
                    "[QUEUE CLEANER] Rate limit detected at Q#%d (%s) — pausing remaining queue scan to cool down.",
                    qid, detail,
                )
                break
            await asyncio.sleep(10.0)
            continue

        # Authoritative MTProto InviteHashExpired/Banned doesn't need a redundant 2nd RPC call;
        # only double-verify on web-preview fallback to save MTProto quota!
        reason = detail or "Expired or banned"
        if not using_mtproto:
            await asyncio.sleep(1.5)
            is_alive2, detail2 = await check_channel_link_alive(link, bot=bot, max_attempts=1)
            if is_alive2:
                alive_count += 1
                _MONITOR_LAST_CHECKED[canon] = time.time()
                continue

            low_detail2 = (detail2 or "").lower()
            if any(w in low_detail2 for w in transient_keywords):
                transient_skips += 1
                if any(w in low_detail2 for w in throttle_keywords):
                    _mark_tme_throttled(_extract_floodwait_cooldown(detail2))
                    throttled = True
                    logger.warning(
                        "[QUEUE CLEANER] Rate limit detected on re-verify at Q#%d (%s) — pausing remaining queue scan.",
                        qid, detail2,
                    )
                    break
                await asyncio.sleep(10.0)
                continue

            # Confirm t.me itself is reachable (not a server network outage) before deleting
            if alive_count == 0 and not await _is_tme_healthy():
                transient_skips += 1
                throttled = True
                logger.warning(
                    "[QUEUE CLEANER] t.me health canary failed while checking #%d — pausing queue cleanup.",
                    qid,
                )
                break
            reason = detail2 or detail or "Expired or banned"

        # Delete from `link_queue` IMMEDIATELY right here (do not wait for the entire batch!)
        fresh = await asyncio.to_thread(db.get_queue_link_by_id, DB_PATH, qid)
        if not fresh or str(fresh["status"]) != "pending":
            continue
        ok_del = await asyncio.to_thread(db.delete_queue_link, DB_PATH, qid)
        if ok_del:
            _MONITOR_LAST_CHECKED.pop(canon, None)
            deleted_items.append((qid, link, reason))
            logger.warning("[QUEUE CLEANER] Deleted expired pending queue link #%d immediately (%s): %s", qid, link, reason)

    if deleted_items and notify_admins:
        await _notify_admins_deleted_queue_links(bot, deleted_items)

    return {
        "checked": checked_count,
        "total": len(pending_rows),
        "alive": alive_count,
        "deleted": deleted_items,
        "transient_skips": transient_skips,
        "throttled": throttled,
        "cooldown_remaining": int(_tme_throttle_remaining()),
    }


async def run_periodic_channel_link_check(bot, *, force_remind: bool = False) -> dict:
    """
    Single pass of the periodic 10-minute link health check (gentle round-robin batch so
    Telegram MTProto CheckChatInviteRequest never hits FloodWait):
      1. Checks oldest-checked pending links in `link_queue` — IMMEDIATELY DELETES any
         expired/banned link from the queue and informs admins.
      2. Checks oldest-checked posted/active channels — DOES NOT auto-delete sent Main Channel
         posts; instead informs admins with full post details + 1-click Delete button.
    """
    async with _MONITOR_RUN_LOCK:
        # Always respect an active MTProto FloodWait (even on manual clicks — retrying extends penalty!)
        fw_rem = inspector.get_mtproto_flood_wait_remaining()
        if fw_rem > 0:
            logger.info("[10M LINK MONITOR] Skipping pass — MTProto FloodWait active (%ds remaining).", fw_rem)
            return {
                "queue_checked": 0,
                "queue_total": 0,
                "queue_deleted": 0,
                "posted_checked": 0,
                "posted_total": 0,
                "posted_alerted": 0,
                "deleted_items": [],
                "alerted_items": [],
                "throttled": True,
                "cooldown_remaining": fw_rem,
            }

        # Respect general cooldown on automatic background passes
        if not force_remind:
            rem = _tme_throttle_remaining()
            if rem > 0:
                logger.info("[10M LINK MONITOR] Skipping pass — cooldown active (%.0fs remaining).", rem)
                return {
                    "queue_checked": 0,
                    "queue_total": 0,
                    "queue_deleted": 0,
                    "posted_checked": 0,
                    "posted_total": 0,
                    "posted_alerted": 0,
                    "deleted_items": [],
                    "alerted_items": [],
                    "throttled": True,
                    "cooldown_remaining": int(rem),
                }

        using_mtproto = inspector.is_telethon_configured()
        q_batch = int(os.getenv("MONITOR_QUEUE_BATCH_SIZE", "6" if using_mtproto else "12"))
        p_batch = int(os.getenv("MONITOR_POSTED_BATCH_SIZE", "6" if using_mtproto else "12"))
        if force_remind:
            q_batch = min(q_batch + 2, 8) if using_mtproto else q_batch
            p_batch = min(p_batch + 2, 8) if using_mtproto else p_batch

        # 1. Clean expired pending queue links immediately (gentle batch)
        queue_res = await clean_expired_pending_queue_links(
            bot,
            notify_admins=True,
            ignore_cooldown=force_remind,
            max_checks=q_batch,
        )
        if queue_res.get("throttled"):
            logger.warning("[10M LINK MONITOR] Pausing posted-channel scan this cycle — rate limit detected during queue scan.")
            return {
                "queue_checked": queue_res["checked"],
                "queue_total": queue_res.get("total", queue_res["checked"]),
                "queue_deleted": len(queue_res["deleted"]),
                "posted_checked": 0,
                "posted_total": 0,
                "posted_alerted": 0,
                "deleted_items": queue_res["deleted"],
                "alerted_items": [],
                "throttled": True,
                "cooldown_remaining": queue_res.get("cooldown_remaining", int(_tme_throttle_remaining())),
            }

        # 2. Gather all posted/active channels (deduplicated by canonical link key)
        raw_channels = await asyncio.to_thread(db.get_active_channels, DB_PATH)
        posted_q_rows = await asyncio.to_thread(db.get_posted_queue_links, DB_PATH)
        default_main = await asyncio.to_thread(db.get_setting, DB_PATH, "main_channel_id") or MAIN_CHANNEL_ID

        # Map canonical key -> posted queue metadata
        q_by_key: dict[str, dict] = {}
        q_by_cid: dict[int, dict] = {}
        for qr in posted_q_rows:
            qd = dict(qr)
            q_link = (qd.get("link") or "").strip()
            q_key = _canonical_telegram_link_key(q_link) or q_link
            if q_key:
                q_by_key[q_key] = qd
            if qd.get("channel_id"):
                q_by_cid[int(qd["channel_id"])] = qd

        by_key: dict[str, dict] = {}
        ordered_targets: list[dict] = []

        # Active channels in `channels` table
        for ch in sorted(raw_channels, key=lambda r: int(r["id"]), reverse=True):
            if not row_get(ch, "is_active", 0):
                continue
            link = (row_get(ch, "link") or "").strip()
            if not link:
                continue
            key = _canonical_telegram_link_key(link) or link
            if key in by_key:
                continue
            cid = int(ch["id"])
            ch_no = get_channel_no(ch)
            q_match = q_by_cid.get(cid) or q_by_key.get(key)
            entry = {
                "channel_id": cid,
                "queue_id": int(q_match["id"]) if q_match else None,
                "channel_no": ch_no,
                "name": (row_get(ch, "name") or (q_match.get("channel_name") if q_match else "") or f"Channel #{ch_no}").strip(),
                "link": link,
                "chat_id": row_get(ch, "chat_id"),
                "target_channel": (q_match.get("target_channel") if q_match else "") or default_main,
                "queue_msg_id": int(q_match["channel_msg_id"]) if (q_match and q_match.get("channel_msg_id")) else None,
                "posted_at": (q_match.get("posted_at") if q_match else "") or "",
            }
            by_key[key] = entry
            ordered_targets.append(entry)

        # Any posted `link_queue` rows whose link isn't in active `channels`
        for qr in posted_q_rows:
            qd = dict(qr)
            q_link = (qd.get("link") or "").strip()
            if not q_link:
                continue
            key = _canonical_telegram_link_key(q_link) or q_link
            if key in by_key:
                continue
            qid = int(qd["id"])
            q_ch_no = qd.get("channel_no") or qd.get("channel_id") or qid
            entry = {
                "channel_id": int(qd["channel_id"]) if qd.get("channel_id") else None,
                "queue_id": qid,
                "channel_no": int(q_ch_no),
                "name": (qd.get("channel_name") or f"Channel #{q_ch_no}").strip(),
                "link": q_link,
                "chat_id": None,
                "target_channel": (qd.get("target_channel") or "").strip() or default_main,
                "queue_msg_id": int(qd["channel_msg_id"]) if qd.get("channel_msg_id") else None,
                "posted_at": str(qd.get("posted_at") or ""),
            }
            by_key[key] = entry
            ordered_targets.append(entry)

        ordered_targets.sort(key=lambda r: (r["channel_no"] or 999999, r["channel_id"] or 999999))

        remind_after = int(os.getenv("CHANNEL_ALERT_REMIND_SECONDS", "3600"))
        recheck_ttl = int(os.getenv("MONITOR_RECHECK_TTL_SECONDS", "1800"))
        step_delay = float(os.getenv("CHANNEL_MONITOR_STEP_DELAY_SECONDS", "4.0" if using_mtproto else "2.5"))
        transient_keywords = ("rate limit", "connection error", "busy", "timeout", "timed out", "could not verify", "throttling")
        throttle_keywords = ("rate limit", "throttling", "429", "floodwait")

        # Select oldest-checked rotating batch of posted channels so MTProto quota stays clean
        now_sel = time.time()
        posted_candidates: list[tuple[float, int, dict]] = []
        for item in ordered_targets:
            c_key = _canonical_telegram_link_key(item["link"]) or item["link"]
            last_chk = _MONITOR_LAST_CHECKED.get(c_key, 0.0)
            if not force_remind and last_chk > 0 and (now_sel - last_chk) < recheck_ttl:
                continue
            posted_candidates.append((last_chk, int(item["channel_no"] or 999999), item))

        posted_candidates.sort(key=lambda t: (t[0], t[1]))
        batch_targets = [t[2] for t in posted_candidates[:p_batch]]

        dead_confirmed: list[tuple[dict, str]] = []
        alive_count = 0
        posted_checked_count = 0
        transient_skips = 0
        posted_throttled = False

        for idx, item in enumerate(batch_targets):
            if idx > 0 or queue_res["checked"] > 0:
                await asyncio.sleep(step_delay)
            cid = item["channel_id"]
            qid = item["queue_id"]
            link = item["link"]
            chat_id = item["chat_id"]
            c_key = _canonical_telegram_link_key(link) or link

            posted_checked_count += 1
            is_alive, detail = await check_channel_link_alive(link, bot=bot, chat_id=chat_id)
            if is_alive:
                alive_count += 1
                _MONITOR_LAST_CHECKED[c_key] = time.time()
                if cid:
                    _MONITOR_NOTIFIED_DEAD.pop(cid, None)
                if qid:
                    _MONITOR_NOTIFIED_QUEUE_DEAD.pop(qid, None)
                continue

            low_detail = (detail or "").lower()
            if any(w in low_detail for w in transient_keywords):
                transient_skips += 1
                if any(w in low_detail for w in throttle_keywords):
                    _mark_tme_throttled(_extract_floodwait_cooldown(detail))
                    posted_throttled = True
                    logger.warning(
                        "[10M LINK MONITOR] Rate limit detected while checking Channel #%s (%s) — pausing remaining scan.",
                        item.get("channel_no") or cid or qid, detail,
                    )
                    break
                await asyncio.sleep(15.0)
                continue

            # Authoritative MTProto answers don't need redundant double-verify; only web fallback does
            final_reason = detail or "Expired or banned"
            if not using_mtproto:
                await asyncio.sleep(2.0)
                is_alive2, detail2 = await check_channel_link_alive(link, bot=bot, chat_id=chat_id, max_attempts=1)
                if is_alive2:
                    alive_count += 1
                    _MONITOR_LAST_CHECKED[c_key] = time.time()
                    if cid:
                        _MONITOR_NOTIFIED_DEAD.pop(cid, None)
                    if qid:
                        _MONITOR_NOTIFIED_QUEUE_DEAD.pop(qid, None)
                    continue

                low_detail2 = (detail2 or "").lower()
                if any(w in low_detail2 for w in transient_keywords):
                    transient_skips += 1
                    if any(w in low_detail2 for w in throttle_keywords):
                        _mark_tme_throttled(_extract_floodwait_cooldown(detail2))
                        posted_throttled = True
                        logger.warning(
                            "[10M LINK MONITOR] Rate limit detected on re-verify of Channel #%s (%s) — pausing remaining scan.",
                            item.get("channel_no") or cid or qid, detail2,
                        )
                        break
                    await asyncio.sleep(15.0)
                    continue
                final_reason = detail2 or detail or "Expired or banned"

            _MONITOR_LAST_CHECKED[c_key] = time.time()
            dead_confirmed.append((item, final_reason))

        # Circuit breaker (web-preview mode): skip alerts if ALL checks failed AND t.me health canary is unreachable
        checked_count = posted_checked_count - transient_skips
        if not using_mtproto and checked_count >= 4 and alive_count == 0 and len(dead_confirmed) == checked_count:
            if not await _is_tme_healthy():
                logger.warning(
                    "[10M LINK MONITOR] %d/%d posted channels failed AND t.me canary failed — skipping alert (outage).",
                    len(dead_confirmed), checked_count,
                )
                return {
                    "queue_checked": queue_res["checked"],
                    "queue_total": queue_res.get("total", queue_res["checked"]),
                    "queue_deleted": len(queue_res["deleted"]),
                    "posted_checked": posted_checked_count,
                    "posted_total": len(ordered_targets),
                    "posted_alerted": 0,
                    "deleted_items": queue_res["deleted"],
                    "alerted_items": [],
                    "throttled": True,
                    "cooldown_remaining": int(_tme_throttle_remaining()),
                }

        now = time.time()
        to_notify: list[dict] = []
        for item, reason in dead_confirmed:
            cid = item["channel_id"]
            qid = item["queue_id"]
            link = item["link"]

            # Re-verify record wasn't deactivated/deleted while scan was running
            if cid:
                fresh_ch = await asyncio.to_thread(db.get_channel, DB_PATH, cid)
                if not fresh_ch or not row_get(fresh_ch, "is_active", 0):
                    _MONITOR_NOTIFIED_DEAD.pop(cid, None)
                    continue
                prev = _MONITOR_NOTIFIED_DEAD.get(cid)
            elif qid:
                fresh_q = await asyncio.to_thread(db.get_queue_link_by_id, DB_PATH, qid)
                if not fresh_q or str(fresh_q["status"]) != "posted":
                    _MONITOR_NOTIFIED_QUEUE_DEAD.pop(qid, None)
                    continue
                prev = _MONITOR_NOTIFIED_QUEUE_DEAD.get(qid)
            else:
                prev = None

            if force_remind or prev is None or prev[0] != link or (now - prev[1]) >= remind_after:
                post_msg_ids_set: set[int] = set()
                target_ch = item["target_channel"] or default_main
                posted_at = item["posted_at"]
                if item["queue_msg_id"]:
                    post_msg_ids_set.add(int(item["queue_msg_id"]))
                if cid:
                    posts = await asyncio.to_thread(db.get_posts_for_channel_exact, DB_PATH, cid, link)
                    for p in posts:
                        if p["channel_msg_id"]:
                            post_msg_ids_set.add(int(p["channel_msg_id"]))
                        if not target_ch and p["target_channel"]:
                            target_ch = str(p["target_channel"])
                        if not posted_at and p["created_at"]:
                            posted_at = str(p["created_at"])

                alert_entry = {
                    "channel_id": cid,
                    "queue_id": qid,
                    "channel_no": item.get("channel_no") or cid or qid,
                    "name": item["name"],
                    "link": link,
                    "reason": reason,
                    "post_msg_ids": sorted(post_msg_ids_set, reverse=True),
                    "target_channel": target_ch,
                    "posted_at": posted_at,
                }
                to_notify.append(alert_entry)
                if cid:
                    _MONITOR_NOTIFIED_DEAD[cid] = (link, now)
                if qid:
                    _MONITOR_NOTIFIED_QUEUE_DEAD[qid] = (link, now)

        logger.info(
            "[10M LINK MONITOR] Pass summary: queue_checked=%d/%d (auto_deleted=%d) | posted_checked=%d/%d | alive=%d | dead=%d | alerted=%d | throttled=%s",
            queue_res["checked"], queue_res.get("total", queue_res["checked"]), len(queue_res["deleted"]),
            posted_checked_count, len(ordered_targets), alive_count, len(dead_confirmed), len(to_notify),
            posted_throttled,
        )

        if to_notify:
            await _notify_admins_of_dead_channels(bot, to_notify)

        return {
            "queue_checked": queue_res["checked"],
            "queue_total": queue_res.get("total", queue_res["checked"]),
            "queue_deleted": len(queue_res["deleted"]),
            "posted_checked": posted_checked_count,
            "posted_total": len(ordered_targets),
            "posted_alerted": len(to_notify),
            "deleted_items": queue_res["deleted"],
            "alerted_items": to_notify,
            "throttled": posted_throttled,
            "cooldown_remaining": int(_tme_throttle_remaining()),
        }


async def channel_link_monitor_worker(bot) -> None:
    """
    Background job running every 10 minutes (600s) in gentle rotating batches:
      - Pending links in `link_queue`: auto-deletes expired/banned links immediately.
      - Posted channels: sends mention alert to admin with full post details & 1-click Delete button.
    """
    startup_delay = int(os.getenv("CHANNEL_MONITOR_STARTUP_DELAY_SECONDS", "90"))
    check_interval = int(os.getenv("CHANNEL_MONITOR_INTERVAL_SECONDS", "600"))
    logger.info(
        "10-minute link monitor started (initial_delay=%ds, interval=%ds — gentle round-robin batches to avoid FloodWait).",
        startup_delay, check_interval,
    )
    first_run = True
    while True:
        try:
            await asyncio.sleep(startup_delay if first_run else check_interval)
            first_run = False
            res = await run_periodic_channel_link_check(bot)
            if res.get("throttled"):
                logger.warning(
                    "[10M LINK MONITOR] Pass paused due to rate-limit cooldown (%ds remaining).",
                    res.get("cooldown_remaining", 0),
                )
            elif res["queue_deleted"] or res["posted_alerted"]:
                logger.warning(
                    "[10M LINK MONITOR] Auto-deleted %d expired queued link(s); alerted admins about %d expired posted channel(s).",
                    res["queue_deleted"], res["posted_alerted"],
                )
            else:
                logger.info(
                    "[10M LINK MONITOR] Periodic batch complete (queue %d/%d, posted %d/%d) — checked links healthy.",
                    res["queue_checked"], res.get("queue_total", res["queue_checked"]),
                    res["posted_checked"], res.get("posted_total", res["posted_checked"]),
                )
        except asyncio.CancelledError:
            break
        except Exception as exc:
            logger.error("Error in channel_link_monitor_worker: %s", exc)
            await asyncio.sleep(60)
async def cmd_delpost(update: Update, ctx: ContextTypes.DEFAULT_TYPE) -> None:
    """Admin command: /delpost <message_id_or_link> to delete a specific post from the channel."""
    if not is_admin(update.effective_user.id):
        return
    args = ctx.args or []
    if not args:
        await update.message.reply_text(
            "<b>Usage:</b> <code>/delpost &lt;message_id_or_link&gt; [channel_id]</code>\n\n"
            "Deletes a promotional post from the channel.\n"
            "• <b>Examples:</b>\n"
            "  <code>/delpost 1234</code>\n"
            "  <code>/delpost https://t.me/c/1234567890/456</code>\n"
            "  <code>/delpost https://t.me/mychannel/456</code>\n\n"
            "💡 <i>Tip: You can also simply forward any channel post to this bot in private chat to delete it with one tap!</i>",
            parse_mode=ParseMode.HTML,
        )
        return

    raw_input = args[0].strip()
    target = args[1].strip() if len(args) > 1 else None
    msg_id = None

    # Parse link formats: https://t.me/c/1234567890/456 or https://t.me/mychannel/456
    if "t.me/" in raw_input:
        clean = raw_input.rstrip("/")
        parts = clean.split("/")
        if len(parts) >= 2 and parts[-1].isdigit():
            msg_id = int(parts[-1])
            channel_part = parts[-2]
            if channel_part.startswith("c"):
                # Private channel link t.me/c/1234567890/456 -> -1001234567890
                cid_num = channel_part[1:]
                if cid_num.isdigit():
                    target = f"-100{cid_num}"
            else:
                target = f"@{channel_part.lstrip('@')}"
    else:
        try:
            msg_id = int(raw_input)
        except ValueError:
            await update.message.reply_text("⚠️ Message ID must be a number or a valid Telegram post link.")
            return

    if not target:
        target = db.get_setting(DB_PATH, "main_channel_id") or MAIN_CHANNEL_ID
    if not target:
        await update.message.reply_text("❌ No target channel configured. Provide channel ID/username as second argument.")
        return

    try:
        try:
            target_chat_id = int(target)
        except (ValueError, TypeError):
            target_chat_id = target
        await ctx.bot.delete_message(chat_id=target_chat_id, message_id=msg_id)
        # Also clean up from DB if found
        conn = db.get_connection(DB_PATH)
        conn.execute("DELETE FROM posts WHERE channel_msg_id = ?", (msg_id,))
        conn.commit()
        await update.message.reply_text(
            f"✅ <b>Successfully Deleted Post!</b>\n\n"
            f"• <b>Message ID:</b> <code>{msg_id}</code>\n"
            f"• <b>Channel:</b> <code>{target}</code>",
            parse_mode=ParseMode.HTML,
        )
    except Exception as exc:
        await update.message.reply_text(
            f"❌ <b>Could not delete message:</b> {exc}\n\n"
            f"• Target: <code>{target}</code>\n"
            f"• Message ID: <code>{msg_id}</code>\n"
            f"⚠️ <i>Check if the bot is Administrator in that channel with 'Delete Messages' permission!</i>",
            parse_mode=ParseMode.HTML,
        )


_TG_LINK_EXTRACT_RE = re.compile(
    r"(?:https?://)?(?:www\.)?(?:t\.me|telegram\.me)/(?:\+[A-Za-z0-9_-]+|joinchat/[A-Za-z0-9_-]+|s/[A-Za-z0-9_]{4,}|[A-Za-z0-9_]{4,})(?:\?[A-Za-z0-9_=&-]+)?"
    r"|(?<!\S)@[A-Za-z][A-Za-z0-9_]{3,}",
    re.IGNORECASE,
)


def _canonical_telegram_link_key(link: str) -> str:
    """
    Build a canonical comparison key for a Telegram channel link so invite links
    (t.me/+HASH and t.me/joinchat/HASH) and public links (@user, t.me/user, t.me/s/user) match reliably.
    """
    raw = (link or "").strip().rstrip(".,;:!)>]}")
    if not raw:
        return ""
    if raw.startswith("@"):
        return f"user:{raw.lstrip('@').lower()}"

    cleaned = re.sub(
        r"^(?:https?://)?(?:www\.)?(?:t\.me|telegram\.me)/",
        "",
        raw,
        flags=re.IGNORECASE,
    ).split("?", 1)[0].strip("/")

    if cleaned.startswith("+"):
        return f"invite:{cleaned[1:]}"
    if cleaned.lower().startswith("joinchat/"):
        return f"invite:{cleaned.split('/', 1)[1].strip('/')}"
    if cleaned.lower().startswith("s/"):
        cleaned = cleaned.split("/", 1)[1].strip("/")
    return f"user:{cleaned.split('/', 1)[0].lower()}"


def extract_telegram_links(raw_text: str, entities=None) -> list[str]:
    """Extract and normalize unique Telegram channel links from text and message entities."""
    candidates: list[str] = []
    if raw_text:
        for match in _TG_LINK_EXTRACT_RE.finditer(raw_text):
            candidates.append(match.group(0).strip().rstrip(".,;:!)>]}"))

    if entities:
        for ent in entities:
            ent_url = getattr(ent, "url", None)
            if ent_url:
                for match in _TG_LINK_EXTRACT_RE.finditer(ent_url):
                    candidates.append(match.group(0).strip().rstrip(".,;:!)>]}"))

    normalized_links: list[str] = []
    seen: set[str] = set()
    for item in candidates:
        if not item:
            continue
        if item.startswith("@"):
            slug = item.lstrip("@")
            if slug.lower() in (
                "checklinks", "monitor", "newlinks", "comparelinks",
                "unadded", "missinglinks", "restlinks", "cancel",
            ):
                continue
            norm = f"https://t.me/{slug}"
        elif item.lower().startswith(("http://", "https://")):
            norm = re.sub(
                r"^https?://(?:www\.)?(?:t\.me|telegram\.me)/",
                "https://t.me/",
                item,
                flags=re.IGNORECASE,
            )
        else:
            path_part = item.split("/", 1)[1] if "/" in item else item
            norm = f"https://t.me/{path_part}"

        canon_key = _canonical_telegram_link_key(norm) or norm
        if canon_key not in seen:
            seen.add(canon_key)
            normalized_links.append(norm)

    return normalized_links


async def _run_checklinks_validation(
    update: Update, ctx: ContextTypes.DEFAULT_TYPE, links: list[str]
) -> int:
    """
    Validate provided Telegram channel links without deleting any channel messages.
    Separates results into:
    - New working links (not present in active bot channels yet) + tap-to-copy block
    - Already present channels (extracted separately with existing channel details & live status)
    - Expired / banned / invalid links
    """
    msg = await update.effective_message.reply_text(
        f"🔍 <b>Validating {len(links)} channel link(s)...</b>\nPlease wait.",
        parse_mode=ParseMode.HTML,
    )

    active_channels = await asyncio.to_thread(db.get_active_channels, DB_PATH)
    active_by_key: dict[str, dict] = {}
    for ch in active_channels:
        ch_link = (row_get(ch, "link") or "").strip()
        key = _canonical_telegram_link_key(ch_link)
        if key:
            active_by_key[key] = dict(ch)

    new_working_links: list[tuple[str, str]] = []
    already_present_links: list[tuple[str, dict, bool, str]] = []
    dead_links: list[tuple[str, str]] = []

    for idx, link in enumerate(links):
        if idx > 0:
            await asyncio.sleep(1.0)
        canon_key = _canonical_telegram_link_key(link)
        existing_ch = active_by_key.get(canon_key) if canon_key else None
        is_alive, detail = await check_channel_link_alive(
            link,
            bot=ctx.bot,
            chat_id=existing_ch.get("chat_id") if existing_ch else None,
        )
        if existing_ch:
            already_present_links.append((link, existing_ch, is_alive, detail))
        elif is_alive:
            new_working_links.append((link, detail))
        else:
            dead_links.append((link, detail))

    lines: list[str] = [
        "📊 <b>Channel Links Validation Report</b>",
        (
            f"Total Checked: <b>{len(links)}</b> • "
            f"✅ New Working: <b>{len(new_working_links)}</b> • "
            f"📌 Already Present: <b>{len(already_present_links)}</b> • "
            f"❌ Not Working: <b>{len(dead_links)}</b>\n"
        ),
    ]

    if new_working_links:
        lines.append(f"✅ <b>New Working Links ({len(new_working_links)}):</b>")
        for i, (w_link, w_detail) in enumerate(new_working_links, 1):
            safe_detail = html.escape(w_detail) if w_detail else "Active"
            lines.append(f"{i}. <code>{html.escape(w_link)}</code> — <b>{safe_detail}</b>")

        only_urls = "\n".join(html.escape(w_link) for w_link, _ in new_working_links)
        lines.append(f"\n📋 <b>New Working Links Only (Tap to Copy):</b>\n<pre>{only_urls}</pre>")
    elif already_present_links and not dead_links:
        lines.append("ℹ️ <b>All provided links are already present in the bot.</b>")
    elif not already_present_links:
        lines.append("⚠️ <b>No working links found among the provided links.</b>")
    else:
        lines.append("ℹ️ <b>No new working links found (valid links are already present in the bot).</b>")

    if already_present_links:
        lines.append(f"\n📌 <b>Channel Already Present in Bot ({len(already_present_links)}):</b>")
        for i, (a_link, ch_info, is_alive, detail) in enumerate(already_present_links, 1):
            ch_no = get_channel_no(ch_info)
            ch_name = html.escape(str(ch_info.get("name") or f"Channel #{ch_no}"))
            live_tag = "✅ Working" if is_alive else f"❌ {html.escape(detail)}"
            lines.append(
                f"{i}. <code>{html.escape(a_link)}</code> — "
                f"<b>Channel already present</b> (<b>{ch_name}</b> • Channel #{ch_no} • {live_tag})"
            )

    if dead_links:
        lines.append(f"\n❌ <b>Expired / Not Working Links ({len(dead_links)}):</b>")
        for i, (d_link, d_reason) in enumerate(dead_links, 1):
            lines.append(f"{i}. <code>{html.escape(d_link)}</code> — <i>{html.escape(d_reason)}</i>")

    full_text = "\n".join(lines)
    if len(full_text) <= 4096:
        await msg.edit_text(full_text, parse_mode=ParseMode.HTML, disable_web_page_preview=True)
    else:
        await msg.edit_text(
            full_text[:4000] + "\n\n<i>(Continued below...)</i>",
            parse_mode=ParseMode.HTML,
            disable_web_page_preview=True,
        )
        remaining = full_text[4000:]
        while remaining:
            chunk = remaining[:4000]
            remaining = remaining[4000:]
            await update.effective_message.reply_text(
                chunk, parse_mode=ParseMode.HTML, disable_web_page_preview=True
            )

    return ConversationHandler.END


async def cmd_checklinks(update: Update, ctx: ContextTypes.DEFAULT_TYPE) -> int:
    """Admin command: prompt admin to send channel links, then validate and extract new working links."""
    user = update.effective_user
    if not user or not is_admin(user.id):
        return ConversationHandler.END

    raw_text = (update.effective_message.text or "") if update.effective_message else ""
    body_after_cmd = re.sub(r"^/(?:checklinks|monitor)(?:@\S+)?\s*", "", raw_text, count=1, flags=re.IGNORECASE)
    entities = update.effective_message.entities if update.effective_message else None
    provided_links = extract_telegram_links(body_after_cmd, entities=entities)

    if provided_links:
        return await _run_checklinks_validation(update, ctx, provided_links)

    await update.effective_message.reply_text(
        "🔍 <b>Check Channel Links</b>\n\n"
        "Please send the channel link(s) you want to validate (one per line, or separated by spaces).\n\n"
        "✅ I will validate all links, separate any <b>already present channels</b>, and give you the <b>new working links</b>.\n"
        "🛡️ <i>No messages or posts will be deleted from any channel.</i>\n\n"
        "Type /cancel anytime to abort.",
        parse_mode=ParseMode.HTML,
    )
    return CHECKLINKS_WAIT


async def checklinks_receive_links(update: Update, ctx: ContextTypes.DEFAULT_TYPE) -> int:
    """Receive channel links sent by admin after /checklinks and validate them."""
    user = update.effective_user
    if not user or not is_admin(user.id):
        return ConversationHandler.END

    msg = update.effective_message
    raw_text = (msg.text or msg.caption or "") if msg else ""
    entities = (msg.entities or msg.caption_entities) if msg else None
    links = extract_telegram_links(raw_text, entities=entities)

    if not links:
        await msg.reply_text(
            "⚠️ <b>No valid Telegram channel links found in your message.</b>\n\n"
            "Please send one or more channel links (e.g. <code>https://t.me/+xxxx</code> or <code>https://t.me/channelname</code>), or type /cancel to abort.",
            parse_mode=ParseMode.HTML,
        )
        return CHECKLINKS_WAIT

    return await _run_checklinks_validation(update, ctx, links)


async def _run_newlinks_comparison(
    update: Update, ctx: ContextTypes.DEFAULT_TYPE, links: list[str]
) -> int:
    """Compare provided links with active channels in DB and return the links not added in bot yet."""
    active_channels = await asyncio.to_thread(db.get_active_channels, DB_PATH)

    active_by_key: dict[str, dict] = {}
    for ch in active_channels:
        ch_link = (row_get(ch, "link") or "").strip()
        key = _canonical_telegram_link_key(ch_link)
        if key:
            active_by_key[key] = dict(ch)

    not_added_links: list[str] = []
    already_added_links: list[tuple[str, dict]] = []

    for link in links:
        key = _canonical_telegram_link_key(link)
        matched_ch = active_by_key.get(key) if key else None
        if matched_ch:
            already_added_links.append((link, matched_ch))
        else:
            not_added_links.append(link)

    lines: list[str] = [
        "🆕 <b>Unadded Channel Links Report</b>",
        (
            f"Provided: <b>{len(links)}</b> • "
            f"🆕 Not Added Yet: <b>{len(not_added_links)}</b> • "
            f"✅ Already Active in Bot: <b>{len(already_added_links)}</b>\n"
        ),
    ]

    if not_added_links:
        lines.append(f"🆕 <b>Links NOT Added in Bot Yet ({len(not_added_links)}):</b>")
        for i, n_link in enumerate(not_added_links, 1):
            lines.append(f"{i}. <code>{html.escape(n_link)}</code>")

        copy_block = "\n".join(html.escape(n_link) for n_link in not_added_links)
        lines.append(f"\n📋 <b>Not Added Links Only (Tap to Copy):</b>\n<pre>{copy_block}</pre>")
    else:
        lines.append("✅ <b>All provided links are already active in the bot!</b>")

    if already_added_links:
        lines.append(f"\n✅ <b>Already Active in Bot ({len(already_added_links)}):</b>")
        for i, (a_link, ch_info) in enumerate(already_added_links, 1):
            ch_no = get_channel_no(ch_info)
            ch_name = html.escape(str(ch_info.get("name") or f"Channel #{ch_no}"))
            lines.append(f"{i}. <code>{html.escape(a_link)}</code> — <b>{ch_name}</b> (Channel #{ch_no})")

    full_text = "\n".join(lines)
    msg = update.effective_message
    if len(full_text) <= 4096:
        await msg.reply_text(full_text, parse_mode=ParseMode.HTML, disable_web_page_preview=True)
    else:
        remaining = full_text
        while remaining:
            chunk = remaining[:4000]
            remaining = remaining[4000:]
            await msg.reply_text(chunk, parse_mode=ParseMode.HTML, disable_web_page_preview=True)

    return ConversationHandler.END


async def cmd_newlinks(update: Update, ctx: ContextTypes.DEFAULT_TYPE) -> int:
    """Admin command: ask admin to send channel links, compare with active bot links, and return unadded links."""
    user = update.effective_user
    if not user or not is_admin(user.id):
        return ConversationHandler.END

    raw_text = (update.effective_message.text or "") if update.effective_message else ""
    body_after_cmd = re.sub(
        r"^/(?:newlinks|comparelinks|unadded|missinglinks|restlinks)(?:@\S+)?\s*",
        "",
        raw_text,
        count=1,
        flags=re.IGNORECASE,
    )
    entities = update.effective_message.entities if update.effective_message else None
    provided_links = extract_telegram_links(body_after_cmd, entities=entities)

    if provided_links:
        return await _run_newlinks_comparison(update, ctx, provided_links)

    await update.effective_message.reply_text(
        "🆕 <b>Find Unadded Channel Links</b>\n\n"
        "Please send your list of channel links (one per line, or separated by spaces).\n\n"
        "🔍 I will compare them with all <b>active links in the bot</b> and send you the remaining links that are <b>not added in the bot yet</b>.\n\n"
        "Type /cancel anytime to abort.",
        parse_mode=ParseMode.HTML,
    )
    return NEWLINKS_WAIT


async def newlinks_receive_links(update: Update, ctx: ContextTypes.DEFAULT_TYPE) -> int:
    """Receive channel links sent by admin after /newlinks and return those not active in the bot yet."""
    user = update.effective_user
    if not user or not is_admin(user.id):
        return ConversationHandler.END

    msg = update.effective_message
    raw_text = (msg.text or msg.caption or "") if msg else ""
    entities = (msg.entities or msg.caption_entities) if msg else None
    links = extract_telegram_links(raw_text, entities=entities)

    if not links:
        await msg.reply_text(
            "⚠️ <b>No valid Telegram channel links found in your message.</b>\n\n"
            "Please send one or more channel links (e.g. <code>https://t.me/+xxxx</code> or <code>https://t.me/channelname</code>), or type /cancel to abort.",
            parse_mode=ParseMode.HTML,
        )
        return NEWLINKS_WAIT

    return await _run_newlinks_comparison(update, ctx, links)


async def cmd_setchatid(update: Update, ctx: ContextTypes.DEFAULT_TYPE) -> None:
    """Quick admin command to attach a Chat ID to a channel for anti-leak protection."""
    if not is_admin(update.effective_user.id):
        return
    args = ctx.args or []
    if len(args) < 2:
        channels = get_active_channels_cached()
        ch_list = "\n".join(
            f"• <code>/setchatid {get_channel_no(c)} &lt;chat_id&gt;</code> — <b>{html.escape(c['name'] or '')}</b> (Chat ID: {row_get(c, 'chat_id') or '❌ Not Set'})"
            for c in channels
        )
        await update.message.reply_text(
            "🛡️ <b>Set Channel Chat ID (Anti-Leak Protection)</b>\n\n"
            "Attaching a Chat ID enables:\n"
            "1️⃣ <b>Blocked Channel Previews:</b> Users cannot view channel messages before joining\n"
            "2️⃣ <b>Join-Request Firewall:</b> Links are non-transferable (forwarded/copied links cannot be used by others)\n"
            "3️⃣ <b>15-Minute Link Expiration:</b> Links self-destruct shortly after generation\n\n"
            f"<b>Usage:</b>\n{ch_list}\n\n"
            "💡 <i>Tip: Forward any message from your private VIP channel to this bot in private chat to automatically detect its Chat ID!</i>",
            parse_mode=ParseMode.HTML,
        )
        return
    try:
        raw_num = int(args[0].lstrip("#"))
        target_chat_id = args[1].strip()
    except ValueError:
        await update.message.reply_text("⚠️ Invalid channel tag. Use numbers only.")
        return

    ch = db.get_channel_by_number(DB_PATH, raw_num) or db.get_channel(DB_PATH, raw_num)
    if not ch:
        await update.message.reply_text("❌ Channel not found.")
        return
    channel_id = int(ch["id"])
    ch_no = get_channel_no(ch)

    db.update_channel(DB_PATH, channel_id, chat_id=target_chat_id)
    invalidate_channel_cache()
    await update.message.reply_text(
        f"✅ <b>Anti-Leak Protection Enabled for #{ch_no} {html.escape(ch['name'] or '')}!</b>\n\n"
        f"• <b>Chat ID:</b> <code>{target_chat_id}</code>\n"
        f"• <b>Join Requests:</b> Active ✅ (previews blocked)\n"
        f"• <b>Anti-Copy Firewall:</b> Active ✅ (unauthorized users rejected)\n\n"
        f"⚠️ <i>Make sure this bot is added as an <b>Administrator</b> in that channel with 'Invite Users via Link' and 'Manage Join Requests' permissions!</i>",
        parse_mode=ParseMode.HTML,
    )


async def handle_admin_forward(update: Update, ctx: ContextTypes.DEFAULT_TYPE) -> None:
    """Detect forwarded messages from channels to delete post or link Chat ID."""
    msg = update.effective_message
    user = update.effective_user
    if not user or not is_admin(user.id) or not msg:
        return
    forward_chat = msg.forward_from_chat
    if forward_chat and forward_chat.type in ("channel", "supergroup"):
        chat_id = forward_chat.id
        title = forward_chat.title or "Channel"
        fwd_msg_id = msg.forward_from_message_id

        buttons = []
        if fwd_msg_id:
            buttons.append([
                InlineKeyboardButton(f"🗑️ Delete this Post #{fwd_msg_id} from Channel Now", callback_data=f"del_fwd_post:{chat_id}:{fwd_msg_id}")
            ])

        channels = get_active_channels_cached()
        # Prioritize channels without chat_id set (newest first), capped at 25 buttons
        # so the inline keyboard never exceeds Telegram's 10 KB reply_markup limit.
        ordered_channels = sorted(
            channels,
            key=lambda c: (bool(row_get(c, "chat_id")), -get_channel_no(c)),
        )
        for c in ordered_channels[:25]:
            ch_no = get_channel_no(c)
            buttons.append([
                InlineKeyboardButton(
                    f"🛡️ Link Chat ID to [#{ch_no}] {(c['name'] or '')[:26]}",
                    callback_data=f"link_cid:{c['id']}:{chat_id}",
                )
            ])

        info_lines = [
            f"📢 <b>Forwarded Channel Post Detected!</b>\n",
            f"• <b>Channel:</b> <b>{title}</b>",
            f"• <b>Chat ID:</b> <code>{chat_id}</code>",
        ]
        if fwd_msg_id:
            info_lines.append(f"• <b>Message ID:</b> <code>{fwd_msg_id}</code>")
        if len(ordered_channels) > 25:
            info_lines.append(
                f"\nℹ️ <i>Showing top 25 channels. To link any other channel ID directly, use:</i>\n"
                f"<code>/setchatid &lt;channel_id&gt; {chat_id}</code>"
            )

        info_lines.append("\n<b>Choose an action:</b>")
        await msg.reply_text(
            "\n".join(info_lines),
            parse_mode=ParseMode.HTML,
            reply_markup=InlineKeyboardMarkup(buttons) if buttons else None,
        )


async def cb_del_fwd_post(update: Update, ctx: ContextTypes.DEFAULT_TYPE) -> None:
    """One-click delete post from channel callback."""
    query = update.callback_query
    await query.answer()
    if not is_admin(update.effective_user.id):
        return
    parts = query.data.split(":")
    if len(parts) < 3:
        return
    chat_id = parts[1]
    msg_id = int(parts[2])

    try:
        try:
            target_chat_id = int(chat_id)
        except (ValueError, TypeError):
            target_chat_id = chat_id
        await ctx.bot.delete_message(chat_id=target_chat_id, message_id=msg_id)
        # Also clean up from DB if found
        conn = db.get_connection(DB_PATH)
        conn.execute("DELETE FROM posts WHERE channel_msg_id = ?", (msg_id,))
        conn.commit()
        await query.edit_message_text(
            f"✅ <b>Successfully deleted post #{msg_id} from channel!</b>\n\n"
            f"• Channel ID: <code>{chat_id}</code>\n"
            f"• Message ID: <code>{msg_id}</code>",
            parse_mode=ParseMode.HTML,
        )
    except Exception as exc:
        await query.edit_message_text(
            f"❌ <b>Could not delete message #{msg_id}:</b> {exc}\n\n"
            f"⚠️ <i>Make sure this bot is promoted to <b>Administrator</b> in that channel with 'Delete Messages' permission!</i>",
            parse_mode=ParseMode.HTML,
        )


async def cb_link_chatid(update: Update, ctx: ContextTypes.DEFAULT_TYPE) -> None:
    """Handle clicking inline button to attach Chat ID."""
    query = update.callback_query
    await query.answer()
    parts = query.data.split(":")
    channel_id = int(parts[1])
    chat_id = parts[2]
    ch = db.get_channel(DB_PATH, channel_id)
    if not ch:
        await query.edit_message_text("❌ Channel not found.")
        return
    db.update_channel(DB_PATH, channel_id, chat_id=chat_id)
    await query.edit_message_text(
        f"✅ <b>Anti-Leak Protection Enabled for {ch['name']}!</b>\n\n"
        f"• <b>Chat ID:</b> <code>{chat_id}</code>\n"
        f"• <b>Join Requests:</b> Active ✅ (previews blocked)\n"
        f"• <b>Anti-Copy Firewall:</b> Active ✅ (unauthorized users rejected)\n\n"
        f"<i>Please verify the bot is an Administrator in this channel!</i>",
        parse_mode=ParseMode.HTML,
    )


async def handle_my_chat_member(update: Update, ctx: ContextTypes.DEFAULT_TYPE) -> None:
    """Auto-detect when bot is added as admin to a matching channel and save chat_id."""
    chat = update.effective_chat
    my_member = update.my_chat_member
    if not chat or not my_member:
        return
    if chat.type in ("channel", "supergroup"):
        new_status = my_member.new_chat_member.status
        if new_status in (ChatMemberStatus.ADMINISTRATOR, "administrator"):
            if chat.id in MANDATORY_CHANNELS:
                _UNREACHABLE_MANDATORY_UNTIL.pop(chat.id, None)
                CHANNEL_INFO_CACHE.pop(chat.id, None)
                _mandatory_cache.clear()
                logger.info("Bot is now admin in mandatory channel: %s (ID: %d) — live force-join active.", chat.title, chat.id)
                return
            default_main = db.get_setting(DB_PATH, "main_channel_id") or MAIN_CHANNEL_ID
            if default_main and str(chat.id) == str(default_main).strip():
                return
            logger.info("Bot added as admin to channel: %s (ID: %d)", chat.title, chat.id)
            channels = db.get_all_channels(DB_PATH)
            for ch in channels:
                if (ch["name"] or "").strip().lower() == (chat.title or "").strip().lower() and not row_get(ch, "chat_id"):
                    db.update_channel(DB_PATH, ch["id"], chat_id=str(chat.id))
                    invalidate_channel_cache()
                    logger.info("Auto-assigned chat_id %d to channel %s (#%d)", chat.id, ch["name"], ch["id"])
                    break


async def _deliver_private_channel_link(
    update: Update,
    ctx: ContextTypes.DEFAULT_TYPE,
    *,
    channel_name: str,
    link: str,
    queue_id: Optional[int] = None,
    channel_id: Optional[int] = None,
    channel_number: Optional[int] = None,
    chat_id: Optional[str] = None,
    edit_query=None,
) -> None:
    """
    Deliver a 100% free private channel link EXCLUSIVELY in private DM with the bot,
    with `protect_content=True` (non-forwardable, non-copiable) and no plaintext URL.
    """
    user = update.effective_user
    if not user:
        return
    uid = int(user.id)

    if await is_user_banned(uid):
        deny_txt = "🚫 Access denied. You are restricted from using this bot."
        if edit_query is not None:
            try:
                await edit_query.answer(deny_txt, show_alert=True)
                return
            except Exception:
                pass
        await reply_or_send_text(update, ctx, deny_txt, protect_content=True)
        return

    # Never expose private channel links in group/channel chats — redirect to private DM
    eff_chat = update.effective_chat
    if eff_chat and eff_chat.type != "private":
        deep = f"https://t.me/{BOT_USERNAME}?start=c_{channel_id}" if channel_id else f"https://t.me/{BOT_USERNAME}"
        await reply_or_send_text(
            update,
            ctx,
            "🔒 Private channel links can only be opened inside direct messages with this bot.",
            reply_markup=InlineKeyboardMarkup([[InlineKeyboardButton("🔓 Open Private Bot Chat", url=deep)]]),
            protect_content=True,
        )
        return

    # Defense-in-depth: ALWAYS verify mandatory channel membership live before delivering any link
    unjoined = await get_unjoined_mandatory_channels(ctx.bot, uid, bypass_cache=True)
    if unjoined:
        resume_tok = (
            f"c_{channel_id}" if channel_id is not None
            else (f"q_{queue_id}" if queue_id is not None else "menu")
        )
        await send_mandatory_channels_prompt(edit_query or update, ctx, unjoined, resume_tok)
        return

    resolved_no = channel_number
    if resolved_no is None and channel_id is not None:
        ch_row = await db_get_channel(int(channel_id))
        if ch_row:
            resolved_no = get_channel_no(ch_row)
            if not chat_id:
                chat_id = row_get(ch_row, "chat_id")
    if resolved_no is None:
        resolved_no = channel_id if channel_id is not None else queue_id

    join_url, is_join_req = await _resolve_private_join_url(
        ctx.bot,
        uid,
        channel_name,
        link,
        channel_id=channel_id,
        chat_id=chat_id,
    )
    if not join_url or not join_url.startswith(("http://", "https://")):
        err_txt = "❌ Channel link is currently unavailable. Please try another channel from /menu."
        if edit_query is not None:
            try:
                await edit_query.message.delete()
            except Exception:
                pass
        await ctx.bot.send_message(
            chat_id=uid,
            text=err_txt,
            parse_mode=ParseMode.HTML,
            protect_content=True,
        )
        return

    text, markup = build_bot_channel_delivery_card(
        channel_name=channel_name,
        join_url=join_url,
        channel_number=resolved_no,
        is_join_request=is_join_req,
    )

    # Delete previous /menu message (if navigated inline) and send a FRESH protected message
    # because editMessageText cannot upgrade an unprotected message to protect_content=True.
    if edit_query is not None and getattr(edit_query, "message", None):
        try:
            await edit_query.message.delete()
        except Exception:
            pass

    await ctx.bot.send_message(
        chat_id=uid,
        text=text,
        parse_mode=ParseMode.HTML,
        reply_markup=markup,
        protect_content=True,
        disable_web_page_preview=True,
    )


async def handle_start_queue_link(update: Update, ctx: ContextTypes.DEFAULT_TYPE, queue_id: int) -> None:
    """Handle user tapping 'Get Channel Link' on a Main Channel post (?start=q_<id>)."""
    q_row = await db_get_queue_link(queue_id)
    if not q_row:
        await reply_or_send_text(
            update, ctx,
            "❌ This channel link is no longer available. Use /menu to browse all channels.",
            protect_content=True,
        )
        return

    ch_id_raw = row_get(q_row, "channel_id")
    ch_id: Optional[int] = int(ch_id_raw) if ch_id_raw else None
    ch_row = await db_get_channel(ch_id) if ch_id else None
    if not ch_row and q_row["link"]:
        ch_row = await asyncio.to_thread(db.get_channel_by_link, DB_PATH, q_row["link"])
        if ch_row:
            ch_id = int(ch_row["id"])

    if ch_row and not row_get(ch_row, "is_active", 1):
        await reply_or_send_text(
            update, ctx,
            "❌ This channel is currently unavailable. Use /menu to browse active channels.",
            protect_content=True,
        )
        return

    ch_no = (
        get_channel_no(ch_row)
        if ch_row
        else (int(row_get(q_row, "channel_no")) if row_get(q_row, "channel_no") is not None else queue_id)
    )
    ch_name = row_get(q_row, "channel_name") or (row_get(ch_row, "name") if ch_row else "") or f"VIP Channel #{ch_no}"

    await _deliver_private_channel_link(
        update,
        ctx,
        channel_name=ch_name,
        link=q_row["link"],
        queue_id=queue_id,
        channel_id=ch_id,
        channel_number=ch_no,
        chat_id=row_get(ch_row, "chat_id") if ch_row else None,
    )


async def handle_start_buy_post(update: Update, ctx: ContextTypes.DEFAULT_TYPE, post_id: int) -> None:
    """Handle user opening bot via deep-link button from a channel post (?start=buy_<post_id>)."""
    post = await db_get_post(post_id)
    if not post:
        await reply_or_send_text(
            update, ctx,
            "❌ This post is no longer available. Use /menu to see all channels.",
            protect_content=True,
        )
        return

    channel_id = post["channel_id"]
    channel = await db_get_channel(channel_id)
    if not channel or not row_get(channel, "is_active", 1):
        await reply_or_send_text(update, ctx, "❌ This channel is currently unavailable.", protect_content=True)
        return

    await _deliver_private_channel_link(
        update,
        ctx,
        channel_name=channel["name"],
        link=channel["link"],
        channel_id=channel_id,
        channel_number=get_channel_no(channel),
        chat_id=row_get(channel, "chat_id"),
    )


async def handle_start_buy_channel(update: Update, ctx: ContextTypes.DEFAULT_TYPE, channel_id: int) -> None:
    """Handle direct channel deep link (?start=c_<channel_id>)."""
    channel = await db_get_channel(channel_id)
    if not channel or not row_get(channel, "is_active", 1):
        await reply_or_send_text(update, ctx, "❌ This channel is currently unavailable.", protect_content=True)
        return

    await _deliver_private_channel_link(
        update,
        ctx,
        channel_name=channel["name"],
        link=channel["link"],
        channel_id=channel_id,
        channel_number=get_channel_no(channel),
        chat_id=row_get(channel, "chat_id"),
    )


async def cmd_start(update: Update, ctx: ContextTypes.DEFAULT_TYPE) -> None:
    user = update.effective_user
    if not user:
        return
    if await is_user_banned(user.id):
        await reply_or_send_text(
            update, ctx, "🚫 Access denied. You are restricted from using this bot.", protect_content=True
        )
        return

    # Mandatory channel check (upsert_user handled by track_user_action_fast)
    unjoined = await get_unjoined_mandatory_channels(ctx.bot, user.id)
    if unjoined:
        arg_val = ctx.args[0].strip() if ctx.args else "start"
        await send_mandatory_channels_prompt(update, ctx, unjoined, arg_val)
        return

    # Check for deep-linking arguments: /start q_{queue_id}, /start buy_{post_id}, or /start c_{channel_id}
    if ctx.args:
        arg = ctx.args[0].strip()
        if arg.startswith("q_"):
            try:
                queue_id = int(arg.split("_")[1])
                return await handle_start_queue_link(update, ctx, queue_id)
            except (IndexError, ValueError):
                pass
        elif arg.startswith("buy_") or arg.startswith("post_") or arg.startswith("free_"):
            try:
                post_id = int(arg.split("_")[1])
                return await handle_start_buy_post(update, ctx, post_id)
            except (IndexError, ValueError):
                pass
        elif arg.startswith("c_"):
            try:
                channel_id = int(arg.split("_")[1])
                return await handle_start_buy_channel(update, ctx, channel_id)
            except (IndexError, ValueError):
                pass

    welcome = (
        f"<blockquote><b>🌟 Welcome, {html.escape(user.first_name or 'Friend')}! 🌟</b></blockquote>\n"
        f"<blockquote><b>💎 PRIVATE VIP CHANNELS PORTAL 💎</b>\n"
        f"🚀 <i>Instant 100% Free access to private Telegram channels — Bot Users Only!</i></blockquote>\n"
        f"<blockquote><b>📖 HOW IT WORKS (3 SIMPLE STEPS):</b>\n"
        f"1️⃣ <b>Browse Channels:</b> Type /menu or tap <b>'Get Channel Link'</b> on any Main Channel post.\n"
        f"2️⃣ <b>Open Private Access:</b> Tap the protected join button sent to you inside this bot.\n"
        f"3️⃣ <b>Join Directly:</b> 100% Free &amp; Ad-Free (links are protected and cannot be forwarded/copied).</blockquote>\n"
        f"<blockquote><b>📌 QUICK SHORTCUTS:</b>\n"
        f"🛍️ /menu — Browse all active channels\n"
        f"ℹ️ /help — How to unlock links &amp; FAQ guide\n"
        f"──────────────────────────\n"
        f"🏆 Admin - {ADMIN_CONTACT}</blockquote>"
    )
    welcome_kb = InlineKeyboardMarkup([
        [InlineKeyboardButton("🛍️ Browse VIP Channels", callback_data="back_menu")],
        [InlineKeyboardButton("📖 User Guide & FAQ", callback_data="guide_help")],
    ])
    await reply_or_send_text(update, ctx, welcome, reply_markup=welcome_kb, protect_content=True)


async def cmd_menu(update: Update, ctx: ContextTypes.DEFAULT_TYPE) -> None:
    user = update.effective_user
    if not user:
        return
    if await is_user_banned(user.id):
        await reply_or_send_text(
            update, ctx, "🚫 Access denied. You are restricted from using this bot.", protect_content=True
        )
        return

    if update.effective_chat and update.effective_chat.type != "private":
        await reply_or_send_text(
            update,
            ctx,
            "🔒 Open this bot in private chat to browse and access protected channel links:",
            reply_markup=InlineKeyboardMarkup([[
                InlineKeyboardButton("🛍️ Open Private Channels Menu", url=f"https://t.me/{BOT_USERNAME}?start=menu")
            ]]),
            protect_content=True,
        )
        return

    unjoined = await get_unjoined_mandatory_channels(ctx.bot, user.id)
    if unjoined:
        await send_mandatory_channels_prompt(update, ctx, unjoined, "menu")
        return

    channels = get_active_channels_cached()
    if not channels:
        await reply_or_send_text(
            update, ctx, "😔 No channels available right now. Check back soon!", protect_content=True
        )
        return

    sort_by = "num_asc"
    if ctx.user_data is not None:
        ctx.user_data["menu_sort"] = sort_by
        ctx.user_data["menu_page"] = 0
    text = build_menu_text(len(channels), page=0)
    await reply_or_send_text(
        update, ctx,
        text,
        reply_markup=channel_list_keyboard(channels, "view", sort_by=sort_by, page=0),
        protect_content=True,
    )


async def cmd_mypurchases(update: Update, ctx: ContextTypes.DEFAULT_TYPE) -> None:
    """Redirect legacy /mypurchases command to /menu since all channels are free & private."""
    await cmd_menu(update, ctx)


async def cb_mypurchases_page(update: Update, ctx: ContextTypes.DEFAULT_TYPE) -> None:
    query = update.callback_query
    if query:
        await query.answer("Use /menu to browse all channels.")


async def cmd_help(update: Update, ctx: ContextTypes.DEFAULT_TYPE) -> None:
    """Detailed user and admin instruction guide."""
    uid = update.effective_user.id
    admin_status = is_admin(uid)
    if not admin_status:
        unjoined = await get_unjoined_mandatory_channels(ctx.bot, uid, bypass_cache=True)
        if unjoined:
            await send_mandatory_channels_prompt(update, ctx, unjoined, "help")
            return

    guide = (
        "<blockquote><b>📖 BOT INSTRUCTIONS &amp; USER GUIDE 📖</b></blockquote>\n"
        "<blockquote>Welcome to the <b>Free Private Channel Link Provider</b>! Here is your guide:\n\n"
        "🔗 <b>HOW TO JOIN ANY CHANNEL (100% FREE):</b>\n"
        "1️⃣ <b>Browse:</b> Open /menu or tap <b>'Get Channel Link'</b> on any Main Channel post.\n"
        "2️⃣ <b>Verify Once:</b> Join Sponsor Channels if prompted (Bot Users Only).\n"
        "3️⃣ <b>Join Directly:</b> Tap <b>'🔒 Join Private Channel Now 🔓'</b> — 100% Free, Ad-Free &amp; Protected!</blockquote>\n"
        "<blockquote>📌 <b>AVAILABLE USER COMMANDS:</b>\n"
        "• /start — Welcome portal &amp; quick actions\n"
        "• /menu — Browse all active private channels\n"
        "• /help — Show this instructions guide\n"
        "──────────────────────────\n"
        f"🏆 Admin - {ADMIN_CONTACT}</blockquote>"
    )

    if admin_status:
        admin_section = (
            "\n<blockquote>👑 <b>ADMIN COMMANDS &amp; BATCH QUEUE:</b>\n"
            "• /add_links — Send a batch of channel links in one shot (saved with numbering #1, #2, #3...)\n"
            "• /queue — View pending/posted numbered links &amp; pause/resume IST Day/Night auto-poster\n"
            "• /postnow [num] — Immediately inspect &amp; post the next queued link (or #num)\n"
            "• /checkexpired — Scan pending queue (auto-delete expired) &amp; posted channels (alert with post details)\n"
            "• /dellink &lt;num&gt; — Remove a queue slot from the pending queue\n"
            "• /setinterval &lt;day&gt; &lt;night&gt; — Set IST Day/Night intervals (default: 60 180 = Day 1h, Night 3h)\n"
            "• /freshstart — Reset channels, queue &amp; post # tags cleanly to #1 (keeps users &amp; settings)\n"
            "• /post — Manually create &amp; publish a channel post\n"
            "• /posts — View recent broadcast posts\n"
            "• /setmainchannel — Set default Main Channel for auto-posts\n"
            "• /addchannel — Add a single channel directly\n"
            "• /editchannel — Edit channel details/link\n"
            "• /delchannel — Deactivate a channel\n"
            "• /channels — List all channels\n"
            "• /checklinks — Validate channel links &amp; detect duplicates\n"
            "• /newlinks — Compare links with active channels &amp; get unadded links\n"
            "• /stats — Full bot &amp; queue statistics dashboard\n"
            "• /users — View recent registered users\n"
            "• /broadcast — Send message to all bot users\n"
            "• /ban / /unban — Manage user blacklist</blockquote>"
        )
        guide += admin_section

    help_kb = InlineKeyboardMarkup([
        [InlineKeyboardButton("🛍️ Browse VIP Channels", callback_data="back_menu")],
    ])
    await reply_or_send_text(update, ctx, guide, reply_markup=help_kb)


async def cb_guide_help(update: Update, ctx: ContextTypes.DEFAULT_TYPE) -> None:
    """Callback handler when user taps Guide & FAQ button."""
    query = update.callback_query
    await query.answer()
    await cmd_help(update, ctx)


# ──────────────────────────────────────────────────────────────────────────────
# ADMIN — BATCH LINK QUEUE (/add_links, /queue, /postnow, /dellink, /setinterval)
# ──────────────────────────────────────────────────────────────────────────────

async def _save_batch_links_and_reply(
    update: Update,
    ctx: ContextTypes.DEFAULT_TYPE,
    raw_text: str,
    entities=None,
) -> int:
    links = extract_telegram_links(raw_text, entities=entities)
    if not links:
        await update.message.reply_text(
            "⚠️ No valid Telegram channel links found.\n\n"
            "Please paste one or more links (e.g. <code>https://t.me/+xxxx</code> or <code>https://t.me/channel</code>), "
            "or type /cancel to abort.",
            parse_mode=ParseMode.HTML,
        )
        return ADD_LINKS_WAIT

    admin_id = update.effective_user.id
    res = await asyncio.to_thread(db.add_links_to_queue, DB_PATH, links, admin_id)
    added = res["added"]
    dups = res["duplicates"]
    counts = await asyncio.to_thread(db.get_queue_counts, DB_PATH)
    day_min = get_auto_post_day_interval_minutes()
    night_min = get_auto_post_night_interval_minutes()

    lines = ["✅ <b>Batch Links Saved to Queue!</b>\n"]
    lines.append(
        f"📥 <b>Newly Added:</b> <b>{len(added)}</b> • "
        f"🔁 <b>Duplicates Skipped:</b> <b>{len(dups)}</b>\n"
        f"📋 <b>Total Pending in Queue:</b> <b>{counts['pending']}</b> "
        f"(Posted: {counts['posted']} | Auto-Post IST: Day <b>{format_short_interval(day_min)}</b> / Night <b>{format_short_interval(night_min)}</b>)\n"
    )

    if added:
        lines.append("<b>Saved Queue Slots (Pending):</b>")
        for qid, lnk in added[:25]:
            lines.append(f"<b>Q#{qid}.</b> <code>{html.escape(lnk)}</code>")
        if len(added) > 25:
            lines.append(f"<i>…and {len(added) - 25} more (Q#{added[25][0]}–Q#{added[-1][0]})</i>")

    if dups:
        lines.append(f"\n🔁 <b>Already in Queue ({len(dups)}):</b>")
        for eid, lnk, st in dups[:10]:
            lines.append(f"• <b>Q#{eid}</b> ({st}): <code>{html.escape(lnk)}</code>")
        if len(dups) > 10:
            lines.append(f"<i>…and {len(dups) - 10} more duplicates</i>")

    next_tag = await asyncio.to_thread(db.preview_next_channel_no, DB_PATH)
    lines.append(f"\n🏷️ <b>Next Published Channel Tag:</b> <b>#{next_tag}</b> (matches Bot &amp; Post 1:1)")

    kb = InlineKeyboardMarkup([
        [
            InlineKeyboardButton("🚀 Post Next Link Now", callback_data="queue_act:post_next"),
            InlineKeyboardButton("📋 View Queue", callback_data="queue_act:refresh"),
        ]
    ])
    full_txt = "\n".join(lines)
    if len(full_txt) > 3950:
        full_txt = full_txt[:3900] + "\n<i>…(use /queue to view full list)</i>"

    await update.message.reply_text(
        full_txt,
        parse_mode=ParseMode.HTML,
        reply_markup=kb,
        disable_web_page_preview=True,
    )
    # Trigger a non-blocking background sweep so any expired link in the newly added batch is deleted immediately
    if added:
        async def _bg_clean_after_add(bot_obj):
            async with _MONITOR_RUN_LOCK:
                await clean_expired_pending_queue_links(bot_obj, notify_admins=True)
        asyncio.create_task(_bg_clean_after_add(ctx.bot))
    return ConversationHandler.END


async def cmd_add_links(update: Update, ctx: ContextTypes.DEFAULT_TYPE) -> int:
    """Admin command /add_links — save a batch of channel links into DB with sequential numbering."""
    if not is_admin(update.effective_user.id):
        return ConversationHandler.END

    msg = update.message
    # Support pasting links right alongside the command: /add_links https://t.me/+a https://t.me/+b
    raw_full = (msg.text or msg.caption or "") if msg else ""
    after_cmd = re.sub(r"^/\w+(?:@\w+)?\s*", "", raw_full, count=1).strip()
    if after_cmd and extract_telegram_links(after_cmd, entities=msg.entities if msg else None):
        return await _save_batch_links_and_reply(update, ctx, after_cmd, entities=msg.entities if msg else None)

    counts = await asyncio.to_thread(db.get_queue_counts, DB_PATH)
    await update.message.reply_text(
        "📥 <b>Add Channel Links to Auto-Post Queue</b>\n\n"
        "Send your <b>batch of Telegram channel links in one shot</b> (one per line or separated by spaces).\n\n"
        "✅ Each link will be saved one by one in the database with sequential numbering (<b>#1, #2, #3…</b>).\n"
        f"⏱️ The bot automatically extracts the <b>Channel Name</b> and auto-posts <b>100% Free</b> private channels "
        f"(Day: every <b>{format_short_interval(get_auto_post_day_interval_minutes())}</b> • "
        f"Night: every <b>{format_short_interval(get_auto_post_night_interval_minutes())}</b> IST) — "
        f"delivered privately inside the bot (not forwardable/copiable)!\n\n"
        f"📊 Currently pending in queue: <b>{counts['pending']}</b>\n"
        "Type /cancel anytime to abort.",
        parse_mode=ParseMode.HTML,
    )
    return ADD_LINKS_WAIT


async def add_links_receive(update: Update, ctx: ContextTypes.DEFAULT_TYPE) -> int:
    """Receive batch links after /add_links and save them numbered in DB."""
    if not is_admin(update.effective_user.id):
        return ConversationHandler.END
    msg = update.message
    raw_text = (msg.text or msg.caption or "") if msg else ""
    entities = (msg.entities or msg.caption_entities) if msg else None
    return await _save_batch_links_and_reply(update, ctx, raw_text, entities=entities)


def _build_queue_dashboard() -> tuple[str, InlineKeyboardMarkup]:
    counts = db.get_queue_counts(DB_PATH)
    pending = db.get_queue_links(DB_PATH, status="pending", limit=25)
    enabled = is_auto_post_enabled()
    now_ts = time.time()
    interval_min, period_lbl, ist_now = get_auto_post_interval_info(now_ts)
    period_icon = "☀️" if period_lbl == "Day" else "🌙"
    last_ts_raw = db.get_setting(DB_PATH, "last_queue_post_ts", "0")
    try:
        last_ts = float(last_ts_raw or 0)
    except ValueError:
        last_ts = 0.0

    if not enabled:
        next_run_str = "⏸️ Paused"
    elif counts["pending"] == 0:
        next_run_str = "Idle (queue empty)"
    elif last_ts <= 0:
        next_run_str = "Due immediately (next 30s tick)"
    else:
        rem = max(0, int((last_ts + interval_min * 60) - now_ts))
        if rem == 0:
            next_run_str = "Due now (within 30s)"
        elif rem >= 3600:
            hrs, rem_s = divmod(rem, 3600)
            mins = rem_s // 60
            next_run_str = f"in {hrs}h {mins}m"
        else:
            mins, secs = divmod(rem, 60)
            next_run_str = f"in {mins}m {secs}s"

    next_tag = db.preview_next_channel_no(DB_PATH)
    inspector_badge = (
        f"⚡ Telethon MTProto ({'Count-Media' if inspector.is_telethon_media_count_enabled() else 'Read-Only • Zero t.me Throttle'})"
        if inspector.is_telethon_configured()
        else "🌐 Web Preview (Set TG_STRING_SESSION for MTProto)"
    )
    lines = [
        "<blockquote><b>📋 Batch Link Queue &amp; Auto-Poster</b></blockquote>",
        "<blockquote>"
        f"⏳ <b>Pending:</b> <b>{counts['pending']}</b> | ✅ <b>Posted:</b> <b>{counts['posted']}</b> | 🏷️ <b>Next Channel Tag:</b> <b>#{next_tag}</b>\n"
        f"⏱️ <b>Auto-Post:</b> {'🟢 ON' if enabled else '⏸️ PAUSED'} • {period_icon} <b>{period_lbl} ({ist_now.strftime('%H:%M IST')})</b>: every <b>{format_interval_label(interval_min)}</b> • Next: <b>{next_run_str}</b>\n"
        f"🗓️ {format_schedule_summary()}\n"
        f"📡 <b>Link Checker:</b> {inspector_badge}\n"
        f"🔒 <b>Delivery:</b> 100% Free • Private Protected (Bot Users Only)</blockquote>",
    ]

    if pending:
        lines.append("<blockquote><b>Upcoming Pending Queue:</b>")
        for r in pending[:20]:
            label = html.escape((row_get(r, "channel_name") or "").strip())
            lnk = html.escape((r["link"] or "").strip())
            existing_ch = db.get_channel_by_link(DB_PATH, r["link"] or "")
            tag_hint = f" [Channel #{get_channel_no(existing_ch)}]" if existing_ch and row_get(existing_ch, "channel_no") else ""
            if label:
                lines.append(f"<b>Q#{r['id']}.</b> {label}{tag_hint} — <code>{lnk}</code>")
            else:
                lines.append(f"<b>Q#{r['id']}.</b>{tag_hint} <code>{lnk}</code>")
        if counts["pending"] > 20:
            lines.append(f"<i>…and {counts['pending'] - 20} more pending links</i>")
        lines[-1] += "</blockquote>"
    else:
        lines.append("<blockquote><i>Queue is empty. Use /add_links to add a batch of channel links!</i></blockquote>")

    toggle_label = "⏸️ Pause Auto-Post" if enabled else "▶️ Resume Auto-Post"
    kb = InlineKeyboardMarkup([
        [
            InlineKeyboardButton("🚀 Post Next Link Now", callback_data="queue_act:post_next"),
            InlineKeyboardButton("🔍 Check Expired Now", callback_data="queue_act:check_expired"),
        ],
        [
            InlineKeyboardButton(toggle_label, callback_data="queue_act:toggle_auto"),
            InlineKeyboardButton("🔄 Refresh", callback_data="queue_act:refresh"),
        ],
    ])
    return "\n".join(lines), kb


async def cmd_queue(update: Update, ctx: ContextTypes.DEFAULT_TYPE) -> None:
    """Admin command /queue — view numbered pending links and auto-poster controls."""
    if not is_admin(update.effective_user.id):
        return
    text, kb = await asyncio.to_thread(_build_queue_dashboard)
    await update.message.reply_text(
        text, parse_mode=ParseMode.HTML, reply_markup=kb, disable_web_page_preview=True
    )


async def cmd_postnow(update: Update, ctx: ContextTypes.DEFAULT_TYPE) -> None:
    """Admin command /postnow [queue_number] — immediately inspect & post the next queued link."""
    if not is_admin(update.effective_user.id):
        return

    target_qid: Optional[int] = None
    if ctx.args:
        raw = ctx.args[0].strip().lstrip("#")
        if raw.isdigit():
            target_qid = int(raw)
        else:
            await update.message.reply_text("Usage: <code>/postnow</code> or <code>/postnow 5</code>", parse_mode=ParseMode.HTML)
            return

    status_msg = await update.message.reply_text(
        "⏳ Extracting <b>Channel Name</b> and publishing to Main Channel (Free Private Bot-Only Delivery)…",
        parse_mode=ParseMode.HTML,
    )
    skipped_expired = 0
    max_tries = 1 if target_qid is not None else 5
    ok, msg_info, info = False, "No pending links in queue.", None
    for _ in range(max_tries):
        ok, msg_info, info = await publish_queued_link(ctx.bot, queue_id=target_qid)
        if ok:
            break
        if target_qid is None and msg_info.startswith("EXPIRED:"):
            skipped_expired += 1
            await asyncio.sleep(1.0)
            continue
        break

    if ok and info:
        ch_no = info.get("channel_no") or info.get("channel_id") or info["queue_id"]
        skip_note = (
            f"\n🗑️ <i>Auto-removed {skipped_expired} expired link(s) before posting.</i>"
            if skipped_expired
            else ""
        )
        await status_msg.edit_text(
            f"🎉 <b>Posted Channel #{ch_no} Successfully!</b> (Queue Q#{info['queue_id']})\n\n"
            f"📛 <b>Channel Name:</b> <b>{html.escape(info['channel_name'])}</b>\n"
            f"🔒 <b>Access:</b> 100% Free • Private Protected Link (Bot Users Only)\n"
            f"📢 <b>Main Channel:</b> <code>{html.escape(info['target'])}</code> (Msg <code>#{info['msg_id']}</code>){skip_note}",
            parse_mode=ParseMode.HTML,
            disable_web_page_preview=True,
        )
    else:
        await status_msg.edit_text(
            f"❌ <b>Could not post queued link:</b>\n<code>{html.escape(msg_info)}</code>",
            parse_mode=ParseMode.HTML,
        )


async def cmd_dellink(update: Update, ctx: ContextTypes.DEFAULT_TYPE) -> None:
    """Admin command /dellink <queue_number> — remove a numbered link from the queue."""
    if not is_admin(update.effective_user.id):
        return
    if not ctx.args:
        await update.message.reply_text("Usage: <code>/dellink &lt;number&gt;</code> (e.g. <code>/dellink 3</code>)", parse_mode=ParseMode.HTML)
        return
    raw = ctx.args[0].strip().lstrip("#")
    if not raw.isdigit():
        await update.message.reply_text("⚠️ Please provide a valid numeric queue ID (e.g. <code>/dellink 3</code>).", parse_mode=ParseMode.HTML)
        return
    qid = int(raw)
    deleted = await asyncio.to_thread(db.delete_queue_link, DB_PATH, qid)
    if deleted:
        await update.message.reply_text(f"🗑️ Removed queued link <b>#{qid}</b>.", parse_mode=ParseMode.HTML)
    else:
        await update.message.reply_text(f"❌ Queued link <b>#{qid}</b> not found.", parse_mode=ParseMode.HTML)


async def cmd_setinterval(update: Update, ctx: ContextTypes.DEFAULT_TYPE) -> None:
    """Admin command /setinterval — configure IST Day/Night auto-poster intervals (default: Day 60m, Night 180m)."""
    if not is_admin(update.effective_user.id):
        return
    if not ctx.args:
        active_min, period_lbl, ist_now = get_auto_post_interval_info()
        period_icon = "☀️" if period_lbl == "Day" else "🌙"
        await update.message.reply_text(
            f"⏱️ <b>Current Auto-Post Schedule (India Time / IST)</b>\n"
            f"{period_icon} Active Now ({ist_now.strftime('%H:%M IST')} — <b>{period_lbl}</b>): "
            f"every <b>{format_interval_label(active_min)}</b>\n"
            f"🗓️ {format_schedule_summary()}\n\n"
            "<b>Usage:</b>\n"
            "• <code>/setinterval &lt;day_min&gt; &lt;night_min&gt;</code> — e.g. <code>/setinterval 60 180</code> (Day 1h, Night 3h)\n"
            "• <code>/setinterval &lt;min&gt;</code> — set a fixed interval for both day &amp; night\n"
            "• <code>/setinterval default</code> — reset to default (Day 1h / Night 3h IST)",
            parse_mode=ParseMode.HTML,
        )
        return

    first = ctx.args[0].strip().lower()
    if first in ("default", "reset"):
        await asyncio.to_thread(db.set_setting, DB_PATH, "auto_post_day_interval_minutes", str(AUTO_POST_DAY_INTERVAL_MINUTES))
        await asyncio.to_thread(db.set_setting, DB_PATH, "auto_post_night_interval_minutes", str(AUTO_POST_NIGHT_INTERVAL_MINUTES))
        await update.message.reply_text(
            f"✅ Auto-post schedule reset to default!\n🗓️ {format_schedule_summary()}",
            parse_mode=ParseMode.HTML,
        )
        return

    if len(ctx.args) >= 2 and ctx.args[0].strip().isdigit() and ctx.args[1].strip().isdigit():
        day_mins = max(1, int(ctx.args[0].strip()))
        night_mins = max(1, int(ctx.args[1].strip()))
        await asyncio.to_thread(db.set_setting, DB_PATH, "auto_post_day_interval_minutes", str(day_mins))
        await asyncio.to_thread(db.set_setting, DB_PATH, "auto_post_night_interval_minutes", str(night_mins))
        await update.message.reply_text(
            f"✅ Auto-post Day/Night IST schedule updated!\n🗓️ {format_schedule_summary()}",
            parse_mode=ParseMode.HTML,
        )
        return

    if len(ctx.args) == 1 and ctx.args[0].strip().isdigit():
        mins = max(1, int(ctx.args[0].strip()))
        await asyncio.to_thread(db.set_setting, DB_PATH, "auto_post_day_interval_minutes", str(mins))
        await asyncio.to_thread(db.set_setting, DB_PATH, "auto_post_night_interval_minutes", str(mins))
        await update.message.reply_text(
            f"✅ Auto-post interval updated to <b>{format_interval_label(mins)}</b> (Day &amp; Night).\n"
            "<i>Use <code>/setinterval 60 180</code> to return to Day 1h / Night 3h IST.</i>",
            parse_mode=ParseMode.HTML,
        )
        return

    await update.message.reply_text(
        "⚠️ Invalid arguments.\n"
        "Use <code>/setinterval 60 180</code> (Day 1h, Night 3h IST), "
        "<code>/setinterval &lt;min&gt;</code>, or <code>/setinterval default</code>.",
        parse_mode=ParseMode.HTML,
    )


async def cmd_checkexpired(update: Update, ctx: ContextTypes.DEFAULT_TYPE) -> None:
    """Admin command /checkexpired — immediately scan pending queue (auto-delete expired) & posted channels (alert with post details)."""
    if not is_admin(update.effective_user.id):
        return
    status_msg = await update.message.reply_text(
        "🔍 <b>Scanning pending queue links &amp; posted channels…</b>\n"
        "• Expired pending queue links will be <b>deleted immediately</b>.\n"
        "• Expired already-posted channels will trigger an <b>alert with full post details</b> so you can delete them.",
        parse_mode=ParseMode.HTML,
    )
    res = await run_periodic_channel_link_check(ctx.bot, force_remind=True)
    header = (
        f"⏳ <b>Scan Paused (Telegram Rate-Limit Cooldown: {res.get('cooldown_remaining', 0)}s remaining)</b>"
        if res.get("throttled")
        else "✅ <b>Expired Link Scan Complete!</b>"
    )
    q_tot = res.get("queue_total", res["queue_checked"])
    p_tot = res.get("posted_total", res["posted_checked"])
    await status_msg.edit_text(
        f"{header}\n\n"
        f"📥 <b>Pending Queue Scanned:</b> <b>{res['queue_checked']}</b>"
        + (f" / {q_tot}" if q_tot else "")
        + f"\n🗑️ <b>Expired Queue Links Auto-Deleted:</b> <b>{res['queue_deleted']}</b>\n"
        f"📢 <b>Posted Channels Scanned:</b> <b>{res['posted_checked']}</b>"
        + (f" / {p_tot}" if p_tot else "")
        + f"\n🚨 <b>Expired Posted Channels Alerted:</b> <b>{res['posted_alerted']}</b>",
        parse_mode=ParseMode.HTML,
    )


async def cb_queue_action(update: Update, ctx: ContextTypes.DEFAULT_TYPE) -> None:
    """Handle inline queue control buttons (Post Next Now, Pause/Resume, Refresh)."""
    query = update.callback_query
    if not is_admin(query.from_user.id):
        await query.answer("⛔ Admin only.", show_alert=True)
        return

    action = query.data.split(":", 1)[1] if ":" in query.data else "refresh"
    if action == "toggle_auto":
        new_val = "0" if is_auto_post_enabled() else "1"
        await asyncio.to_thread(db.set_setting, DB_PATH, "auto_post_enabled", new_val)
        await query.answer("▶️ Auto-posting resumed!" if new_val == "1" else "⏸️ Auto-posting paused!")
        text, kb = await asyncio.to_thread(_build_queue_dashboard)
        try:
            await query.edit_message_text(text, parse_mode=ParseMode.HTML, reply_markup=kb, disable_web_page_preview=True)
        except Exception:
            pass
    elif action == "post_next":
        await query.answer("⏳ Posting next queued link...")
        skipped_expired = 0
        ok, msg_info, info = False, "No pending links in queue.", None
        for _ in range(5):
            ok, msg_info, info = await publish_queued_link(ctx.bot)
            if ok:
                break
            if msg_info.startswith("EXPIRED:"):
                skipped_expired += 1
                await asyncio.sleep(1.0)
                continue
            break

        if ok and info:
            ch_no = info.get("channel_no") or info.get("channel_id") or info["queue_id"]
            skip_note = (
                f"\n🗑️ <i>Auto-removed {skipped_expired} expired link(s) before posting.</i>"
                if skipped_expired
                else ""
            )
            await ctx.bot.send_message(
                chat_id=query.message.chat_id,
                text=(
                    f"🎉 <b>Posted Channel #{ch_no}!</b> (Queue Q#{info['queue_id']})\n"
                    f"📛 <b>Channel Name:</b> <b>{html.escape(info['channel_name'])}</b>\n"
                    f"🔒 <b>Access:</b> 100% Free • Private Protected Link (Bot Users Only){skip_note}"
                ),
                parse_mode=ParseMode.HTML,
                disable_web_page_preview=True,
            )
        else:
            await ctx.bot.send_message(
                chat_id=query.message.chat_id,
                text=f"❌ <b>Could not post next link:</b> <code>{html.escape(msg_info)}</code>",
                parse_mode=ParseMode.HTML,
            )
        text, kb = await asyncio.to_thread(_build_queue_dashboard)
        try:
            await query.edit_message_text(text, parse_mode=ParseMode.HTML, reply_markup=kb, disable_web_page_preview=True)
        except Exception:
            pass
    elif action == "check_expired":
        await query.answer("🔍 Scanning pending queue & posted channels...")
        res = await run_periodic_channel_link_check(ctx.bot, force_remind=True)
        header = (
            f"⏳ <b>Scan Paused (Telegram Rate-Limit Cooldown: {res.get('cooldown_remaining', 0)}s remaining)</b>"
            if res.get("throttled")
            else "✅ <b>Expired Link Scan Complete!</b>"
        )
        q_tot = res.get("queue_total", res["queue_checked"])
        p_tot = res.get("posted_total", res["posted_checked"])
        await ctx.bot.send_message(
            chat_id=query.message.chat_id,
            text=(
                f"{header}\n\n"
                f"📥 <b>Pending Queue Scanned:</b> <b>{res['queue_checked']}</b>"
                + (f" / {q_tot}" if q_tot else "")
                + f"\n🗑️ <b>Expired Queue Links Auto-Deleted:</b> <b>{res['queue_deleted']}</b>\n"
                f"📢 <b>Posted Channels Scanned:</b> <b>{res['posted_checked']}</b>"
                + (f" / {p_tot}" if p_tot else "")
                + f"\n🚨 <b>Expired Posted Channels Alerted:</b> <b>{res['posted_alerted']}</b>"
            ),
            parse_mode=ParseMode.HTML,
        )
        text, kb = await asyncio.to_thread(_build_queue_dashboard)
        try:
            await query.edit_message_text(text, parse_mode=ParseMode.HTML, reply_markup=kb, disable_web_page_preview=True)
        except Exception:
            pass
    else:
        await query.answer("🔄 Refreshed")
        text, kb = await asyncio.to_thread(_build_queue_dashboard)
        try:
            await query.edit_message_text(text, parse_mode=ParseMode.HTML, reply_markup=kb, disable_web_page_preview=True)
        except Exception:
            pass


# ──────────────────────────────────────────────────────────────────────────────
# CHANNEL VIEW / FREE PRIVATE PROTECTED LINK DELIVERY
# ──────────────────────────────────────────────────────────────────────────────

async def cb_view_channel(update: Update, ctx: ContextTypes.DEFAULT_TYPE) -> None:
    query = update.callback_query
    await query.answer()
    user_id = query.from_user.id
    if await is_user_banned(user_id):
        await query.answer("🚫 Access denied. You are restricted from using this bot.", show_alert=True)
        return

    channel_id = int(query.data.split(":")[1])
    channel, unjoined = await asyncio.gather(
        db_get_channel(channel_id),
        get_unjoined_mandatory_channels(ctx.bot, user_id),
    )
    if not channel or not row_get(channel, "is_active", 1):
        try:
            await query.message.delete()
        except Exception:
            pass
        await ctx.bot.send_message(
            chat_id=user_id,
            text="❌ Channel not found or no longer available.",
            protect_content=True,
        )
        return

    if unjoined:
        await send_mandatory_channels_prompt(query, ctx, unjoined, f"c_{channel_id}")
        return

    await _deliver_private_channel_link(
        update,
        ctx,
        channel_name=channel["name"],
        link=channel["link"],
        channel_id=channel_id,
        channel_number=get_channel_no(channel),
        chat_id=row_get(channel, "chat_id"),
        edit_query=query,
    )


async def cb_get_link(update: Update, ctx: ContextTypes.DEFAULT_TYPE) -> None:
    await cb_view_channel(update, ctx)


async def cb_buy_channel(update: Update, ctx: ContextTypes.DEFAULT_TYPE) -> None:
    await cb_view_channel(update, ctx)


async def cb_back_menu(update: Update, ctx: ContextTypes.DEFAULT_TYPE) -> None:
    query = update.callback_query
    await query.answer()
    user_id = query.from_user.id
    if await is_user_banned(user_id):
        await query.answer("🚫 Access denied. You are restricted from using this bot.", show_alert=True)
        return

    unjoined = await get_unjoined_mandatory_channels(ctx.bot, user_id)
    if unjoined:
        return await send_mandatory_channels_prompt(query, ctx, unjoined, "menu")

    channels = get_active_channels_cached()
    sort_by = ctx.user_data.get("menu_sort", "num_asc") if ctx.user_data is not None else "num_asc"
    page = ctx.user_data.get("menu_page", 0) if ctx.user_data is not None else 0
    if channels:
        total_pages = max(1, (len(channels) + MENU_PAGE_SIZE - 1) // MENU_PAGE_SIZE)
        page = max(0, min(int(page), total_pages - 1))
        if ctx.user_data is not None:
            ctx.user_data["menu_page"] = page
        text = build_menu_text(len(channels), page=page)
        markup = channel_list_keyboard(channels, "view", sort_by=sort_by, page=page)
    else:
        text = "😔 No channels available right now."
        markup = None

    if query.message and query.message.text and getattr(query.message, "has_protected_content", False):
        try:
            await query.edit_message_text(text, parse_mode=ParseMode.HTML, reply_markup=markup)
            return
        except Exception:
            pass

    try:
        if query.message:
            await query.message.delete()
    except Exception:
        pass
    await ctx.bot.send_message(
        chat_id=user_id,
        text=text,
        parse_mode=ParseMode.HTML,
        reply_markup=markup,
        protect_content=True,
        disable_web_page_preview=True,
    )


async def cb_menu_sort(update: Update, ctx: ContextTypes.DEFAULT_TYPE) -> None:
    """Handle sorting the /menu channel list (Order #1 -> Latest vs Latest First)."""
    query = update.callback_query
    user_id = query.from_user.id
    if await is_user_banned(user_id):
        await query.answer("🚫 Access denied.", show_alert=True)
        return
    unjoined = await get_unjoined_mandatory_channels(ctx.bot, user_id, bypass_cache=True)
    if unjoined:
        await query.answer("⚠️ Please join all mandatory channels first!", show_alert=True)
        return await send_mandatory_channels_prompt(query, ctx, unjoined, "menu")
    sort_mode = query.data.split(":", 1)[1] if ":" in query.data else "num_asc"
    if ctx.user_data is not None:
        ctx.user_data["menu_sort"] = sort_mode
        ctx.user_data["menu_page"] = 0

    if sort_mode == "newest":
        await query.answer("🆕 Sorted by Latest First")
    else:
        await query.answer("🔢 Sorted #1 → Latest")

    channels = get_active_channels_cached()
    if not channels:
        return

    text = build_menu_text(len(channels), page=0)
    markup = channel_list_keyboard(channels, "view", sort_by=sort_mode, page=0)
    if getattr(query.message, "has_protected_content", False):
        try:
            await query.edit_message_text(text, parse_mode=ParseMode.HTML, reply_markup=markup)
            return
        except Exception:
            pass
    try:
        await query.message.delete()
    except Exception:
        pass
    await ctx.bot.send_message(
        chat_id=query.from_user.id,
        text=text,
        parse_mode=ParseMode.HTML,
        reply_markup=markup,
        protect_content=True,
        disable_web_page_preview=True,
    )


async def cb_menu_page(update: Update, ctx: ContextTypes.DEFAULT_TYPE) -> None:
    """Handle Prev/Next pagination on the /menu channel directory."""
    query = update.callback_query
    user_id = query.from_user.id
    if await is_user_banned(user_id):
        await query.answer("🚫 Access denied.", show_alert=True)
        return
    unjoined = await get_unjoined_mandatory_channels(ctx.bot, user_id, bypass_cache=True)
    if unjoined:
        await query.answer("⚠️ Please join all mandatory channels first!", show_alert=True)
        return await send_mandatory_channels_prompt(query, ctx, unjoined, "menu")
    try:
        page = max(0, int(query.data.split(":", 1)[1]))
    except (IndexError, ValueError):
        page = 0

    channels = get_active_channels_cached()
    if not channels:
        await query.answer("No channels available.")
        return

    total_pages = max(1, (len(channels) + MENU_PAGE_SIZE - 1) // MENU_PAGE_SIZE)
    page = max(0, min(page, total_pages - 1))
    sort_by = ctx.user_data.get("menu_sort", "num_asc") if ctx.user_data is not None else "num_asc"
    if ctx.user_data is not None:
        ctx.user_data["menu_page"] = page

    await query.answer(f"📄 Page {page + 1}/{total_pages}")
    text = build_menu_text(len(channels), page=page)
    markup = channel_list_keyboard(channels, "view", sort_by=sort_by, page=page)
    if getattr(query.message, "has_protected_content", False):
        try:
            await query.edit_message_text(text, parse_mode=ParseMode.HTML, reply_markup=markup)
            return
        except Exception:
            pass
    try:
        await query.message.delete()
    except Exception:
        pass
    await ctx.bot.send_message(
        chat_id=query.from_user.id,
        text=text,
        parse_mode=ParseMode.HTML,
        reply_markup=markup,
        protect_content=True,
        disable_web_page_preview=True,
    )


async def cb_menu_noop(update: Update, ctx: ContextTypes.DEFAULT_TYPE) -> None:
    """Acknowledge non-interactive page indicator button presses."""
    query = update.callback_query
    if query:
        await query.answer()


async def cmd_cancel(update: Update, ctx: ContextTypes.DEFAULT_TYPE) -> int:
    ctx.user_data.clear()
    await update.message.reply_text("❌ Operation cancelled.")
    return ConversationHandler.END


# ──────────────────────────────────────────────────────────────────────────────
# ADMIN — ADD CHANNEL (conversation)
# ──────────────────────────────────────────────────────────────────────────────

async def cmd_addchannel(update: Update, ctx: ContextTypes.DEFAULT_TYPE) -> int:
    if not is_admin(update.effective_user.id):
        return ConversationHandler.END
    await update.message.reply_text(
        "➕ <b>Add New Channel</b>\n\n"
        "Step 1/3 — Enter the channel <b>name</b>:\n\n"
        "✨ <i>Description and emojis will be generated automatically!</i>",
        parse_mode=ParseMode.HTML,
    )
    return AC_NAME


async def ac_get_name(update: Update, ctx: ContextTypes.DEFAULT_TYPE) -> int:
    ctx.user_data["ac_name"] = update.message.text.strip()
    await update.message.reply_text("Step 2/3 — Enter the channel <b>invite link</b>:", parse_mode=ParseMode.HTML)
    return AC_LINK


async def ac_get_link(update: Update, ctx: ContextTypes.DEFAULT_TYPE) -> int:
    link = update.message.text.strip()
    link_low = link.lower()
    if not (
        link_low.startswith(("http://", "https://", "t.me/", "www.t.me/", "telegram.me/"))
        or (link.startswith("@") and len(link) >= 5)
    ):
        await update.message.reply_text("⚠️ Please enter a valid URL starting with http/https, t.me/, or @username.")
        return AC_LINK
    if link.startswith("@"):
        link = f"https://t.me/{link.lstrip('@')}"
    elif not link_low.startswith(("http://", "https://")):
        link = f"https://{link}"

    is_alive, reason = await check_channel_link_alive(link, bot=ctx.bot)
    if not is_alive:
        await update.message.reply_text(
            f"❌ <b>This channel link appears to be expired or the channel is banned!</b>\n\n"
            f"⚠️ Reason: {reason}\n\n"
            f"Please enter a valid, active channel invite link:",
            parse_mode=ParseMode.HTML,
        )
        return AC_LINK

    ctx.user_data["ac_link"] = link
    ctx.user_data["ac_price"] = 0.0
    name = ctx.user_data.get("ac_name", "this channel")
    ctx.user_data["ac_desc"] = (
        f"🌟 Exclusive VIP Access to <b>{name}</b>!\n"
        f"🔒 100% Free • Private Protected Link (Bot Users Only)"
    )
    await update.message.reply_text(
        "🛡️ <b>Optional: Channel Chat ID</b> (or type <code>skip</code> to finish right now):",
        parse_mode=ParseMode.HTML,
    )
    return AC_CHAT_ID


async def ac_get_price(update: Update, ctx: ContextTypes.DEFAULT_TYPE) -> int:
    ctx.user_data["ac_price"] = 0.0
    return AC_CHAT_ID


async def ac_get_desc(update: Update, ctx: ContextTypes.DEFAULT_TYPE) -> int:
    # This step is now skipped — kept for backwards compatibility with ConversationHandler
    text = update.message.text.strip()
    ctx.user_data["ac_desc"] = "" if text.lower() == "skip" else text
    await update.message.reply_text(
        "Step 5/5 — Enter the <b>Channel Chat ID</b> (e.g. <code>-1001234567890</code>) for Anti-Leak Protection:\n\n"
        "🛡️ <i>Type <code>skip</code> if you want to use the standard invite link directly.</i>",
        parse_mode=ParseMode.HTML,
    )
    return AC_CHAT_ID


async def ac_get_chat_id(update: Update, ctx: ContextTypes.DEFAULT_TYPE) -> int:
    text = update.message.text.strip()
    chat_id = None if text.lower() in ("skip", "none", "no") else text
    admin_id = update.effective_user.id

    channel_id = db.add_channel(
        DB_PATH,
        ctx.user_data["ac_name"],
        ctx.user_data["ac_link"],
        ctx.user_data["ac_price"],
        ctx.user_data["ac_desc"],
        admin_id,
        chat_id=chat_id,
    )
    ch_no = db.ensure_channel_number(DB_PATH, channel_id)
    invalidate_channel_cache()
    ctx.user_data.clear()

    protection_status = "<b>Enabled ✅ (Join-Request Firewall Active)</b>" if chat_id else "<i>Disabled (Standard link)</i>"
    await update.message.reply_text(
        f"✅ <b>Channel added!</b> (Tag: <code>#{ch_no}</code>)\n\n"
        f"🛡️ Anti-Leak Protection: {protection_status}\n\n"
        "📢 Ready to broadcast? Use /post to publish an announcement to your Main Channel!",
        parse_mode=ParseMode.HTML,
    )
    return ConversationHandler.END


# ──────────────────────────────────────────────────────────────────────────────
# ADMIN — EDIT CHANNEL (conversation)
# ──────────────────────────────────────────────────────────────────────────────

def _build_edit_channel_card(channel) -> tuple[str, InlineKeyboardMarkup]:
    """Build the channel edit card text (with Name + canonical #tag) and action keyboard."""
    channel_id = channel["id"]
    ch_no = get_channel_no(channel)
    safe_name = html.escape((channel["name"] or f"Channel #{ch_no}").strip())
    safe_link = html.escape((channel["link"] or "").strip())
    buttons = [
        [InlineKeyboardButton("📛 Name",             callback_data="edit_field:name")],
        [InlineKeyboardButton("🔗 Link",             callback_data="edit_field:link")],
        [InlineKeyboardButton("📝 Description",      callback_data="edit_field:description")],
        [InlineKeyboardButton("🛡️ Chat ID",          callback_data="edit_field:chat_id")],
    ]
    if not channel["is_active"]:
        buttons.append([
            InlineKeyboardButton("🟢 Activate & Repost to Main Channel", callback_data="edit_field:toggle_active")
        ])
    else:
        buttons.append([
            InlineKeyboardButton("📢 Repost to Main Channel", callback_data="edit_field:repost_main")
        ])
        buttons.append([
            InlineKeyboardButton("🔴 Deactivate", callback_data="edit_field:toggle_active")
        ])

    status_str = "✅ Active" if channel["is_active"] else "❌ Inactive"
    text = (
        f"✏️ <b>Editing Channel:</b> <b>{safe_name}</b> (<code>#{ch_no}</code>)\n"
        f"• <b>Channel Tag:</b> <code>#{ch_no}</code> • {status_str}\n"
        f"• <b>Link:</b> <code>{safe_link}</code>\n\n"
        f"What do you want to change?"
    )
    return text, InlineKeyboardMarkup(buttons)


async def cmd_editchannel(update: Update, ctx: ContextTypes.DEFAULT_TYPE) -> int:
    if not is_admin(update.effective_user.id):
        return ConversationHandler.END

    # Support direct jump: /editchannel 5 or /editchannel #5 (resolves canonical channel_no first)
    if ctx.args:
        raw_id = ctx.args[0].strip().lstrip("#")
        if raw_id.isdigit():
            lookup_num = int(raw_id)
            channel = db.get_channel_by_number(DB_PATH, lookup_num) or db.get_channel(DB_PATH, lookup_num)
            if not channel:
                await update.message.reply_text(
                    f"❌ Channel <code>#{lookup_num}</code> not found.",
                    parse_mode=ParseMode.HTML,
                )
                return ConversationHandler.END
            ctx.user_data["edit_channel_id"] = int(channel["id"])
            text, keyboard = _build_edit_channel_card(channel)
            await update.message.reply_text(
                text, parse_mode=ParseMode.HTML, reply_markup=keyboard, disable_web_page_preview=True
            )
            return EC_FIELD

    channels = db.get_active_channels(DB_PATH)
    if not channels:
        await update.message.reply_text("No active channels to edit.")
        return ConversationHandler.END
    await update.message.reply_text(
        f"✏️ <b>Edit Channel</b> ({len(channels)} active)\n\n"
        f"Select an active channel below (or send <code>/editchannel #num</code> to jump directly):",
        parse_mode=ParseMode.HTML,
        reply_markup=admin_channel_keyboard(channels, "edit_select", page=0),
    )
    return EC_FIELD


async def cb_edit_select(update: Update, ctx: ContextTypes.DEFAULT_TYPE) -> int:
    query = update.callback_query
    await query.answer()
    channel_id = int(query.data.split(":")[1])
    ctx.user_data["edit_channel_id"] = channel_id
    channel = db.get_channel(DB_PATH, channel_id)
    if not channel:
        await query.edit_message_text("❌ Channel not found.")
        return ConversationHandler.END

    text, keyboard = _build_edit_channel_card(channel)
    await query.edit_message_text(
        text,
        parse_mode=ParseMode.HTML,
        reply_markup=keyboard,
        disable_web_page_preview=True,
    )
    return EC_FIELD


async def cb_edit_field(update: Update, ctx: ContextTypes.DEFAULT_TYPE) -> int:
    query = update.callback_query
    await query.answer()
    field = query.data.split(":")[1]
    ctx.user_data["edit_field"] = field
    channel_id = ctx.user_data["edit_channel_id"]
    channel = db.get_channel(DB_PATH, channel_id)
    ch_no = get_channel_no(channel) if channel else channel_id
    safe_ch_name = html.escape((channel["name"] if channel else f"Channel #{ch_no}") or f"Channel #{ch_no}")

    if field in ("toggle_active", "repost_main"):
        if not channel:
            await query.edit_message_text("❌ Channel not found.")
            return ConversationHandler.END

        if field == "toggle_active" and channel["is_active"]:
            db.update_channel(DB_PATH, channel_id, is_active=0)
            invalidate_channel_cache()
            await query.edit_message_text(
                f"🔴 Channel <b>{safe_ch_name}</b> (<code>#{ch_no}</code>) deactivated ❌",
                parse_mode=ParseMode.HTML,
            )
            return ConversationHandler.END

        # Reactivating (or reposting to Main Channel): activate & republish post with canonical #ch_no!
        await query.edit_message_text(
            f"⏳ Reactivating <b>{safe_ch_name}</b> (<code>#{ch_no}</code>) and sending post to Main Channel...",
            parse_mode=ParseMode.HTML,
        )
        ok, info, msg_id = await republish_channel_post(ctx.bot, channel_id)
        if ok:
            ch_after_pub = db.get_channel(DB_PATH, channel_id) or channel
            ch_no = get_channel_no(ch_after_pub)
            await query.edit_message_text(
                f"✅ <b>{safe_ch_name}</b> (<code>#{ch_no}</code>) Activated &amp; Posted to Main Channel!\n\n"
                f"• <b>Channel:</b> <b>{safe_ch_name}</b> (<code>#{ch_no}</code>)\n"
                f"• <b>Main Channel:</b> <code>{html.escape(str(info))}</code> (Message ID: <code>{msg_id}</code>)\n"
                f"• <b>Link Delivery:</b> 100% Free • Private Protected (Bot Users Only)",
                parse_mode=ParseMode.HTML,
            )
            ctx.user_data.clear()
            return ConversationHandler.END

        if info == "NEED_MEDIA":
            ch_no = db.ensure_channel_number(DB_PATH, channel_id)
            ctx.user_data["edit_field"] = "repost_media"
            await query.edit_message_text(
                f"🟢 <b>{safe_ch_name}</b> (<code>#{ch_no}</code>) is now Active!\n\n"
                f"📸🎬 <b>Send the Photo or Video</b> to publish this channel's post to the Main Channel "
                f"(or type <code>skip</code> for a text-only post):",
                parse_mode=ParseMode.HTML,
            )
            return EC_VALUE

        await query.edit_message_text(
            f"🟢 <b>{safe_ch_name}</b> (<code>#{ch_no}</code>) is now Active ✅, but could not auto-post to Main Channel:\n"
            f"<code>{html.escape(str(info))}</code>",
            parse_mode=ParseMode.HTML,
        )
        ctx.user_data.clear()
        return ConversationHandler.END

    labels = {
        "name": "new name",
        "link": "new invite link",
        "description": "new description",
        "chat_id": "Channel Chat ID (e.g. -1001234567890 or type 'none' to remove)",
    }
    await query.message.reply_text(
        f"✏️ Editing <b>{safe_ch_name}</b> (<code>#{ch_no}</code>)\n"
        f"Enter the {labels.get(field, field)}:",
        parse_mode=ParseMode.HTML,
    )
    return EC_VALUE


async def ec_get_value(update: Update, ctx: ContextTypes.DEFAULT_TYPE) -> int:
    field = ctx.user_data.get("edit_field")
    channel_id = ctx.user_data.get("edit_channel_id")
    msg = update.message

    if field == "repost_media":
        photo_file_id = None
        media_type = None
        if msg.photo:
            photo_file_id = msg.photo[-1].file_id
            media_type = "photo"
        elif msg.video:
            photo_file_id = msg.video.file_id
            media_type = "video"
        elif msg.animation:
            photo_file_id = msg.animation.file_id
            media_type = "animation"
        elif msg.document and msg.document.mime_type and msg.document.mime_type.startswith("video/"):
            photo_file_id = msg.document.file_id
            media_type = "video"
        elif msg.text and msg.text.strip().lower() in ("skip", "/skip"):
            photo_file_id = None
        else:
            await msg.reply_text("⚠️ Please send a Photo, Video, or type <code>skip</code>.", parse_mode=ParseMode.HTML)
            return EC_VALUE

        ok, info, msg_id = await republish_channel_post(
            ctx.bot,
            channel_id,
            custom_photo_file_id=photo_file_id,
            custom_media_type=media_type,
            allow_text_only=True,
        )
        ch_after = db.get_channel(DB_PATH, channel_id)
        ch_no = get_channel_no(ch_after) if ch_after else channel_id
        safe_ch_name = html.escape((ch_after["name"] if ch_after else f"Channel #{ch_no}") or f"Channel #{ch_no}")
        ctx.user_data.clear()
        if ok:
            await msg.reply_text(
                f"🎉 <b>Post Published to Main Channel!</b>\n\n"
                f"• <b>Channel:</b> <b>{safe_ch_name}</b> (<code>#{ch_no}</code>)\n"
                f"• <b>Target Channel:</b> <code>{html.escape(str(info))}</code> (Message ID: <code>{msg_id}</code>)\n"
                f"• <b>Link Delivery:</b> 100% Free • Private Protected (Bot Users Only)",
                parse_mode=ParseMode.HTML,
            )
        else:
            await msg.reply_text(f"❌ Could not publish post: <code>{html.escape(str(info))}</code>", parse_mode=ParseMode.HTML)
        return ConversationHandler.END

    if not msg.text:
        await msg.reply_text("⚠️ Please enter text.")
        return EC_VALUE

    value = msg.text.strip()

    if field == "chat_id":
        if value.lower() in ("none", "clear", "skip"):
            value = None

    was_channel = db.get_channel(DB_PATH, channel_id)
    was_inactive = was_channel and not was_channel["is_active"]

    if field == "link":
        db.update_channel(DB_PATH, channel_id, link=value, is_active=1)
        ch_no = db.ensure_channel_number(DB_PATH, channel_id)
        invalidate_channel_cache()
        updated_ch = db.get_channel(DB_PATH, channel_id) or was_channel
        safe_ch_name = html.escape((updated_ch["name"] if updated_ch else f"Channel #{ch_no}") or f"Channel #{ch_no}")
        if was_inactive:
            ok, info, msg_id = await republish_channel_post(ctx.bot, channel_id)
            if ok:
                ctx.user_data.clear()
                await update.message.reply_text(
                    f"✅ <b>Link updated, channel reactivated, and post re-published to Main Channel!</b>\n\n"
                    f"• <b>Channel:</b> <b>{safe_ch_name}</b> (<code>#{ch_no}</code>)\n"
                    f"• <b>Target Channel:</b> <code>{html.escape(str(info))}</code> (Message ID: <code>{msg_id}</code>)\n"
                    f"• <b>Delivery:</b> 100% Free • Private Protected (Bot Users Only)",
                    parse_mode=ParseMode.HTML,
                )
                return ConversationHandler.END
    else:
        db.update_channel(DB_PATH, channel_id, **{field: value})
        invalidate_channel_cache()

    updated_ch = db.get_channel(DB_PATH, channel_id) or was_channel
    ch_no = get_channel_no(updated_ch) if updated_ch else channel_id
    safe_ch_name = html.escape((updated_ch["name"] if updated_ch else f"Channel #{ch_no}") or f"Channel #{ch_no}")
    ctx.user_data.clear()
    await update.message.reply_text(
        f"✅ <b>Channel updated successfully!</b>\n\n"
        f"🏷️ <b>Channel:</b> <b>{safe_ch_name}</b> (<code>#{ch_no}</code>)",
        parse_mode=ParseMode.HTML,
        reply_markup=InlineKeyboardMarkup([
            [InlineKeyboardButton(f"📢 Repost #{ch_no} to Main Channel Now", callback_data=f"reactivate_ch:{channel_id}")]
        ]),
    )
    return ConversationHandler.END


async def cmd_reactivate(update: Update, ctx: ContextTypes.DEFAULT_TYPE) -> None:
    """Admin command /reactivate to one-click reactivate & repost deleted channels to Main Channel."""
    if not is_admin(update.effective_user.id):
        return

    await asyncio.to_thread(db.recover_deleted_posts_from_sqlite_bytes, DB_PATH)
    channels = await asyncio.to_thread(db.get_all_channels, DB_PATH)
    if not channels:
        await update.message.reply_text("ℹ️ No channels found in database.")
        return

    conn = db.get_connection(DB_PATH)
    post_rows = conn.execute(
        "SELECT channel_id, MAX(id) as pid, MAX(channel_msg_id) as msg_id, MAX(photo_file_id) as fid FROM posts GROUP BY channel_id"
    ).fetchall()
    post_map = {r["channel_id"]: r for r in post_rows}

    needs_repost = []
    other_channels = []
    for c in channels:
        cid = c["id"]
        pr = post_map.get(cid)
        is_act = bool(c["is_active"])
        has_live_msg = bool(pr and pr["msg_id"])
        has_img = bool(pr and pr["fid"])
        if not is_act or not has_live_msg:
            needs_repost.append((c, is_act, has_img))
        else:
            other_channels.append((c, is_act, has_img))

    buttons = []
    if needs_repost:
        buttons.append([
            InlineKeyboardButton(
                f"🚀 Restore & Repost All ({len(needs_repost)}) Missing Posts Now",
                callback_data="reactivate_ch:all",
            )
        ])
        for c, is_act, has_img in needs_repost[:25]:
            img_tag = "🖼️" if has_img else "📝"
            st_tag = "🔴" if not is_act else "⚠️"
            buttons.append([
                InlineKeyboardButton(
                    f"{st_tag} {img_tag} Reactivate & Repost: {c['name']}",
                    callback_data=f"reactivate_ch:{c['id']}",
                )
            ])

    for c, is_act, has_img in other_channels[-10:]:
        img_tag = "🖼️" if has_img else "📝"
        buttons.append([
            InlineKeyboardButton(
                f"✅ {img_tag} Repost Again: {c['name']}",
                callback_data=f"reactivate_ch:{c['id']}",
            )
        ])

    await update.message.reply_text(
        "🔄 <b>Reactivate &amp; Repost Channels to Main Channel</b>\n\n"
        "• Tap any channel below to <b>reactivate it and re-send its post</b> to the Main Channel.\n"
        "• Users tap <b>Get Channel Link</b> to receive the private protected link inside the bot (100% Free, Bot Users Only).\n\n"
        f"📊 <b>Channels missing a Main Channel post:</b> <code>{len(needs_repost)}</code>",
        parse_mode=ParseMode.HTML,
        reply_markup=InlineKeyboardMarkup(buttons) if buttons else None,
    )


async def cb_reactivate_channel(update: Update, ctx: ContextTypes.DEFAULT_TYPE) -> None:
    """Handle one-click Reactivate & Repost button from /reactivate, /editchannel, or admin alerts."""
    query = update.callback_query
    await query.answer()
    if not is_admin(update.effective_user.id):
        return

    action_prefix, arg = query.data.split(":", 1)
    allow_text_only = (action_prefix == "reactivate_text")
    if arg == "all":
        await asyncio.to_thread(db.recover_deleted_posts_from_sqlite_bytes, DB_PATH)
        channels = await asyncio.to_thread(db.get_all_channels, DB_PATH)
        conn = db.get_connection(DB_PATH)
        post_rows = conn.execute(
            "SELECT channel_id, MAX(channel_msg_id) as msg_id, MAX(photo_file_id) as fid FROM posts GROUP BY channel_id"
        ).fetchall()
        post_map = {r["channel_id"]: r for r in post_rows}

        targets = [
            c for c in channels
            if (not c["is_active"]) or (c["id"] in post_map and not post_map[c["id"]]["msg_id"])
        ]
        if not targets:
            await query.edit_message_text("✅ All channels with saved posts are already active and posted!")
            return

        await query.edit_message_text(
            f"⏳ <b>Restoring & re-publishing {len(targets)} channel(s) to Main Channel...</b>",
            parse_mode=ParseMode.HTML,
        )
        restored = []
        need_media = []
        for c in targets:
            ok, info, msg_id = await republish_channel_post(ctx.bot, c["id"])
            if ok:
                restored.append(f"✅ <b>{html.escape(c['name'] or '')}</b> (Msg #{msg_id})")
                await asyncio.sleep(1.0)
            elif info == "NEED_MEDIA":
                need_media.append(f"📸 <b>{html.escape(c['name'] or '')}</b> (use /editchannel → select {html.escape(c['name'] or '')} → Repost to attach image)")
            else:
                need_media.append(f"⚠️ <b>{html.escape(c['name'] or '')}</b>: {html.escape(str(info))}")

        summary = [f"🎉 <b>Repost Complete! ({len(restored)}/{len(targets)} published)</b>\n"]
        if restored:
            summary.append("\n".join(restored))
        if need_media:
            summary.append("\n<b>Needs Image / Attention:</b>\n" + "\n".join(need_media))
        summary.append(
            "\n\n✅ <i>Verified bot users retain instant free private access!</i>"
        )
        await query.edit_message_text("\n".join(summary), parse_mode=ParseMode.HTML)
        return

    channel_id = int(arg)
    channel = await db_get_channel(channel_id)
    if not channel:
        await query.answer("❌ Channel not found.", show_alert=True)
        return

    # Check if this button came from a multi-channel alert so we don't wipe buttons for other channels
    existing_rows = (
        query.message.reply_markup.inline_keyboard
        if (query.message and query.message.reply_markup)
        else []
    )
    reactivate_targets = {
        btn.callback_data
        for row in existing_rows
        for btn in row
        if btn.callback_data and btn.callback_data.startswith("reactivate_ch:") and btn.callback_data != "reactivate_ch:all"
    }
    is_multi_alert = len(reactivate_targets) > 1

    ch_no = get_channel_no(channel)
    ch_safe_name = html.escape(channel["name"] or f"Channel #{ch_no}")
    if not is_multi_alert:
        await query.edit_message_text(
            f"⏳ Reactivating <b>{ch_safe_name}</b> (<code>#{ch_no}</code>) and sending post to Main Channel...",
            parse_mode=ParseMode.HTML,
        )

    ok, info, msg_id = await republish_channel_post(
        ctx.bot, channel_id, allow_text_only=allow_text_only
    )
    ch_refreshed = await db_get_channel(channel_id) or channel
    ch_no = get_channel_no(ch_refreshed)
    if ok:
        result_text = (
            f"✅ <b>{ch_safe_name} Activated &amp; Re-Posted to Main Channel!</b>\n\n"
            f"• <b>Channel Tag:</b> <code>#{ch_no}</code>\n"
            f"• <b>Main Channel:</b> <code>{html.escape(str(info))}</code> (Message ID: <code>{msg_id}</code>)\n"
            f"• <b>/menu Status:</b> 🟢 Active\n"
            f"• <b>Delivery:</b> 100% Free • Private Protected (Bot Users Only)"
        )
        result_markup = None
    elif info == "NEED_MEDIA":
        result_text = (
            f"🟢 <b>{ch_safe_name} (Tag #{ch_no}) is now Active in /menu!</b>\n\n"
            f"ℹ️ No saved image/video was found for its old post. You can either:\n"
            f"• Tap <b>📝 Repost Text-Only Post Now</b> below to resend immediately without an image, OR\n"
            f"• Run <code>/editchannel #{ch_no}</code> → tap <b>📢 Repost to Main Channel</b>."
        )
        result_markup = InlineKeyboardMarkup([
            [InlineKeyboardButton(
                f"📝 Repost Text-Only Post Now (#{ch_no})",
                callback_data=f"reactivate_text:{channel_id}",
            )]
        ])
    else:
        result_text = (
            f"⚠️ Channel <b>{ch_safe_name}</b> (<code>#{ch_no}</code>) activated, "
            f"but could not post to Main Channel: <code>{html.escape(str(info))}</code>"
        )
        result_markup = None

    if is_multi_alert and query.message:
        # Update only this channel's button in the multi-channel alert & reply with full confirmation
        if ok:
            new_rows = []
            for row in existing_rows:
                new_row = []
                for btn in row:
                    if btn.callback_data == f"reactivate_ch:{channel_id}":
                        new_row.append(InlineKeyboardButton(
                            f"✅ Reactivated & Reposted #{ch_no} (Msg #{msg_id})",
                            callback_data="menu_noop",
                        ))
                    else:
                        new_row.append(btn)
                new_rows.append(new_row)
            try:
                await query.edit_message_reply_markup(reply_markup=InlineKeyboardMarkup(new_rows))
            except Exception:
                pass
        await ctx.bot.send_message(
            chat_id=query.message.chat_id,
            reply_to_message_id=query.message.message_id,
            text=result_text,
            parse_mode=ParseMode.HTML,
            reply_markup=result_markup,
        )
    else:
        await query.edit_message_text(
            result_text,
            parse_mode=ParseMode.HTML,
            reply_markup=result_markup,
        )


# ──────────────────────────────────────────────────────────────────────────────
# ADMIN — DELETE CHANNEL
# ──────────────────────────────────────────────────────────────────────────────

async def cmd_delchannel(update: Update, ctx: ContextTypes.DEFAULT_TYPE) -> None:
    if not is_admin(update.effective_user.id):
        return
    channels = db.get_all_channels(DB_PATH)
    if not channels:
        await update.message.reply_text("No channels found.")
        return
    await update.message.reply_text(
        f"🗑️ Select a channel to deactivate ({len(channels)} total):",
        reply_markup=admin_channel_keyboard(channels, "del_channel", page=0),
    )


async def cb_admin_channel_page(update: Update, ctx: ContextTypes.DEFAULT_TYPE):
    """Paginate /editchannel and /delchannel inline channel pickers safely."""
    query = update.callback_query
    if not is_admin(query.from_user.id):
        await query.answer("⛔ Admin only.", show_alert=True)
        return None
    parts = query.data.split(":")
    prefix = parts[1] if len(parts) > 1 else "del_channel"
    try:
        page = max(0, int(parts[2])) if len(parts) > 2 else 0
    except ValueError:
        page = 0

    channels = (
        db.get_active_channels(DB_PATH)
        if prefix == "edit_select"
        else db.get_all_channels(DB_PATH)
    )
    if not channels:
        await query.answer("No channels found.")
        return EC_FIELD if prefix == "edit_select" else None

    total_pages = max(1, (len(channels) + ADMIN_PAGE_SIZE - 1) // ADMIN_PAGE_SIZE)
    page = max(0, min(page, total_pages - 1))
    await query.answer(f"📄 Page {page + 1}/{total_pages}")
    try:
        await query.edit_message_reply_markup(
            reply_markup=admin_channel_keyboard(channels, prefix, page=page)
        )
    except Exception:
        pass
    return EC_FIELD if prefix == "edit_select" else None


async def cb_del_channel(update: Update, ctx: ContextTypes.DEFAULT_TYPE) -> None:
    query = update.callback_query
    if not is_admin(query.from_user.id):
        await query.answer("⛔ Admin only.", show_alert=True)
        return
    await query.answer()
    channel_id = int(query.data.split(":")[1])
    ch = db.get_channel(DB_PATH, channel_id)
    ch_tag = get_channel_admin_tag(ch) if ch else f"#{channel_id}"
    db.delete_channel(DB_PATH, channel_id)
    invalidate_channel_cache()
    _MONITOR_NOTIFIED_DEAD.pop(channel_id, None)
    await query.edit_message_text(f"✅ Channel {ch_tag} deactivated (removed from /menu; no posts deleted).")


# ──────────────────────────────────────────────────────────────────────────────
# ADMIN — CHANNELS LIST
# ──────────────────────────────────────────────────────────────────────────────

async def cmd_channels(update: Update, ctx: ContextTypes.DEFAULT_TYPE) -> None:
    if not is_admin(update.effective_user.id):
        return
    channels = db.get_all_channels(DB_PATH)
    if not channels:
        await update.message.reply_text("No channels in database.")
        return

    ordered = sorted(
        channels,
        key=lambda c: (
            0 if row_get(c, "is_active", 1) else 1,
            0 if row_get(c, "channel_no") is not None else 1,
            get_channel_no(c),
            int(c["id"]),
        ),
    )

    chunks: list[str] = []
    current = f"📋 <b>All Channels ({len(ordered)} total)</b>\n"
    for c in ordered:
        status = "✅ Active" if c["is_active"] else "❌ Inactive"
        tag = get_channel_admin_tag(c)
        entry = (
            f"\n<b>[{tag}] {html.escape(c['name'] or '')}</b> — {status}\n"
            f"   📅 {c['created_at'][:10]} | 🔗 {html.escape(c['link'] or '')}\n"
        )
        if len(current) + len(entry) > 3800:
            chunks.append(current)
            current = entry.lstrip("\n")
        else:
            current += entry
    if current:
        chunks.append(current)

    for chunk in chunks:
        await update.message.reply_text(
            chunk, parse_mode=ParseMode.HTML,
            disable_web_page_preview=True,
        )


# ──────────────────────────────────────────────────────────────────────────────
# ADMIN — GRANT FREE ACCESS
# ──────────────────────────────────────────────────────────────────────────────

async def cmd_grantaccess(update: Update, ctx: ContextTypes.DEFAULT_TYPE) -> None:
    if not is_admin(update.effective_user.id):
        return
    args = ctx.args  # /grantaccess <user_id> <channel_id>
    if len(args) < 2:
        await update.message.reply_text(
            "Usage: /grantaccess <user_id> <channel_id>\n"
            "Use /channels to get channel IDs."
        )
        return
    try:
        user_id = int(args[0])
        channel_id = int(args[1])
    except ValueError:
        await update.message.reply_text("❌ Invalid user_id or channel_id.")
        return

    db.grant_free_access(DB_PATH, user_id, channel_id)
    channel = db.get_channel(DB_PATH, channel_id)
    await update.message.reply_text(
        f"✅ Granted free access to user <code>{user_id}</code> "
        f"for <b>{channel['name'] if channel else channel_id}</b>.",
        parse_mode=ParseMode.HTML,
    )


# ──────────────────────────────────────────────────────────────────────────────
# ADMIN — BROADCAST (conversation)
# ──────────────────────────────────────────────────────────────────────────────

async def cmd_broadcast(update: Update, ctx: ContextTypes.DEFAULT_TYPE) -> int:
    if not is_admin(update.effective_user.id):
        return ConversationHandler.END
    user_count = db.get_user_count(DB_PATH)
    await update.message.reply_text(
        f"📢 <b>Broadcast Message</b>\n\n"
        f"Will be sent to <b>{user_count}</b> users.\n\n"
        "Type your message (supports HTML formatting).\n"
        "Type /cancel to abort.",
        parse_mode=ParseMode.HTML,
    )
    return BC_MSG


async def bc_send(update: Update, ctx: ContextTypes.DEFAULT_TYPE) -> int:
    msg_text = update.message.text_html or update.message.text
    admin_id = update.effective_user.id
    user_ids = db.get_all_users(DB_PATH)

    await update.message.reply_text(
        f"⏳ Broadcasting to {len(user_ids)} users…\n"
        "This may take a while. You'll get a report when done."
    )

    sent, failed = await broadcast_message(
        update.get_bot(),
        user_ids,
        msg_text,
        delay=BROADCAST_DELAY,
    )
    db.log_broadcast(DB_PATH, admin_id, None, msg_text, sent, failed)

    await update.message.reply_text(
        f"📊 <b>Broadcast Complete</b>\n\n"
        f"✅ Sent: <b>{sent}</b>\n"
        f"❌ Failed: <b>{failed}</b>",
        parse_mode=ParseMode.HTML,
    )
    return ConversationHandler.END


# ──────────────────────────────────────────────────────────────────────────────
# ADMIN — STATS
# ──────────────────────────────────────────────────────────────────────────────

async def cmd_stats(update: Update, ctx: ContextTypes.DEFAULT_TYPE) -> None:
    if not is_admin(update.effective_user.id):
        return
    stats = await asyncio.to_thread(db.get_stats, DB_PATH)
    q_counts = await asyncio.to_thread(db.get_queue_counts, DB_PATH)
    active_min, period_lbl, ist_now = get_auto_post_interval_info()
    period_icon = "☀️" if period_lbl == "Day" else "🌙"
    auto_state = "🟢 ON" if is_auto_post_enabled() else "⏸️ PAUSED"

    next_tag = await asyncio.to_thread(db.preview_next_channel_no, DB_PATH)
    summary_text = (
        "<blockquote><b>📊 Bot &amp; Queue Statistics</b></blockquote>\n"
        "<blockquote>"
        f"👥 Total Users:      <b>{stats['total_users']}</b>\n"
        f"✅ Active Users:     <b>{stats['active_users']}</b>\n"
        f"📌 Total Channels:   <b>{stats['total_channels']}</b>\n"
        f"🟢 Active Channels:  <b>{stats['active_channels']}</b>\n"
        f"🏷️ Next Channel Tag: <b>#{next_tag}</b></blockquote>\n"
        "<blockquote><b>📋 Batch Link Queue (/add_links):</b>\n"
        f"⏳ Pending Links:    <b>{q_counts['pending']}</b>\n"
        f"✅ Posted Links:     <b>{q_counts['posted']}</b>\n"
        f"❌ Expired Links:    <b>{q_counts['expired']}</b>\n"
        f"⏱️ Auto-Poster:      <b>{auto_state}</b> ({period_icon} {period_lbl} {ist_now.strftime('%H:%M IST')}: every <b>{format_interval_label(active_min)}</b>)\n"
        f"🗓️ Schedule (IST):   Day <b>{format_short_interval(get_auto_post_day_interval_minutes())}</b> • Night <b>{format_short_interval(get_auto_post_night_interval_minutes())}</b>\n"
        f"🔒 Access Mode:      <b>100% Free • Private Protected (Bot Users Only)</b></blockquote>"
    )
    await update.message.reply_text(summary_text, parse_mode=ParseMode.HTML)


async def cmd_freshstart(update: Update, ctx: ContextTypes.DEFAULT_TYPE) -> None:
    """Admin command /freshstart — reset channels, queue & post numbering cleanly from #1."""
    if not is_admin(update.effective_user.id):
        return
    stats = await asyncio.to_thread(db.get_stats, DB_PATH)
    q_counts = await asyncio.to_thread(db.get_queue_counts, DB_PATH)
    next_tag = await asyncio.to_thread(db.preview_next_channel_no, DB_PATH)
    kb = InlineKeyboardMarkup([
        [InlineKeyboardButton("⚠️ Yes, Reset Channels & Queue to #1", callback_data="freshstart:confirm")],
        [InlineKeyboardButton("❌ Cancel", callback_data="freshstart:cancel")],
    ])
    await update.message.reply_text(
        "⚠️ <b>Fresh Start — Reset Channel &amp; Post Tracking to #1</b>\n\n"
        f"<b>Will be cleared:</b>\n"
        f"• Channels: <b>{stats['total_channels']}</b> (Active: {stats['active_channels']}, Next Tag: #{next_tag})\n"
        f"• Queue Links: <b>{q_counts['total']}</b> (Pending: {q_counts['pending']}, Posted: {q_counts['posted']})\n"
        f"• Post History logs in DB\n\n"
        f"<b>Will be kept safely:</b>\n"
        f"• 👥 All registered Users (<b>{stats['total_users']}</b>) &amp; bans\n"
        f"• ⚙️ Main Channel, Mandatory Channels &amp; IST Day/Night schedule\n\n"
        "<i>After reset, the very next channel added/posted will be <b>#1</b> across Posts, /menu, Unlock Cards &amp; Admin!</i>",
        parse_mode=ParseMode.HTML,
        reply_markup=kb,
    )


async def cb_freshstart(update: Update, ctx: ContextTypes.DEFAULT_TYPE) -> None:
    query = update.callback_query
    if not is_admin(query.from_user.id):
        await query.answer("⛔ Admin only.", show_alert=True)
        return
    action = query.data.split(":", 1)[1] if ":" in query.data else "cancel"
    if action != "confirm":
        await query.answer("Cancelled")
        await query.edit_message_text("❌ Fresh start cancelled. No data was modified.")
        return

    await query.answer("🔄 Resetting tracking to #1...")
    async with _QUEUE_POST_LOCK:
        old = await asyncio.to_thread(db.reset_channel_tracking_from_scratch, DB_PATH)
        invalidate_channel_cache()
        _MONITOR_NOTIFIED_DEAD.clear()
        _MONITOR_NOTIFIED_QUEUE_DEAD.clear()
        _channel_consecutive_failures.clear()
        _LINK_ALIVE_CACHE.clear()

    await query.edit_message_text(
        "✅ <b>Fresh Start Complete — Tracking Reset to #1!</b>\n\n"
        f"🗑️ Cleared <b>{old['channels']}</b> channel(s), <b>{old['link_queue']}</b> queue entry(s), "
        f"and <b>{old['posts']}</b> post log(s).\n"
        f"🏷️ Next Channel Tag is now <b>#1</b> everywhere (Main Channel Posts, /menu, Unlock Card &amp; Admin).\n\n"
        "📥 Send your links with /add_links whenever you're ready!",
        parse_mode=ParseMode.HTML,
    )


# ──────────────────────────────────────────────────────────────────────────────
# ADMIN — USERS
# ──────────────────────────────────────────────────────────────────────────────

async def cmd_users(update: Update, ctx: ContextTypes.DEFAULT_TYPE) -> None:
    if not is_admin(update.effective_user.id):
        return
    conn = db.get_connection(DB_PATH)
    rows = conn.execute(
        "SELECT * FROM users ORDER BY joined_at DESC LIMIT 20"
    ).fetchall()

    if not rows:
        await update.message.reply_text("No users yet.")
        return

    lines = ["👥 <b>Recent 20 Users</b>\n"]
    for r in rows:
        name = r["first_name"] or ""
        uname = format_user_display(r["username"], fallback="—")
        banned = " 🚫" if r["is_banned"] else ""
        lines.append(
            f"• <code>{r['user_id']}</code> {name} ({uname}){banned} — {r['joined_at'][:10]}"
        )
    await update.message.reply_text("\n".join(lines), parse_mode=ParseMode.HTML)


# ──────────────────────────────────────────────────────────────────────────────
# ADMIN — BAN / UNBAN
# ──────────────────────────────────────────────────────────────────────────────

async def cmd_ban(update: Update, ctx: ContextTypes.DEFAULT_TYPE) -> None:
    if not is_admin(update.effective_user.id):
        return
    args = ctx.args
    if not args:
        await update.message.reply_text("Usage: /ban <user_id>")
        return
    try:
        uid = int(args[0])
    except ValueError:
        await update.message.reply_text("❌ Invalid user_id.")
        return
    db.ban_user(DB_PATH, uid)
    await update.message.reply_text(f"🚫 User <code>{uid}</code> banned.", parse_mode=ParseMode.HTML)


async def cmd_unban(update: Update, ctx: ContextTypes.DEFAULT_TYPE) -> None:
    if not is_admin(update.effective_user.id):
        return
    args = ctx.args
    if not args:
        await update.message.reply_text("Usage: /unban <user_id>")
        return
    try:
        uid = int(args[0])
    except ValueError:
        await update.message.reply_text("❌ Invalid user_id.")
        return
    db.unban_user(DB_PATH, uid)
    await update.message.reply_text(f"✅ User <code>{uid}</code> unbanned.", parse_mode=ParseMode.HTML)


# ──────────────────────────────────────────────────────────────────────────────
# ADMIN — CHANNEL BROADCAST POST WIZARD (/post)
# ──────────────────────────────────────────────────────────────────────────────

async def cmd_post(update: Update, ctx: ContextTypes.DEFAULT_TYPE) -> int:
    """Start Channel Broadcast post creation wizard."""
    user = update.effective_user
    if not user:
        return ConversationHandler.END

    if update.effective_chat and update.effective_chat.type != "private":
        try:
            await update.message.reply_text(
                f"⚠️ Please message @{BOT_USERNAME} in a <b>private direct chat</b> to create and publish posts.",
                parse_mode=ParseMode.HTML
            )
        except Exception:
            pass
        return ConversationHandler.END

    if not is_admin(user.id):
        admin_list = get_admin_ids()
        await update.message.reply_text(
            f"❌ <b>Access Denied</b>\n\n"
            f"Your Telegram User ID is: <code>{user.id}</code>\n"
            f"Configured Admin IDs: <code>{admin_list}</code>\n\n"
            f"If you are the administrator, please ensure <code>ADMIN_IDS={user.id}</code> is set in <code>.env</code>.",
            parse_mode=ParseMode.HTML
        )
        return ConversationHandler.END

    ctx.user_data.clear()
    ctx.user_data["is_free"] = True
    ctx.user_data["post_price"] = 0.0
    ctx.user_data["post_cross_price"] = None
    await update.message.reply_text(
        "📢 <b>Create Channel Broadcast Post</b>\n\n"
        "This wizard publishes an announcement to your <b>Main Channel</b> with a <b>'Get Channel Link'</b> button.\n"
        "When users tap it, the bot delivers the <b>100% Free Private Protected Link</b> (Bot Users Only, non-forwardable/non-copiable)!\n\n"
        "📸🎬 <b>Step 1/3:</b> Send a <b>Photo or Video</b> for the post.\n"
        "(Or type <code>skip</code> if you want a text-only announcement.)\n\n"
        "💡 <i>Tip: Use /add_links to batch-queue links for auto-posting (Day: 1h • Night: 3h IST)!</i>\n"
        "Type /cancel anytime to abort.",
        parse_mode=ParseMode.HTML,
    )
    return POST_PHOTO


async def cmd_postfree(update: Update, ctx: ContextTypes.DEFAULT_TYPE) -> int:
    """Entry point for posting a FREE channel announcement (zero fee, direct link)."""
    user = update.effective_user
    if not user:
        return ConversationHandler.END

    if not is_admin(user.id):
        admin_list = get_admin_ids()
        await update.message.reply_text(
            f"❌ <b>Access Denied</b>\n\n"
            f"Your Telegram User ID is: <code>{user.id}</code>\n"
            f"Configured Admin IDs: <code>{admin_list}</code>\n\n"
            f"If you are the administrator, please ensure <code>ADMIN_IDS={user.id}</code> is set in <code>.env</code>.",
            parse_mode=ParseMode.HTML
        )
        return ConversationHandler.END

    ctx.user_data.clear()
    ctx.user_data["is_free"] = True
    ctx.user_data["post_price"] = 0.0
    ctx.user_data["post_cross_price"] = None
    ctx.user_data["free_link_mode"] = "direct"

    await update.message.reply_text(
        "🎁 <b>Create Free Channel Broadcast Post</b>\n\n"
        "This wizard publishes a <b>FREE Channel Announcement</b> to your <b>Main Channel</b>.\n"
        "Subscribers can join immediately with <b>zero payment</b>!\n\n"
        "📸🎬 <b>Step 1/3:</b> Send a <b>Photo or Video</b> for the post.\n"
        "(Or type <code>skip</code> if you want a text-only announcement.)\n\n"
        "✨ <i>Post caption and formatting will be generated automatically — no price or description needed!</i>\n"
        "Type /cancel anytime to abort.",
        parse_mode=ParseMode.HTML,
    )
    return POST_PHOTO


async def post_get_photo(update: Update, ctx: ContextTypes.DEFAULT_TYPE) -> int:
    """Receive photo, video, animation, or handle skip for broadcast post, then immediately prompt for channel."""
    msg = update.message
    ctx.user_data.pop("post_ocr_task", None)
    if msg.photo:
        photo_fid = msg.photo[-1].file_id
        ctx.user_data["post_photo"] = photo_fid
        ctx.user_data["post_media_type"] = "photo"
        ctx.user_data["post_ocr_task"] = asyncio.create_task(
            extract_channel_metadata_from_file_id(ctx.bot, photo_fid)
        )
        if msg.caption:
            ctx.user_data["post_text"] = msg.caption_html or msg.caption
    elif msg.video:
        ctx.user_data["post_photo"] = msg.video.file_id
        ctx.user_data["post_media_type"] = "video"
        if msg.caption:
            ctx.user_data["post_text"] = msg.caption_html or msg.caption
    elif msg.animation:
        ctx.user_data["post_photo"] = msg.animation.file_id
        ctx.user_data["post_media_type"] = "animation"
        if msg.caption:
            ctx.user_data["post_text"] = msg.caption_html or msg.caption
    elif msg.document and msg.document.mime_type and msg.document.mime_type.startswith("video/"):
        ctx.user_data["post_photo"] = msg.document.file_id
        ctx.user_data["post_media_type"] = "video"
        if msg.caption:
            ctx.user_data["post_text"] = msg.caption_html or msg.caption
    elif msg.text and msg.text.strip().lower() in ("skip", "/skip"):
        ctx.user_data["post_photo"] = None
        ctx.user_data["post_media_type"] = None
    elif msg.text:
        ctx.user_data["post_photo"] = None
        ctx.user_data["post_media_type"] = None
        ctx.user_data["post_text"] = msg.text_html or msg.text
    else:
        await msg.reply_text("⚠️ Please send a photo, video, or type <code>skip</code>.", parse_mode=ParseMode.HTML)
        return POST_PHOTO

    channels = get_active_channels_cached()
    is_free = ctx.user_data.get("is_free", False)
    step_label = "Step 2/3: Free Channel Link" if is_free else "Step 2/4: Private Channel Link"
    if channels:
        await update.message.reply_text(
            f"🔗 <b>{step_label}</b>\n\n"
            f"Select an existing channel below, OR directly <b>send/paste a channel invite link</b> (e.g. <code>https://t.me/+...</code>):\n\n"
            f"✨ <i>Description & emojis are generated automatically!</i>",
            parse_mode=ParseMode.HTML,
            reply_markup=build_post_channel_keyboard(channels, is_free=is_free, page=0),
        )
    else:
        await update.message.reply_text(
            f"🔗 <b>{step_label}</b>\n\n"
            f"Please paste or send the <b>channel invite link</b> (e.g. <code>https://t.me/+abcXYZ123</code>) you are sharing:\n\n"
            f"✨ <i>Description & emojis are generated automatically!</i>",
            parse_mode=ParseMode.HTML,
        )
    return POST_CHANNEL


async def post_get_text(update: Update, ctx: ContextTypes.DEFAULT_TYPE) -> int:
    """Fallback handler if text is provided."""
    text = update.message.text_html or update.message.text
    if text and text.strip().lower() not in ("skip", "/skip"):
        ctx.user_data["post_text"] = text

    channels = get_active_channels_cached()
    is_free = ctx.user_data.get("is_free", False)
    step_label = "Step 2/3: Free Channel Link" if is_free else "Step 2/4: Private Channel Link"
    if channels:
        await update.message.reply_text(
            f"🔗 <b>{step_label}</b>\n\n"
            f"Select an existing channel below, OR directly <b>send/paste a channel invite link</b> (e.g. <code>https://t.me/+...</code>):",
            parse_mode=ParseMode.HTML,
            reply_markup=build_post_channel_keyboard(channels, is_free=is_free, page=0),
        )
    else:
        await update.message.reply_text(
            f"🔗 <b>{step_label}</b>\n\n"
            f"Please paste or send the <b>channel invite link</b> (e.g. <code>https://t.me/+abcXYZ123</code>) you are sharing:",
            parse_mode=ParseMode.HTML,
        )
    return POST_CHANNEL


async def cb_post_channel_page(update: Update, ctx: ContextTypes.DEFAULT_TYPE) -> int:
    """Paginate existing channel picker inside /post Step 2."""
    query = update.callback_query
    try:
        page = max(0, int(query.data.split(":", 1)[1]))
    except (IndexError, ValueError):
        page = 0
    channels = get_active_channels_cached()
    if not channels:
        await query.answer("No channels available.")
        return POST_CHANNEL
    total_pages = max(1, (len(channels) + ADMIN_PAGE_SIZE - 1) // ADMIN_PAGE_SIZE)
    page = max(0, min(page, total_pages - 1))
    is_free = ctx.user_data.get("is_free", False)
    await query.answer(f"📄 Page {page + 1}/{total_pages}")
    try:
        await query.edit_message_reply_markup(
            reply_markup=build_post_channel_keyboard(channels, is_free=is_free, page=page)
        )
    except Exception:
        pass
    return POST_CHANNEL


async def cb_post_channel(update: Update, ctx: ContextTypes.DEFAULT_TYPE) -> int:
    """Receive channel selection via inline button."""
    query = update.callback_query
    await query.answer()
    data = query.data.split(":")[1]

    if data == "new":
        await query.edit_message_text(
            "🔗 <b>Enter Private Channel Link:</b>\n\n"
            "Please send the private channel invite link (e.g. <code>https://t.me/+abcXYZ123</code>):",
            parse_mode=ParseMode.HTML
        )
        return POST_CHANNEL

    channel_id = int(data)
    channel = db.get_channel(DB_PATH, channel_id)
    if not channel:
        await query.edit_message_text("❌ Channel not found. Cancelled.")
        return ConversationHandler.END

    # If a screenshot photo was uploaded in Step 1, auto-update channel name & photo/video counts
    ocr_task = ctx.user_data.pop("post_ocr_task", None)
    if ocr_task:
        try:
            ocr_name, ocr_media = await asyncio.wait_for(ocr_task, timeout=12.0)
            updates = {}
            if ocr_name:
                updates["name"] = ocr_name
            if ocr_media:
                updates["media_counts"] = ocr_media
            if updates:
                db.update_channel(DB_PATH, channel_id, **updates)
                invalidate_channel_cache()
                channel = db.get_channel(DB_PATH, channel_id) or channel
        except Exception as exc:
            logger.debug("OCR task in cb_post_channel skipped: %s", exc)

    ctx.user_data["post_channel_id"] = channel_id
    ctx.user_data["post_price"] = 0.0
    ctx.user_data["post_cross_price"] = None
    try:
        await query.edit_message_text(
            f"Selected Channel: <b>{html.escape(channel['name'])}</b>\n\n"
            f"Advancing to target main channel selection...",
            parse_mode=ParseMode.HTML,
        )
    except Exception:
        pass
    return await prompt_post_target(update, ctx)


async def post_get_channel_link(update: Update, ctx: ContextTypes.DEFAULT_TYPE) -> int:
    """Receive channel invite link entered as text message."""
    link = update.message.text.strip()
    link_low = link.lower()
    if not (
        link_low.startswith(("http://", "https://", "t.me/", "www.t.me/", "telegram.me/"))
        or (link.startswith("@") and len(link) >= 5)
    ):
        await update.message.reply_text("⚠️ Please enter a valid invite link starting with http/https, t.me/, or @username.")
        return POST_CHANNEL
    if link.startswith("@"):
        link = f"https://t.me/{link.lstrip('@')}"
    elif not link_low.startswith(("http://", "https://")):
        link = f"https://{link}"

    is_alive, reason = await check_channel_link_alive(link, bot=ctx.bot)
    if not is_alive:
        await update.message.reply_text(
            f"❌ <b>This channel link appears to be expired or the channel is banned!</b>\n\n"
            f"⚠️ Reason: {reason}\n\n"
            f"Please enter a valid, active channel invite link:",
            parse_mode=ParseMode.HTML,
        )
        return POST_CHANNEL

    # Extract channel name & photo/video counts from uploaded screenshot image (if any) + channel link
    ocr_name, ocr_media = "", ""
    ocr_task = ctx.user_data.pop("post_ocr_task", None)
    if ocr_task:
        try:
            ocr_name, ocr_media = await asyncio.wait_for(ocr_task, timeout=12.0)
        except Exception as exc:
            logger.debug("OCR task in post_get_channel_link skipped: %s", exc)
    elif ctx.user_data.get("post_photo"):
        ocr_name, ocr_media = await extract_channel_metadata_from_file_id(
            ctx.bot, ctx.user_data["post_photo"]
        )

    if not ocr_media and ctx.user_data.get("post_text"):
        _, cap_media = parse_channel_header_ocr_text(ctx.user_data["post_text"])
        if cap_media:
            ocr_media = cap_media

    link_title = extract_clean_title_from_alive_detail(reason)
    detected_name = ocr_name or link_title

    existing_ch = db.get_channel_by_link(DB_PATH, link)
    if existing_ch:
        channel_id = existing_ch["id"]
        channel_name = existing_ch["name"]
        updates: dict = {"is_active": 1}
        if detected_name and (
            ocr_name or re.match(r"^VIP Channel #\d+$", channel_name or "", re.IGNORECASE)
        ):
            channel_name = detected_name
            updates["name"] = channel_name
        if ocr_media:
            updates["media_counts"] = ocr_media
        db.update_channel(DB_PATH, channel_id, **updates)
        invalidate_channel_cache()
        ctx.user_data["post_channel_id"] = channel_id
        ctx.user_data["channel_default_price"] = existing_ch["price_inr"] or 0.0
    else:
        admin_id = update.effective_user.id
        count = len(db.get_all_channels(DB_PATH)) + 1
        channel_name = detected_name or f"VIP Channel #{count}"

        # Automatically save channel to database with extracted name and photo/video counts
        channel_id = db.add_channel(
            DB_PATH,
            name=channel_name,
            link=link,
            price_inr=0.0,
            description="🌟 Exclusive VIP Access • Daily Premium Content & Updates 🚀",
            admin_id=admin_id,
            media_counts=ocr_media or None,
        )
        invalidate_channel_cache()

        ctx.user_data["post_channel_id"] = channel_id
        ctx.user_data["channel_default_price"] = 0.0

    ctx.user_data["post_price"] = 0.0
    ctx.user_data["post_cross_price"] = None
    await update.message.reply_text(
        f"✅ Channel saved as <b>{html.escape(channel_name)}</b>!\n\n"
        f"Advancing to target main channel selection...",
        parse_mode=ParseMode.HTML,
    )
    return await prompt_post_target(update, ctx)


async def prompt_post_target(update: Update, ctx: ContextTypes.DEFAULT_TYPE) -> int:
    """Prompt user for target channel after price and cross-price are set."""
    default_target = db.get_setting(DB_PATH, "main_channel_id") or MAIN_CHANNEL_ID
    ctx.user_data["default_target"] = default_target
    is_free = ctx.user_data.get("is_free", False)
    step_num = "3/3" if is_free else "4/4"

    if default_target:
        keyboard = InlineKeyboardMarkup([
            [InlineKeyboardButton(f"📢 Post to Default Channel ({default_target})", callback_data="target_default")]
        ])
        await reply_or_send_text(
            update, ctx,
            f"📢 <b>Step {step_num}: Target Main Channel</b>\n\n"
            f"Configured default channel: <code>{default_target}</code>\n\n"
            f"Tap the button below to publish to your default channel, or type another channel username/ID:",
            reply_markup=keyboard,
        )
    else:
        await reply_or_send_text(
            update, ctx,
            f"📢 <b>Step {step_num}: Target Main Channel</b>\n\n"
            "Enter the channel username or numeric ID where this post will be sent (e.g. <code>@MyMainCommunity</code> or <code>-1004296919279</code>):\n\n"
            "⚠️ <i>Make sure this bot is added as an Administrator in that channel with 'Post Messages' permission!</i>",
        )
    return POST_TARGET


async def post_get_price(update: Update, ctx: ContextTypes.DEFAULT_TYPE) -> int:
    """Pricing step retired — all channels are 100% free."""
    ctx.user_data["post_price"] = 0.0
    ctx.user_data["post_cross_price"] = None
    return await prompt_post_target(update, ctx)


async def post_get_cross_price(update: Update, ctx: ContextTypes.DEFAULT_TYPE) -> int:
    """Cross-price step retired — all channels are 100% free."""
    ctx.user_data["post_cross_price"] = None
    return await prompt_post_target(update, ctx)


async def cb_post_target_default(update: Update, ctx: ContextTypes.DEFAULT_TYPE) -> int:
    """Handle clicking default target channel button."""
    query = update.callback_query
    await query.answer()
    default_target = ctx.user_data.get("default_target")
    if not default_target:
        await query.edit_message_text("❌ No default channel found. Please type the channel username or ID.")
        return POST_TARGET

    ctx.user_data["post_target"] = default_target
    try:
        await query.edit_message_text(f"📢 Selected Target Channel: <b>{default_target}</b>", parse_mode=ParseMode.HTML)
    except Exception:
        pass
    return await render_post_preview(query.message, ctx)


async def post_get_target(update: Update, ctx: ContextTypes.DEFAULT_TYPE) -> int:
    """Receive target channel via text, then show preview."""
    text = update.message.text.strip()
    default_target = ctx.user_data.get("default_target")

    if text.lower() == "use" and default_target:
        target = default_target
    else:
        target = text

    ctx.user_data["post_target"] = target
    return await render_post_preview(update.message, ctx)


async def render_post_preview(message, ctx: ContextTypes.DEFAULT_TYPE) -> int:
    """Helper to render preview and confirmation buttons."""
    target = ctx.user_data["post_target"]
    channel = db.get_channel(DB_PATH, ctx.user_data["post_channel_id"])
    price = ctx.user_data["post_price"]
    photo_file_id = ctx.user_data.get("post_photo")
    media_type = ctx.user_data.get("post_media_type", "photo")
    bot_username = BOT_USERNAME

    is_free = ctx.user_data.get("is_free", False) or (price is not None and price <= 0)
    link_mode = ctx.user_data.get("free_link_mode", "direct")

    ch_id = channel["id"] if channel else ctx.user_data.get("post_channel_id", "")
    ch_no = (
        db.ensure_channel_number(DB_PATH, int(ch_id))
        if str(ch_id).isdigit() and channel
        else (get_channel_no(channel) if channel else None)
    )
    if channel:
        channel = db.get_channel(DB_PATH, int(ch_id)) or channel
    ch_name = channel["name"] if channel else "VIP Channel"
    safe_ch_name = html.escape(str(ch_name))
    ch_id_tag = f" (<code>#{ch_no}</code>)" if ch_no else ""
    custom_text = ctx.user_data.get("post_text") or ""

    photos_val, videos_val = inspector.parse_counts_from_media_text(
        (row_get(channel, "media_counts") if channel else "") or ""
    )
    preview_caption = build_channel_post_caption(
        ch_name,
        videos_val,
        photos_val,
        channel_number=ch_no,
        custom_text=custom_text,
    )
    preview_kb = build_channel_post_keyboard(
        f"https://t.me/{bot_username}?start=c_{ch_id}",
        channel_number=ch_no,
    )
    if photo_file_id and len(preview_caption) > 1024:
        preview_caption = preview_caption[:1020] + "..."

    ctx.user_data["final_caption"] = preview_caption
    admin_controls = InlineKeyboardMarkup([
        [InlineKeyboardButton("🚀 Publish to Main Channel", callback_data="post_publish")],
        [InlineKeyboardButton("❌ Cancel", callback_data="post_abort")],
    ])

    chat_id = message.chat_id
    await ctx.bot.send_message(
        chat_id=chat_id,
        text="📋 <b>POST PREVIEW</b> — How it will appear in your channel:",
        parse_mode=ParseMode.HTML,
    )

    if photo_file_id:
        try:
            if media_type == "video":
                await ctx.bot.send_video(
                    chat_id=chat_id,
                    video=photo_file_id,
                    caption=preview_caption,
                    parse_mode=ParseMode.HTML,
                    reply_markup=preview_kb,
                )
            elif media_type == "animation":
                await ctx.bot.send_animation(
                    chat_id=chat_id,
                    animation=photo_file_id,
                    caption=preview_caption,
                    parse_mode=ParseMode.HTML,
                    reply_markup=preview_kb,
                )
            else:
                await ctx.bot.send_photo(
                    chat_id=chat_id,
                    photo=photo_file_id,
                    caption=preview_caption,
                    parse_mode=ParseMode.HTML,
                    reply_markup=preview_kb,
                )
        except Exception as exc:
            logger.warning("Could not send preview media, falling back to text: %s", exc)
            await ctx.bot.send_message(
                chat_id=chat_id,
                text=preview_caption,
                parse_mode=ParseMode.HTML,
                reply_markup=preview_kb,
            )
    else:
        await ctx.bot.send_message(
            chat_id=chat_id,
            text=preview_caption,
            parse_mode=ParseMode.HTML,
            reply_markup=preview_kb,
        )

    await ctx.bot.send_message(
        chat_id=chat_id,
        text=(
            f"🏷️ <b>Channel:</b> <b>{safe_ch_name}</b>{ch_id_tag}\n"
            f"📢 <b>Target:</b> <b>{html.escape(str(target))}</b>\n\n"
            f"Tap Publish when ready:"
        ),
        parse_mode=ParseMode.HTML,
        reply_markup=admin_controls,
    )
    return POST_PREVIEW


async def cb_post_toggle_mode(update: Update, ctx: ContextTypes.DEFAULT_TYPE) -> int:
    """Toggle between Direct Channel Link and Bot Deep-Link for free posts."""
    query = update.callback_query
    await query.answer()
    current = ctx.user_data.get("free_link_mode", "direct")
    ctx.user_data["free_link_mode"] = "bot" if current == "direct" else "direct"
    return await render_post_preview(query.message, ctx)


async def cb_post_publish(update: Update, ctx: ContextTypes.DEFAULT_TYPE) -> int:
    """Publish broadcast post to target channel."""
    query = update.callback_query
    await query.answer()

    target = ctx.user_data.get("post_target")
    channel_id = ctx.user_data.get("post_channel_id")
    price = ctx.user_data.get("post_price", 0.0)
    photo_file_id = ctx.user_data.get("post_photo")
    media_type = ctx.user_data.get("post_media_type", "photo")
    final_caption = ctx.user_data.get("final_caption")
    cross_price = ctx.user_data.get("post_cross_price")
    is_free = ctx.user_data.get("is_free", False) or price <= 0
    link_mode = ctx.user_data.get("free_link_mode", "direct")
    admin_id = update.effective_user.id
    channel = db.get_channel(DB_PATH, channel_id)

    if not target or not channel_id:
        await query.edit_message_text("❌ Session expired. Please start /post again.")
        return ConversationHandler.END

    # 1. Create post entry in DB
    post_id = db.create_post(
        DB_PATH,
        admin_id=admin_id,
        channel_id=channel_id,
        title=channel["name"],
        caption=ctx.user_data.get("post_text", ""),
        photo_file_id=photo_file_id,
        price_inr=price,
        target_channel=target,
        cross_price_inr=cross_price,
    )

    ch_no = db.ensure_channel_number(DB_PATH, int(channel_id))
    bot_username = BOT_USERNAME
    channel_keyboard = build_channel_post_keyboard(
        f"https://t.me/{bot_username}?start=c_{channel_id}",
        channel_number=ch_no,
    )

    # 2. Send to Channel (Telegram native channel identity)
    try:
        try:
            target_chat_id = int(target)
        except (ValueError, TypeError):
            target_chat_id = target

        if photo_file_id:
            try:
                if media_type == "video":
                    msg = await ctx.bot.send_video(
                        chat_id=target_chat_id,
                        video=photo_file_id,
                        caption=final_caption,
                        parse_mode=ParseMode.HTML,
                        reply_markup=channel_keyboard,
                    )
                elif media_type == "animation":
                    msg = await ctx.bot.send_animation(
                        chat_id=target_chat_id,
                        animation=photo_file_id,
                        caption=final_caption,
                        parse_mode=ParseMode.HTML,
                        reply_markup=channel_keyboard,
                    )
                else:
                    msg = await ctx.bot.send_photo(
                        chat_id=target_chat_id,
                        photo=photo_file_id,
                        caption=final_caption,
                        parse_mode=ParseMode.HTML,
                        reply_markup=channel_keyboard,
                    )
            except Exception as photo_exc:
                logger.warning("Failed to send media to channel (%s), falling back to text: %s", photo_file_id, photo_exc)
                msg = await ctx.bot.send_message(
                    chat_id=target_chat_id,
                    text=final_caption,
                    parse_mode=ParseMode.HTML,
                    reply_markup=channel_keyboard,
                )
        else:
            msg = await ctx.bot.send_message(
                chat_id=target_chat_id,
                text=final_caption,
                parse_mode=ParseMode.HTML,
                reply_markup=channel_keyboard,
            )

        db.update_post_msg_id(DB_PATH, post_id, msg.message_id)

        button_link_info = f"https://t.me/{bot_username}?start=c_{channel_id}"

        safe_pub_ch_name = html.escape(str(channel["name"] if channel else f"Channel #{ch_no}"))
        await query.edit_message_text(
            f"🎉 <b>Post Successfully Published!</b>\n\n"
            f"🏷️ <b>Channel:</b> <b>{safe_pub_ch_name}</b> (<code>#{ch_no}</code>)\n"
            f"📌 <b>Post ID:</b> <code>{post_id}</code>\n"
            f"📢 <b>Target Channel:</b> {html.escape(str(target))}\n"
            f"🔢 <b>Message ID:</b> <code>{msg.message_id}</code>\n"
            f"🔗 <b>Button Link:</b> <code>{html.escape(button_link_info)}</code>\n\n"
            f"✅ Users tap the button to receive the 100% Free Private Protected link inside the bot!",
            parse_mode=ParseMode.HTML,
        )
    except Exception as exc:
        logger.error("Failed to publish to channel %s: %s", target, exc)
        await query.edit_message_text(
            f"❌ <b>Publish Failed!</b>\n\n"
            f"Telegram Error: <code>{exc}</code>\n\n"
            f"<b>Checklist to fix:</b>\n"
            f"1. Is the bot added to <b>{target}</b>?\n"
            f"2. Is the bot promoted to <b>Administrator</b> with 'Post Messages' permission?\n"
            f"3. Is the channel username or ID correct?",
            parse_mode=ParseMode.HTML,
        )

    ctx.user_data.clear()
    return ConversationHandler.END


async def cb_post_abort(update: Update, ctx: ContextTypes.DEFAULT_TYPE) -> int:
    query = update.callback_query
    await query.answer()
    ctx.user_data.clear()
    await query.edit_message_text("❌ Broadcast post publication cancelled.")
    return ConversationHandler.END


# ──────────────────────────────────────────────────────────────────────────────
# ADMIN — POSTS LIST & CHANNEL SETTINGS
# ──────────────────────────────────────────────────────────────────────────────

async def cmd_posts(update: Update, ctx: ContextTypes.DEFAULT_TYPE) -> None:
    """List recent broadcast posts."""
    if not is_admin(update.effective_user.id):
        return
    posts = db.get_recent_posts(DB_PATH, limit=10)
    if not posts:
        await update.message.reply_text("No broadcast posts created yet. Use /post to create one!")
        return

    lines = ["📢 <b>Recent Broadcast Posts</b>\n"]
    for p in posts:
        p_ch_no = row_get(p, "channel_no") or p["channel_id"]
        safe_p_name = html.escape(str(p["channel_name"] or f"Channel #{p_ch_no}"))
        lines.append(
            f"<b>[Post #{p['id']}] {safe_p_name}</b> (<code>#{p_ch_no}</code>)\n"
            f"  📢 Target: <code>{html.escape(str(p['target_channel'] or ''))}</code> | "
            f"📅 {p['created_at'][:16]} | 🔢 Msg ID: {p['channel_msg_id'] or 'N/A'}\n"
        )
    await update.message.reply_text("\n".join(lines), parse_mode=ParseMode.HTML)


async def cmd_clearposts(update: Update, ctx: ContextTypes.DEFAULT_TYPE) -> None:
    """Safeguard: inform admin that bulk post deletion has been permanently disabled."""
    if not is_admin(update.effective_user.id):
        return

    await update.message.reply_text(
        "🛡️ <b>Bulk Deletion Permanently Disabled</b>\n\n"
        "The <code>/clearposts</code> command has been removed to protect against accidental mass deletion of channel posts.\n\n"
        "<b>To delete a specific post safely:</b>\n"
        "• Use <code>/delpost &lt;message_id_or_link&gt;</code>\n"
        "• Or forward the channel post to this chat to delete it with one tap.",
        parse_mode=ParseMode.HTML,
    )


async def cmd_setmainchannel(update: Update, ctx: ContextTypes.DEFAULT_TYPE) -> None:
    """Set default main channel for broadcasts."""
    if not is_admin(update.effective_user.id):
        return
    args = ctx.args
    if not args:
        curr = db.get_setting(DB_PATH, "main_channel_id") or MAIN_CHANNEL_ID or "Not set"
        await update.message.reply_text(
            f"Usage: /setmainchannel <@channel_username or channel_id>\n\n"
            f"Current default: <code>{curr}</code>",
            parse_mode=ParseMode.HTML,
        )
        return

    channel_target = args[0].strip()
    db.set_setting(DB_PATH, "main_channel_id", channel_target)
    await update.message.reply_text(
        f"✅ Default Main Channel set to: <code>{channel_target}</code>",
        parse_mode=ParseMode.HTML,
    )


async def cmd_getid(update: Update, ctx: ContextTypes.DEFAULT_TYPE) -> None:
    """Get chat ID and information."""
    msg = update.effective_message
    chat = update.effective_chat

    if msg.forward_from_chat:
        fwd = msg.forward_from_chat
        await msg.reply_text(
            f"📋 <b>Forwarded Chat Info:</b>\n\n"
            f"Title: <b>{fwd.title}</b>\n"
            f"Type: <code>{fwd.type}</code>\n"
            f"Chat ID: <code>{fwd.id}</code>\n"
            f"Username: @{fwd.username or 'none'}",
            parse_mode=ParseMode.HTML,
        )
        return

    await msg.reply_text(
        f"📋 <b>Current Chat Info:</b>\n\n"
        f"Title/Name: <b>{chat.title or chat.first_name}</b>\n"
        f"Type: <code>{chat.type}</code>\n"
        f"Chat ID: <code>{chat.id}</code>\n"
        f"User ID: <code>{update.effective_user.id}</code>\n\n"
        f"💡 <i>Tip: Forward any message from your private channel here to quickly find its Channel Chat ID!</i>",
        parse_mode=ParseMode.HTML,
    )


# ──────────────────────────────────────────────────────────────────────────────
# JOIN REQUEST VERIFICATION ENGINE (ANTI-LEAK PROTECTION)
# ──────────────────────────────────────────────────────────────────────────────

async def handle_chat_join_request(update: Update, ctx: ContextTypes.DEFAULT_TYPE) -> None:
    """
    Automatically verifies and handles join requests for private channels.
    Approves ONLY if the requesting Telegram user is a registered, non-banned
    bot user who unlocked this channel in the bot and stays subscribed to mandatory channels.
    """
    join_req = update.chat_join_request
    user = join_req.from_user
    chat = join_req.chat

    channel = await asyncio.to_thread(db.get_channel_by_chat_id, DB_PATH, chat.id)
    if not channel:
        logger.warning("Join request for unmanaged chat %s (%d)", chat.title, chat.id)
        return

    user_row = await asyncio.to_thread(db.get_user, DB_PATH, user.id)
    is_registered = user_row is not None
    banned = await is_user_banned(user.id)
    has_unlock = await db_has_access(user.id, channel["id"])
    unjoined_mand = await get_unjoined_mandatory_channels(ctx.bot, user.id, bypass_cache=True)

    if is_registered and not banned and has_unlock and not unjoined_mand:
        try:
            await join_req.approve()
            logger.info("Approved join request for bot user %d (%s) in chat %s (%d)", user.id, user.first_name, chat.title, chat.id)
            await ctx.bot.send_message(
                chat_id=user.id,
                text=f"✅ <b>Welcome to {html.escape(chat.title or 'the channel')}!</b>\nYour private access has been verified and approved.",
                parse_mode=ParseMode.HTML,
                protect_content=True,
            )
        except Exception as exc:
            logger.error("Failed to approve join request: %s", exc)
    else:
        try:
            await join_req.decline()
            logger.warning(
                "Declined unauthorized join request for user %d in chat %s (%d) [reg=%s banned=%s unlock=%s missing_mand=%d]",
                user.id, chat.title, chat.id, is_registered, banned, has_unlock, len(unjoined_mand),
            )
            if unjoined_mand and not banned:
                await send_mandatory_channels_prompt(
                    join_req,
                    ctx,
                    unjoined_mand,
                    f"c_{channel['id']}",
                )
            else:
                await ctx.bot.send_message(
                    chat_id=user.id,
                    text=(
                        f"🚫 <b>Access Denied to {html.escape(chat.title or 'this channel')}</b>\n\n"
                        f"Only verified <b>@{BOT_USERNAME}</b> users can access this private link.\n"
                        f"👉 Open @{BOT_USERNAME} to get your free private access link directly."
                    ),
                    parse_mode=ParseMode.HTML,
                    protect_content=True,
                )
        except Exception as exc:
            logger.warning("Failed to notify declined user %d: %s", user.id, exc)


# ──────────────────────────────────────────────────────────────────────────────
# MAIN — SETUP & RUN
# ──────────────────────────────────────────────────────────────────────────────

async def verify_and_prune_active_channels_fast(bot) -> list:
    """
    Fast startup pass: deduplicate duplicate active links and backfill missing generic channel titles.
    Does NOT auto-deactivate expired/dead links on startup so the 10-minute link monitor
    can alert admins first and let admins decide to deactivate & delete posts.
    """
    active_channels = await asyncio.to_thread(db.get_active_channels, DB_PATH)
    if not active_channels:
        return []

    seen_keys: dict[str, int] = {}
    unique_channels = []
    for ch in sorted(active_channels, key=lambda r: r["id"], reverse=True):
        cid = ch["id"]
        link = (row_get(ch, "link") or "").strip()
        key = _canonical_telegram_link_key(link)
        if not link or (key and key in seen_keys):
            await asyncio.to_thread(db.update_channel, DB_PATH, cid, is_active=0)
            logger.info("Deactivated duplicate/empty channel #%d (%s) from /menu.", cid, ch["name"])
            continue
        if key:
            seen_keys[key] = cid
        unique_channels.append(ch)

    unique_channels.sort(key=lambda r: r["id"])
    sem = asyncio.Semaphore(2)
    live_channels = []

    async def _check_one(ch):
        cid = ch["id"]
        cur_name = (row_get(ch, "name") or "").strip()
        link = (row_get(ch, "link") or "").strip()
        chat_id = row_get(ch, "chat_id")
        is_generic_name = bool(re.match(r"^VIP Channel #\d+$", cur_name, re.IGNORECASE))

        if is_generic_name and link:
            async with sem:
                await asyncio.sleep(0.6)
                is_alive, detail = await check_channel_link_alive(link, bot=bot, chat_id=chat_id)
            if is_alive:
                link_title = extract_clean_title_from_alive_detail(detail)
                if link_title:
                    await asyncio.to_thread(db.update_channel, DB_PATH, cid, name=link_title)
        return ch

    results = await asyncio.gather(*(_check_one(c) for c in unique_channels), return_exceptions=True)
    for res in results:
        if isinstance(res, (dict, object)) and res is not None and not isinstance(res, Exception):
            live_channels.append(res)

    invalidate_channel_cache()
    return live_channels


async def backfill_channels_metadata_worker(bot, live_active_channels: Optional[list] = None) -> None:
    """
    Background task: extract photo/video counts & header title via OCR for live active channels.
    """
    try:
        if live_active_channels is None:
            live_active_channels = await verify_and_prune_active_channels_fast(bot)

        for ch in live_active_channels:
            cid = ch["id"]
            fresh_ch = await asyncio.to_thread(db.get_channel, DB_PATH, cid) or ch
            if not row_get(fresh_ch, "is_active", 1):
                continue
            cur_name = (row_get(fresh_ch, "name") or "").strip()
            cur_media = (row_get(fresh_ch, "media_counts") or "").strip()
            link = (row_get(fresh_ch, "link") or "").strip()
            is_generic_name = bool(re.match(r"^VIP Channel #\d+$", cur_name, re.IGNORECASE))

            if not is_generic_name and cur_media:
                continue

            ocr_name, ocr_media = "", ""
            latest_post = await asyncio.to_thread(
                db.get_latest_post_for_channel, DB_PATH, cid, link, cur_name
            )
            if not (latest_post and latest_post["photo_file_id"]):
                latest_post = await asyncio.to_thread(
                    db.get_latest_post_for_channel, DB_PATH, cid, link, f"VIP Channel #{cid}"
                )

            if latest_post and latest_post["photo_file_id"]:
                fid = str(latest_post["photo_file_id"]).split("-100")[0].strip()
                if fid.startswith("AgAC"):
                    ocr_name, ocr_media = await extract_channel_metadata_from_file_id(bot, fid)
                    await asyncio.sleep(0.5)

            if not ocr_media and latest_post and latest_post["caption"]:
                _, cap_media = parse_channel_header_ocr_text(latest_post["caption"])
                if cap_media:
                    ocr_media = cap_media

            updates: dict = {}
            if is_generic_name and ocr_name:
                updates["name"] = ocr_name
            if not cur_media and ocr_media:
                updates["media_counts"] = ocr_media

            if updates:
                await asyncio.to_thread(db.update_channel, DB_PATH, cid, **updates)
                invalidate_channel_cache()
                logger.info("Backfilled active channel #%d metadata: %s", cid, updates)

        logger.info("Completed active channels verification & metadata backfill for /menu.")
    except asyncio.CancelledError:
        return
    except Exception as exc:
        logger.warning("Error in backfill_channels_metadata_worker: %s", exc)


async def post_init(app: Application) -> None:
    """Start IST Day/Night batch link queue auto-poster, channel link monitor, and set bot commands."""
    global BOT_ID, BOT_USERNAME
    try:
        me = await app.bot.get_me()
        BOT_ID = me.id
        BOT_USERNAME = me.username or BOT_USERNAME
        logger.info("Main Bot authenticated: @%s (Bot ID: %s)", BOT_USERNAME, BOT_ID)
    except Exception as exc:
        logger.warning("Could not refresh bot profile in post_init: %s", exc)

    # 1. Verify delivery & Telethon MTProto inspector config on startup
    if inspector.is_telethon_configured():
        mtproto_ok = await inspector.warmup_telethon_client()
        logger.info(
            "Bot Ready — Delivery Mode: 100% Free Private Protected (Bot Users Only) | Telethon MTProto: %s",
            inspector.get_telethon_status_label() if mtproto_ok else "FAILED (falling back to web preview)",
        )
    else:
        logger.info(
            "Bot Ready — Delivery Mode: 100% Free Private Protected (Bot Users Only) | Telethon MTProto: OFF (web-fallback)"
        )

    # 1b. Verify bot admin access & invite links for all configured MANDATORY_CHANNELS
    if MANDATORY_CHANNELS:
        for m_cid in MANDATORY_CHANNELS:
            try:
                m_info = await get_channel_info(app.bot, m_cid)
                bot_mem = await app.bot.get_chat_member(chat_id=m_cid, user_id=BOT_ID or app.bot.id)
                is_adm = bot_mem.status in (ChatMemberStatus.ADMINISTRATOR, ChatMemberStatus.OWNER)
                if is_adm:
                    logger.info(
                        "[MANDATORY] Active & enforced: %s (%d) | invite=%s",
                        m_info.get("title"), m_cid, "OK" if m_info.get("invite_link") else "MISSING",
                    )
                else:
                    logger.warning(
                        "[MANDATORY] Bot is NOT admin in %s (%d) — status=%s! Promote bot to Admin so leave/join checks work.",
                        m_info.get("title"), m_cid, bot_mem.status,
                    )
            except Exception as m_exc:
                logger.warning(
                    "[MANDATORY] Cannot access mandatory channel %d: %s (add bot as Administrator!)",
                    m_cid, m_exc,
                )

    # 2. Reconcile canonical `#` tags, recover deleted post media & prune duplicate active channels before /menu
    live_channels = None
    try:
        await asyncio.to_thread(db.reconcile_channel_numbers, DB_PATH)
        carved_count = await asyncio.to_thread(db.recover_deleted_posts_from_sqlite_bytes, DB_PATH)
        if carved_count:
            logger.info("Recovered %d deleted post record(s) (with photo/video file_ids) from SQLite storage.", carved_count)
        live_channels = await verify_and_prune_active_channels_fast(app.bot)
        logger.info("Verified %d active working channel(s) for /menu.", len(live_channels))
    except Exception as exc:
        logger.warning("Could not run active channel verification in post_init: %s", exc)

    # 3. Start IST Day/Night batch link auto-poster, metadata backfill, and 10-minute link monitor job
    queue_poster_task = asyncio.create_task(hourly_link_queue_poster_worker(app.bot))
    app.bot_data["queue_poster_task"] = queue_poster_task
    backfill_task = asyncio.create_task(backfill_channels_metadata_worker(app.bot, live_channels))
    app.bot_data["backfill_task"] = backfill_task
    monitor_task = asyncio.create_task(channel_link_monitor_worker(app.bot))
    app.bot_data["monitor_task"] = monitor_task

    # 4. Set bot commands
    user_cmds = [
        BotCommand("start", "Start the bot"),
        BotCommand("menu", "Browse available channels"),
        BotCommand("help", "Instructions & FAQ guide"),
    ]
    admin_cmds = user_cmds + [
        BotCommand("add_links", "Save a batch of channel links in DB queue (numbered)"),
        BotCommand("queue", "View numbered link queue & Day/Night auto-poster controls"),
        BotCommand("postnow", "Immediately inspect & post the next queued link"),
        BotCommand("checkexpired", "Check queue (auto-delete expired) & posted channels"),
        BotCommand("dellink", "Remove a numbered link from the queue"),
        BotCommand("setinterval", "Set Day/Night IST auto-post intervals (60 180)"),
        BotCommand("freshstart", "Reset channels, queue & post # tags cleanly to #1"),
        BotCommand("post", "Manually create & broadcast a post to Main Channel"),
        BotCommand("reactivate", "Reactivate & repost deleted channels"),
        BotCommand("posts", "List broadcast posts"),
        BotCommand("delpost", "Delete a specific post from channel"),
        BotCommand("setmainchannel", "Set default main channel"),
        BotCommand("addchannel", "Add a single channel"),
        BotCommand("editchannel", "Edit a channel"),
        BotCommand("delchannel", "Deactivate a channel"),
        BotCommand("channels", "List all channels"),
        BotCommand("getid", "Get Chat ID of current or forwarded chat"),
        BotCommand("setchatid", "Set Channel Chat ID"),
        BotCommand("broadcast", "Broadcast a message to all users"),
        BotCommand("stats", "View full bot & queue statistics"),
        BotCommand("users", "List recent users"),
        BotCommand("mandatory", "View status of mandatory channels"),
        BotCommand("checklinks", "Validate channel links & detect duplicates"),
        BotCommand("newlinks", "Compare links & get links not added in bot yet"),
        BotCommand("ban", "Ban a user"),
        BotCommand("unban", "Unban a user"),
    ]
    await app.bot.set_my_commands(user_cmds)
    for admin_id in ADMIN_IDS:
        try:
            from telegram import BotCommandScopeChat
            await app.bot.set_my_commands(
                admin_cmds, scope=BotCommandScopeChat(chat_id=admin_id)
            )
        except Exception:
            pass


async def post_shutdown(app: Application) -> None:
    """Cleanup batch link auto-poster, Telethon session, and background workers on shutdown."""
    for task_key, label in (
        ("queue_poster_task", "Batch link queue auto-poster"),
        ("backfill_task", "Metadata backfill worker"),
        ("monitor_task", "Channel link monitor"),
    ):
        task = app.bot_data.get(task_key)
        if task:
            task.cancel()
            logger.info("%s cancelled.", label)
    await inspector.close_telethon_client()


async def global_error_handler(update: object, context: ContextTypes.DEFAULT_TYPE) -> None:
    """Log error and notify user/admin if possible."""
    err = context.error
    if isinstance(err, (BadRequest, Forbidden, TimedOut, NetworkError)):
        err_str = str(err).lower()
        if any(ign in err_str for ign in [
            "query is too old",
            "query id is invalid",
            "message is not modified",
            "message to delete not found",
            "message can't be deleted",
            "message to edit not found",
            "message can't be edited",
            "bot was blocked by the user",
            "user is deactivated",
            "chat not found",
            "timed out",
        ]):
            logger.debug("Harmless Telegram API condition ignored: %s", err)
            return

    logger.error("Exception while handling an update: %s", err, exc_info=err)
    if isinstance(update, Update) and update.effective_message:
        try:
            await update.effective_message.reply_text(
                "⚠️ An unexpected error occurred. Please try again or use /cancel to restart.",
                parse_mode=ParseMode.HTML,
            )
        except Exception:
            pass


def main() -> None:
    # Ensure an asyncio event loop exists in MainThread (required for Python 3.12/3.14+)
    try:
        loop = asyncio.get_running_loop()
    except RuntimeError:
        loop = asyncio.new_event_loop()
        asyncio.set_event_loop(loop)

    if not BOT_TOKEN:
        raise ValueError("BOT_TOKEN is not set in .env")
    if not ADMIN_IDS:
        raise ValueError("ADMIN_IDS is not set in .env")

    db.init_db(DB_PATH)
    logger.info("Starting bot… Admins: %s", ADMIN_IDS)

    # High-concurrency HTTPX connection pool for 5000+ user base
    bot_request = HTTPXRequest(
        connection_pool_size=64,
        connect_timeout=20.0,
        read_timeout=20.0,
        write_timeout=20.0,
        pool_timeout=30.0,
    )
    updates_request = HTTPXRequest(
        connection_pool_size=4,
        connect_timeout=20.0,
        read_timeout=35.0,
        write_timeout=20.0,
        pool_timeout=30.0,
    )

    app = (
        Application.builder()
        .token(BOT_TOKEN)
        .concurrent_updates(64)
        .request(bot_request)
        .get_updates_request(updates_request)
        .post_init(post_init)
        .post_shutdown(post_shutdown)
        .build()
    )

    app.add_error_handler(global_error_handler)

    # ── Cancel handler (global) ──────────────────────────────────────────────
    cancel_handler = CommandHandler("cancel", cmd_cancel)

    # ── Add Channel conversation ─────────────────────────────────────────────
    add_channel_conv = ConversationHandler(
        entry_points=[CommandHandler("addchannel", cmd_addchannel)],
        states={
            AC_NAME:    [MessageHandler(filters.TEXT & ~filters.COMMAND, ac_get_name)],
            AC_LINK:    [MessageHandler(filters.TEXT & ~filters.COMMAND, ac_get_link)],
            AC_PRICE:   [MessageHandler(filters.TEXT & ~filters.COMMAND, ac_get_price)],
            AC_DESC:    [MessageHandler(filters.TEXT & ~filters.COMMAND, ac_get_desc)],
            AC_CHAT_ID: [MessageHandler(filters.TEXT & ~filters.COMMAND, ac_get_chat_id)],
        },
        fallbacks=[cancel_handler],
    )

    # ── Channel Broadcast Post wizard conversation ───────────────────────────
    post_conv = ConversationHandler(
        entry_points=[
            CommandHandler(["post", "broadcast_channel", "createpost"], cmd_post),
            CommandHandler(["postfree", "freepost", "broadcast_free"], cmd_postfree),
        ],
        states={
            POST_PHOTO: [
                MessageHandler(
                    filters.PHOTO | filters.VIDEO | filters.ANIMATION | filters.Document.VIDEO,
                    post_get_photo,
                ),
                MessageHandler(filters.TEXT & ~filters.COMMAND, post_get_photo),
                CommandHandler("skip", post_get_photo),
            ],
            POST_TEXT: [MessageHandler(filters.TEXT & ~filters.COMMAND, post_get_text)],
            POST_CHANNEL: [
                CallbackQueryHandler(cb_post_channel, pattern=r"^post_ch:"),
                CallbackQueryHandler(cb_post_channel_page, pattern=r"^post_ch_page:"),
                CallbackQueryHandler(cb_menu_noop, pattern=r"^menu_noop$"),
                MessageHandler(filters.TEXT & ~filters.COMMAND, post_get_channel_link),
            ],
            POST_PRICE: [
                MessageHandler(filters.TEXT & ~filters.COMMAND, post_get_price),
                CommandHandler("skip", post_get_price),
            ],
            POST_CROSS_PRICE: [
                MessageHandler(filters.TEXT & ~filters.COMMAND, post_get_cross_price),
                CommandHandler("skip", post_get_cross_price),
            ],
            POST_TARGET: [
                CallbackQueryHandler(cb_post_target_default, pattern=r"^target_default$"),
                MessageHandler(filters.TEXT & ~filters.COMMAND, post_get_target),
            ],
            POST_PREVIEW: [
                CallbackQueryHandler(cb_post_publish, pattern=r"^post_publish$"),
                CallbackQueryHandler(cb_post_toggle_mode, pattern=r"^post_toggle_mode$"),
                CallbackQueryHandler(cb_post_abort, pattern=r"^post_abort$"),
            ],
        },
        fallbacks=[cancel_handler],
        per_message=False,
    )

    # ── Edit Channel conversation ────────────────────────────────────────────
    edit_channel_conv = ConversationHandler(
        entry_points=[CommandHandler("editchannel", cmd_editchannel)],
        states={
            EC_FIELD: [
                CallbackQueryHandler(cb_edit_select, pattern=r"^edit_select:"),
                CallbackQueryHandler(cb_edit_field, pattern=r"^edit_field:"),
                CallbackQueryHandler(cb_admin_channel_page, pattern=r"^adm_ch_page:edit_select:"),
                CallbackQueryHandler(cb_menu_noop, pattern=r"^menu_noop$"),
            ],
            EC_VALUE: [
                MessageHandler(
                    filters.PHOTO | filters.VIDEO | filters.ANIMATION | filters.Document.VIDEO,
                    ec_get_value,
                ),
                MessageHandler(filters.TEXT & ~filters.COMMAND, ec_get_value),
                CommandHandler("skip", ec_get_value),
            ],
        },
        fallbacks=[cancel_handler],
        per_message=False,
    )

    # ── Broadcast conversation ───────────────────────────────────────────────
    broadcast_conv = ConversationHandler(
        entry_points=[CommandHandler("broadcast", cmd_broadcast)],
        states={
            BC_MSG: [MessageHandler(filters.TEXT & ~filters.COMMAND, bc_send)],
        },
        fallbacks=[cancel_handler],
    )

    # ── Batch Add Links Queue conversation (/add_links) ──────────────────────
    add_links_conv = ConversationHandler(
        entry_points=[
            CommandHandler(["add_links", "addlinks"], cmd_add_links),
        ],
        states={
            ADD_LINKS_WAIT: [
                MessageHandler(
                    (filters.TEXT | filters.CAPTION) & ~filters.COMMAND,
                    add_links_receive,
                ),
            ],
        },
        fallbacks=[cancel_handler],
        allow_reentry=True,
    )

    # ── Check Links conversation ─────────────────────────────────────────────
    checklinks_conv = ConversationHandler(
        entry_points=[
            CommandHandler(["checklinks", "monitor"], cmd_checklinks),
        ],
        states={
            CHECKLINKS_WAIT: [
                MessageHandler(
                    (filters.TEXT | filters.CAPTION) & ~filters.COMMAND,
                    checklinks_receive_links,
                ),
            ],
        },
        fallbacks=[cancel_handler],
        allow_reentry=True,
    )

    # ── New / Unadded Links comparison conversation ──────────────────────────
    newlinks_conv = ConversationHandler(
        entry_points=[
            CommandHandler(
                ["newlinks", "comparelinks", "unadded", "missinglinks", "restlinks"],
                cmd_newlinks,
            ),
        ],
        states={
            NEWLINKS_WAIT: [
                MessageHandler(
                    (filters.TEXT | filters.CAPTION) & ~filters.COMMAND,
                    newlinks_receive_links,
                ),
            ],
        },
        fallbacks=[cancel_handler],
        allow_reentry=True,
    )

    # ── Register all handlers ────────────────────────────────────────────────
    app.add_handler(add_links_conv)
    app.add_handler(post_conv)
    app.add_handler(add_channel_conv)
    app.add_handler(edit_channel_conv)
    app.add_handler(broadcast_conv)
    app.add_handler(checklinks_conv)
    app.add_handler(newlinks_conv)

    # Zero-load action tracker: records username in DB for ANY user interaction (group=-10 runs first)
    app.add_handler(TypeHandler(Update, track_user_action_fast), group=-10)

    # Global real-time mandatory-channel gate (group=-5): blocks ALL private user actions if ANY mandatory channel is unjoined/left
    app.add_handler(TypeHandler(Update, enforce_mandatory_channels_gate), group=-5)

    # Real-time membership listener for mandatory channels + join request firewall
    app.add_handler(ChatMemberHandler(handle_mandatory_chat_member, ChatMemberHandler.CHAT_MEMBER))
    app.add_handler(ChatJoinRequestHandler(handle_chat_join_request))
    app.add_handler(ChatMemberHandler(handle_my_chat_member, ChatMemberHandler.MY_CHAT_MEMBER))

    # Basic user commands
    app.add_handler(CommandHandler("start",        cmd_start))
    app.add_handler(CommandHandler("menu",         cmd_menu))
    app.add_handler(CommandHandler("mypurchases",  cmd_mypurchases))
    app.add_handler(CommandHandler(["help", "instructions"], cmd_help))

    # Admin commands (including batch link queue & IST Day/Night auto-poster)
    app.add_handler(CommandHandler(["queue", "links", "listlinks"], cmd_queue))
    app.add_handler(CommandHandler(["postnow", "postnext"], cmd_postnow))
    app.add_handler(CommandHandler(["checkexpired", "checkqueue", "scanexpired"], cmd_checkexpired))
    app.add_handler(CommandHandler(["dellink", "removelink"], cmd_dellink))
    app.add_handler(CommandHandler("setinterval",    cmd_setinterval))
    app.add_handler(CommandHandler(["freshstart", "resettracking"], cmd_freshstart))
    app.add_handler(CommandHandler("mandatory",      cmd_mandatory))
    app.add_handler(CommandHandler("posts",          cmd_posts))
    app.add_handler(CommandHandler(["clearposts", "delposts"], cmd_clearposts))
    app.add_handler(CommandHandler(["delpost", "deletepost"], cmd_delpost))
    app.add_handler(CommandHandler("setmainchannel", cmd_setmainchannel))
    app.add_handler(CommandHandler("getid",          cmd_getid))
    app.add_handler(CommandHandler("setchatid",      cmd_setchatid))
    app.add_handler(MessageHandler(filters.FORWARDED & filters.ChatType.PRIVATE, handle_admin_forward))
    app.add_handler(CommandHandler("channels",       cmd_channels))
    app.add_handler(CommandHandler(["reactivate", "restore", "repost"], cmd_reactivate))
    app.add_handler(CommandHandler("delchannel",     cmd_delchannel))
    app.add_handler(CommandHandler("grantaccess",    cmd_grantaccess))
    app.add_handler(CommandHandler("stats",          cmd_stats))
    app.add_handler(CommandHandler("users",          cmd_users))
    app.add_handler(CommandHandler("ban",            cmd_ban))
    app.add_handler(CommandHandler("unban",          cmd_unban))

    # Inline button callbacks
    app.add_handler(CallbackQueryHandler(cb_queue_action, pattern=r"^queue_act:"))
    app.add_handler(CallbackQueryHandler(cb_freshstart, pattern=r"^freshstart:"))
    app.add_handler(CallbackQueryHandler(cb_check_subscription, pattern=r"^check_sub:"))
    app.add_handler(CallbackQueryHandler(cb_view_channel,  pattern=r"^view:"))
    app.add_handler(CallbackQueryHandler(cb_get_link,      pattern=r"^getlink:"))
    app.add_handler(CallbackQueryHandler(cb_buy_channel,   pattern=r"^buy:"))
    app.add_handler(CallbackQueryHandler(cb_del_channel,   pattern=r"^del_channel:"))
    app.add_handler(CallbackQueryHandler(cb_deactivate_and_delete_channel, pattern=r"^deactivate_del_ch:"))
    app.add_handler(CallbackQueryHandler(cb_deactivate_and_delete_queue_post, pattern=r"^deactivate_del_q:"))
    app.add_handler(CallbackQueryHandler(cb_recheck_channel, pattern=r"^recheck_ch:"))
    app.add_handler(CallbackQueryHandler(cb_reactivate_channel, pattern=r"^reactivate_(?:ch|text):"))
    app.add_handler(CallbackQueryHandler(cb_del_fwd_post,  pattern=r"^del_fwd_post:"))
    app.add_handler(CallbackQueryHandler(cb_link_chatid,   pattern=r"^link_cid:"))
    app.add_handler(CallbackQueryHandler(cb_back_menu,     pattern=r"^back_menu$"))
    app.add_handler(CallbackQueryHandler(cb_menu_sort,     pattern=r"^menu_sort:"))
    app.add_handler(CallbackQueryHandler(cb_menu_page,     pattern=r"^menu_page:"))
    app.add_handler(CallbackQueryHandler(cb_menu_noop,     pattern=r"^menu_noop$"))
    app.add_handler(CallbackQueryHandler(cb_mypurchases_page, pattern=r"^mypurch_page:"))
    app.add_handler(CallbackQueryHandler(cb_admin_channel_page, pattern=r"^adm_ch_page:del_channel:"))
    app.add_handler(CallbackQueryHandler(cb_guide_help,    pattern=r"^guide_help$"))

    logger.info("Bot is running…")
    app.run_polling(
        allowed_updates=Update.ALL_TYPES,
        drop_pending_updates=True,
        read_timeout=30,
        write_timeout=30,
        connect_timeout=20,
        pool_timeout=30,
    )


if __name__ == "__main__":
    try:
        loop = asyncio.get_running_loop()
    except RuntimeError:
        loop = asyncio.new_event_loop()
        asyncio.set_event_loop(loop)
    main()

