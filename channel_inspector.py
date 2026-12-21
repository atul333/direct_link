"""
channel_inspector.py — Automatic Telegram Channel Metadata Inspector.

Extracts:
  • Channel Name
  • Exact Videos count
  • Exact Photos count
  • Subscribers count (when available)
  • Liveness status (treats 18+/sensitive warnings as ACTIVE; flags expired/ToS-banned as DEAD)

Inspection strategy:
  1. Public channels (t.me/<username>): scrapes https://t.me/s/<username> counters first (instant, zero login).
  2. Private invite links (t.me/+... / joinchat/...) & hidden 18+ channels:
     Uses Telethon MTProto user session (TG_API_ID, TG_API_HASH, TG_STRING_SESSION in .env)
     to open/join the channel, read exact title + photos count + videos count via
     messages.Search(InputMessagesFilterPhotos / InputMessagesFilterVideo), and cleanly
     leave if joined solely for inspection (so the account never fills up its channel limit).
  3. Graceful web-preview + Bot API + existing DB fallback if Telethon is not configured yet.
"""

from __future__ import annotations

import asyncio
import html
import logging
import os
import re
import time
from typing import Any, Optional

import httpx

logger = logging.getLogger(__name__)

_TELETHON_LOCK = asyncio.Lock()
_TELETHON_CLIENT: Any = None
_TELETHON_INIT_FAILED: bool = False
_TELETHON_LAST_CALL_TS: float = 0.0
_MTPROTO_FLOOD_WAIT_UNTIL: float = 0.0


def get_mtproto_flood_wait_remaining() -> int:
    """Seconds remaining in an active Telethon MTProto FloodWait (0 if clear)."""
    rem = _MTPROTO_FLOOD_WAIT_UNTIL - time.time()
    return int(rem) + 1 if rem > 0 else 0


def _record_mtproto_flood_wait(seconds: int) -> int:
    global _MTPROTO_FLOOD_WAIT_UNTIL
    wait_s = max(10, int(seconds or 60))
    _MTPROTO_FLOOD_WAIT_UNTIL = max(_MTPROTO_FLOOD_WAIT_UNTIL, time.time() + wait_s + 5)
    return wait_s

_GENERIC_TITLES = {
    "not available",
    "unavailable",
    "join group chat on telegram",
    "telegram",
    "channel not found",
    "group not found",
}

_ADULT_REASONS = {"porno", "porn", "sensitive", "adult", "nsfw", "18+", "age"}


def normalize_telegram_link(link: str) -> tuple[str, bool, str]:
    """
    Normalize a Telegram channel link while preserving invite-hash case.
    Returns (clean_link, is_invite, public_slug).
    """
    clean = (link or "").strip()
    if not clean:
        return "", False, ""

    if clean.startswith("@"):
        clean = f"https://t.me/{clean.lstrip('@')}"
    elif not clean.startswith(("http://", "https://")):
        if clean.lower().startswith(("t.me/", "www.t.me/", "telegram.me/")):
            clean = f"https://t.me/{clean.split('/', 1)[1]}"
        else:
            clean = f"https://t.me/{clean.lstrip('@')}"
    else:
        clean = re.sub(
            r"^https?://(?:www\.)?(?:t\.me|telegram\.me)/",
            "https://t.me/",
            clean,
            flags=re.IGNORECASE,
        )

    # Normalize preview URLs like https://t.me/s/username -> https://t.me/username
    clean = re.sub(
        r"^https://t\.me/s/([A-Za-z0-9_]{4,})(?:[/?].*)?$",
        r"https://t.me/\1",
        clean,
        flags=re.IGNORECASE,
    )

    is_invite = "/+" in clean or "joinchat/" in clean.lower()
    public_slug = ""
    if not is_invite and "t.me/" in clean:
        tail = clean.split("t.me/", 1)[1].split("?", 1)[0].strip("/")
        first_seg = tail.split("/", 1)[0].strip()
        if (
            first_seg
            and not first_seg.startswith("+")
            and first_seg.lower() not in ("c", "s", "addlist", "joinchat", "proxy", "socks")
        ):
            public_slug = first_seg.lstrip("@")
            clean = f"https://t.me/{public_slug}"

    return clean, is_invite, public_slug


def extract_invite_hash(clean_link: str) -> str:
    if "/+" in clean_link:
        return clean_link.split("/+", 1)[1].split("?", 1)[0].strip("/")
    m = re.split(r"joinchat/", clean_link, maxsplit=1, flags=re.IGNORECASE)
    if len(m) == 2:
        return m[1].split("?", 1)[0].strip("/")
    return ""


def parse_counts_from_media_text(media_counts: str) -> tuple[str, str]:
    """Extract (photos_count, videos_count) strings from a stored media_counts string."""
    raw = (media_counts or "").strip()
    if not raw:
        return "", ""
    m_p = re.search(
        r"(\d[\d,\s.]*[kKmM]?)\s*(?:photos?|images?|pics?)\b"
        r"|\b(?:photos?|images?|pics?)\s*[:\-]?\s*(\d[\d,\s.]*[kKmM]?)",
        raw,
        re.IGNORECASE,
    )
    m_v = re.search(
        r"(\d[\d,\s.]*[kKmM]?)\s*(?:videos?|vids?)\b"
        r"|\b(?:videos?|vids?)\s*[:\-]?\s*(\d[\d,\s.]*[kKmM]?)",
        raw,
        re.IGNORECASE,
    )
    p_val = re.sub(r"[\s,]+", "", (m_p.group(1) or m_p.group(2) or "")) if m_p else ""
    v_val = re.sub(r"[\s,]+", "", (m_v.group(1) or m_v.group(2) or "")) if m_v else ""
    return p_val, v_val


def format_media_counts_summary(photos: str, videos: str) -> str:
    """Build standard media_counts string (e.g. '120 Photos • 450 Videos') for DB storage."""
    parts: list[str] = []
    if photos and photos.lower() not in ("n/a", "unknown", "-"):
        parts.append(f"{photos} Photos")
    if videos and videos.lower() not in ("n/a", "unknown", "-"):
        parts.append(f"{videos} Videos")
    return " • ".join(parts)


def format_count_display(val: str | int | None) -> str:
    """Format a count cleanly (e.g. 1483 -> '1,483', '1.2K' -> '1.2K', empty -> 'N/A')."""
    if val is None:
        return "N/A"
    s = str(val).strip()
    if not s:
        return "N/A"
    if s.isdigit():
        return f"{int(s):,}"
    return s


def is_telethon_configured() -> bool:
    api_id = os.getenv("TG_API_ID", "").strip()
    api_hash = os.getenv("TG_API_HASH", "").strip()
    str_session = os.getenv("TG_STRING_SESSION", "").strip()
    return bool(api_id.isdigit() and api_hash and str_session)


def is_telethon_media_count_enabled() -> bool:
    """
    By default Telethon runs in 100% READ-ONLY mode (`TELETHON_COUNT_MEDIA=false`):
    it uses `CheckChatInviteRequest` / `ResolveUsernameRequest` without ever joining
    or leaving channels, eliminating join FloodWaits and `t.me` web throttling.
    """
    return os.getenv("TELETHON_COUNT_MEDIA", "false").strip().lower() in (
        "1", "true", "yes", "on"
    )


def get_telethon_status_label() -> str:
    if not is_telethon_configured():
        return "web-fallback"
    if _TELETHON_INIT_FAILED:
        return "session-error (re-run generate_telethon_session.py)"
    mode = "count-media" if is_telethon_media_count_enabled() else "read-only"
    return f"ON ({mode})"


def _norm_html(raw: str) -> str:
    if not raw:
        return ""
    unescaped = html.unescape(raw)
    return re.sub(r"\s+", " ", re.sub(r"[\u2018\u2019`´]", "'", unescaped)).lower()


def _is_adult_notice(raw: str) -> bool:
    norm = _norm_html(raw)
    if not norm:
        return False
    phrases = (
        "may contain sensitive content",
        "sensitive content suitable only for adults",
        "suitable only for adults",
        "always show 18+ media",
        "spread pornographic content",
        "pornographic content",
        "contains adult content",
        "nsfw content",
    )
    if any(p in norm for p in phrases):
        return True
    return "18+" in norm and any(k in norm for k in ("sensitive", "adults", "view anyway", "media"))


def _detect_ban_reason(raw: str) -> str:
    norm = _norm_html(raw)
    if not norm:
        return ""
    if "violated telegram's terms of service" in norm or "violated telegram" in norm:
        return "Violated Telegram's Terms of Service"
    if "copyright infringement" in norm or "violated copyright" in norm:
        return "Blocked for copyright infringement"
    if "channel with username" in norm and "not found" in norm:
        return "Channel not found"
    if _is_adult_notice(raw):
        return ""
    if "this channel can't be displayed" in norm or "this channel cannot be displayed" in norm:
        return "Channel can't be displayed (Banned/Restricted)"
    return ""


async def _cookie_less_get(url: str) -> httpx.Response:
    async with httpx.AsyncClient(
        timeout=httpx.Timeout(15.0, connect=8.0),
        follow_redirects=True,
        headers={
            "User-Agent": (
                "Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
                "AppleWebKit/537.36 (KHTML, like Gecko) Chrome/126.0.0.0 Safari/537.36"
            ),
            "Accept-Language": "en-US,en;q=0.9",
        },
    ) as client:
        return await client.get(url)


async def _scrape_public_web_preview(public_slug: str) -> dict[str, Any]:
    """Scrape https://t.me/s/<slug> for Channel Name, Photos count, Videos count, and Subscribers."""
    result: dict[str, Any] = {
        "name": "",
        "photos": "",
        "videos": "",
        "subscribers": "",
        "ban_reason": "",
        "ok": False,
    }
    if not public_slug:
        return result

    try:
        resp = await _cookie_less_get(f"https://t.me/s/{public_slug}")
        if resp.status_code != 200:
            return result
        page = resp.text
        ban = _detect_ban_reason(page)
        if ban:
            result["ban_reason"] = ban
            return result

        # Title
        m_title = re.search(
            r'class=["\'][^"\']*\btgme_channel_info_header_title\b[^"\']*["\'][^>]*>(.*?)</div>',
            page,
            re.S,
        )
        if m_title:
            t_val = html.unescape(re.sub(r"<[^>]+>", "", m_title.group(1)).strip())
            if t_val and t_val.lower() not in _GENERIC_TITLES:
                result["name"] = t_val

        # Counters: subscribers, photos, videos, links
        for val_html, type_html in re.findall(
            r'tgme_channel_info_counter[^>]*>\s*'
            r'<span[^>]*counter_value[^>]*>(.*?)</span>\s*'
            r'<span[^>]*counter_type[^>]*>(.*?)</span>',
            page,
            re.S,
        ):
            c_val = html.unescape(re.sub(r"<[^>]+>", "", val_html).strip())
            c_type = html.unescape(re.sub(r"<[^>]+>", "", type_html).strip()).lower()
            if "video" in c_type:
                result["videos"] = c_val
            elif "photo" in c_type:
                result["photos"] = c_val
            elif "subscriber" in c_type or "member" in c_type:
                result["subscribers"] = c_val

        if result["name"] or result["videos"] or result["photos"]:
            result["ok"] = True
    except Exception as exc:
        logger.debug("[INSPECTOR] t.me/s/%s scrape error: %s", public_slug, exc)

    return result


async def _pace_telethon_call() -> None:
    """Gentle minimum spacing between consecutive MTProto calls inside _TELETHON_LOCK."""
    global _TELETHON_LAST_CALL_TS
    min_gap = float(os.getenv("TELETHON_MIN_GAP_SECONDS", "0.4"))
    now = time.monotonic()
    elapsed = now - _TELETHON_LAST_CALL_TS
    if _TELETHON_LAST_CALL_TS > 0 and elapsed < min_gap:
        await asyncio.sleep(min_gap - elapsed)
    _TELETHON_LAST_CALL_TS = time.monotonic()


async def _get_telethon_client():
    """Return the single shared authorized Telethon client singleton if configured in .env."""
    global _TELETHON_CLIENT, _TELETHON_INIT_FAILED
    if _TELETHON_INIT_FAILED or not is_telethon_configured():
        return None

    api_id = int(os.getenv("TG_API_ID", "0").strip())
    api_hash = os.getenv("TG_API_HASH", "").strip()
    str_session = os.getenv("TG_STRING_SESSION", "").strip()

    try:
        from telethon import TelegramClient
        from telethon.sessions import StringSession
    except ImportError:
        logger.warning("[INSPECTOR] telethon package not installed; skipping MTProto inspection.")
        _TELETHON_INIT_FAILED = True
        return None

    if _TELETHON_CLIENT is None:
        client = TelegramClient(StringSession(str_session), api_id, api_hash)
        try:
            await client.connect()
            if not await client.is_user_authorized():
                logger.warning("[INSPECTOR] TG_STRING_SESSION is not authorized; run generate_telethon_session.py.")
                await client.disconnect()
                _TELETHON_INIT_FAILED = True
                return None
            _TELETHON_CLIENT = client
            mode = "count-media" if is_telethon_media_count_enabled() else "read-only"
            logger.info("[INSPECTOR] Telethon MTProto user session connected (mode=%s, zero t.me web throttling).", mode)
        except Exception as exc:
            logger.warning("[INSPECTOR] Failed to connect Telethon MTProto session: %s", exc)
            try:
                await client.disconnect()
            except Exception:
                pass
            _TELETHON_INIT_FAILED = True
            return None

    if not _TELETHON_CLIENT.is_connected():
        await _TELETHON_CLIENT.connect()
    return _TELETHON_CLIENT


async def warmup_telethon_client() -> bool:
    """Connect and verify the shared Telethon MTProto client at bot startup."""
    if not is_telethon_configured():
        return False
    async with _TELETHON_LOCK:
        client = await _get_telethon_client()
        return client is not None


async def close_telethon_client() -> None:
    """Cleanly disconnect Telethon MTProto client on bot shutdown."""
    global _TELETHON_CLIENT
    if _TELETHON_CLIENT is not None:
        try:
            await _TELETHON_CLIENT.disconnect()
        except Exception:
            pass
        _TELETHON_CLIENT = None


async def _invalidate_telethon_session(reason: str) -> None:
    """Disconnect and disable a revoked/duplicated session safely."""
    global _TELETHON_CLIENT, _TELETHON_INIT_FAILED
    logger.error("[INSPECTOR] Telethon session error (%s) — re-run generate_telethon_session.py!", reason)
    _TELETHON_INIT_FAILED = True
    if _TELETHON_CLIENT is not None:
        try:
            await _TELETHON_CLIENT.disconnect()
        except Exception:
            pass
        _TELETHON_CLIENT = None


def _check_mtproto_restrictions(obj) -> tuple[Optional[str], bool]:
    """
    Inspect Telethon `restriction_reason` on a ChatInvite/Channel object.
    Returns `(hard_ban_msg_or_None, is_adult_sensitive_flag)`.
    Explicitly treats 18+/sensitive/pornographic flags as ACTIVE (not banned).
    """
    is_adult_flagged = False
    for target in (obj, getattr(obj, "chat", None)):
        if target is None:
            continue
        for rr in getattr(target, "restriction_reason", None) or []:
            r_platform = str(getattr(rr, "platform", "") or "").lower()
            r_reason = str(getattr(rr, "reason", "") or "").lower()
            r_text = str(getattr(rr, "text", "") or "").strip()
            ban = _detect_ban_reason(r_text)
            if ban:
                return ban, False
            if r_reason in _ADULT_REASONS or _is_adult_notice(r_text):
                is_adult_flagged = True
                continue
            if r_platform == "all" and r_reason in (
                "terms", "tos", "copyright", "law", "illegal", "spam", "violence"
            ):
                return f"Not available: {r_text or f'Restricted ({r_reason})'}", False
    return None, is_adult_flagged


async def check_link_via_telethon(
    clean_link: str,
    is_invite: bool,
    public_slug: str,
) -> Optional[tuple[bool, str]]:
    """
    Read-only MTProto liveness & title check using the single shared Telethon client.
    Never joins or leaves channels and never touches https://t.me web previews.
    Returns `(is_alive, detail_or_reason)` when Telethon answered definitively (including
    FloodWait transient rate-limit notices), or `None` only when Telethon is not configured
    or cannot resolve a non-channel entity.
    """
    if not is_telethon_configured():
        return None

    fw_rem = get_mtproto_flood_wait_remaining()
    if fw_rem > 0:
        return False, f"Telegram rate limit (MTProto FloodWait {fw_rem}s remaining — retry after cooldown)"

    async with _TELETHON_LOCK:
        fw_rem = get_mtproto_flood_wait_remaining()
        if fw_rem > 0:
            return False, f"Telegram rate limit (MTProto FloodWait {fw_rem}s remaining — retry after cooldown)"
        client = await _get_telethon_client()
        if client is None:
            return None

        try:
            from telethon.tl.functions.messages import CheckChatInviteRequest
            from telethon.tl.functions.contacts import ResolveUsernameRequest
            from telethon.errors import (
                InviteHashExpiredError,
                InviteHashInvalidError,
                ChannelPrivateError,
                ChannelInvalidError,
                UsernameInvalidError,
                UsernameNotOccupiedError,
                FloodWaitError,
                AuthKeyDuplicatedError,
                AuthKeyUnregisteredError,
                SessionRevokedError,
                UserDeactivatedBanError,
            )
        except Exception as exc:
            logger.debug("[MTPROTO CHECK] Import error: %s", exc)
            return None

        try:
            await _pace_telethon_call()
            if is_invite:
                inv_hash = extract_invite_hash(clean_link)
                if not inv_hash:
                    return False, "Invite link is expired, banned, or invalid"
                try:
                    res = await client(CheckChatInviteRequest(inv_hash))
                except (InviteHashExpiredError, InviteHashInvalidError, ChannelPrivateError, ChannelInvalidError):
                    return False, "Invite link is expired, banned, or invalid"
                ban_msg, is_adult_flagged = _check_mtproto_restrictions(res)
                if ban_msg:
                    return False, ban_msg
                title = str(
                    getattr(res, "title", None)
                    or getattr(getattr(res, "chat", None), "title", None)
                    or "Active"
                ).strip()
                count = getattr(res, "participants_count", None)
                if count:
                    return True, f"{title} ({count:,} subscribers)"
                if is_adult_flagged:
                    return True, f"{title} (18+ Sensitive Content)"
                return True, title
            elif public_slug:
                try:
                    res = await client(ResolveUsernameRequest(public_slug))
                except (UsernameInvalidError, UsernameNotOccupiedError, ChannelPrivateError, ChannelInvalidError):
                    return False, "Channel not found or banned"
                chats = getattr(res, "chats", None) or []
                if not chats:
                    return None
                ch_obj = chats[0]
                ban_msg, is_adult_flagged = _check_mtproto_restrictions(ch_obj)
                if ban_msg:
                    return False, ban_msg
                title = str(getattr(ch_obj, "title", None) or f"@{public_slug}").strip()
                count = getattr(ch_obj, "participants_count", None)
                if is_adult_flagged:
                    return True, f"{title} (18+ Sensitive Content)"
                if count:
                    return True, f"{title} ({count:,} subscribers)"
                return True, title
        except FloodWaitError as fw:
            wait_s = _record_mtproto_flood_wait(int(getattr(fw, "seconds", 60) or 60))
            logger.warning("[MTPROTO CHECK] Telethon FloodWait (%ds) checking %s", wait_s, clean_link)
            return False, f"Telegram rate limit (MTProto FloodWait {wait_s}s — retry shortly)"
        except (AuthKeyDuplicatedError, AuthKeyUnregisteredError, SessionRevokedError, UserDeactivatedBanError) as auth_exc:
            await _invalidate_telethon_session(str(auth_exc))
            return None
        except Exception as exc:
            logger.warning("[MTPROTO CHECK] Unexpected error for %s: %s", clean_link, exc)
            return None
    return None


async def _inspect_via_telethon(
    clean_link: str,
    is_invite: bool,
    public_slug: str,
) -> Optional[dict[str, Any]]:
    """
    Inspect a channel with the configured Telethon user session:
      - Default READ-ONLY mode (`TELETHON_COUNT_MEDIA=false`): calls only
        `CheckChatInviteRequest` / `ResolveUsernameRequest` to get exact Channel Name,
        subscribers, and active/expired/banned status — never joins or leaves any channel!
      - Optional full media-count mode (`TELETHON_COUNT_MEDIA=true`): temporarily joins
        private channels to count exact Photos/Videos, then leaves cleanly.
    """
    if not is_telethon_configured():
        return None

    fw_rem = get_mtproto_flood_wait_remaining()
    if fw_rem > 0:
        return {
            "is_alive": False,
            "status_reason": f"Telegram rate limit (MTProto FloodWait {fw_rem}s remaining — retry after cooldown)",
            "name": "",
            "videos": "",
            "photos": "",
            "subscribers": "",
            "source": "telethon_floodwait",
        }

    count_media = is_telethon_media_count_enabled()
    leave_after = os.getenv("TELETHON_LEAVE_AFTER_INSPECT", "true").strip().lower() not in (
        "0", "false", "no", "off"
    )

    async with _TELETHON_LOCK:
        fw_rem = get_mtproto_flood_wait_remaining()
        if fw_rem > 0:
            return {
                "is_alive": False,
                "status_reason": f"Telegram rate limit (MTProto FloodWait {fw_rem}s remaining — retry after cooldown)",
                "name": "",
                "videos": "",
                "photos": "",
                "subscribers": "",
                "source": "telethon_floodwait",
            }
        try:
            client = await _get_telethon_client()
            if client is None:
                return None

            from telethon.tl.functions.messages import (
                CheckChatInviteRequest,
                ImportChatInviteRequest,
                SearchRequest,
                DeleteChatUserRequest,
            )
            from telethon.tl.functions.contacts import ResolveUsernameRequest
            from telethon.tl.functions.channels import LeaveChannelRequest
            from telethon.tl.types import (
                ChatInviteAlready,
                ChatInvitePeek,
                InputMessagesFilterPhotos,
                InputMessagesFilterVideo,
                Channel as TLChannel,
            )
            from telethon.errors import (
                InviteHashExpiredError,
                InviteHashInvalidError,
                InviteRequestSentError,
                UserAlreadyParticipantError,
                ChannelPrivateError,
                ChannelInvalidError,
                UsernameInvalidError,
                UsernameNotOccupiedError,
                FloodWaitError,
                AuthKeyDuplicatedError,
                AuthKeyUnregisteredError,
                SessionRevokedError,
                UserDeactivatedBanError,
            )
        except Exception as exc:
            logger.debug("[INSPECTOR] Telethon setup error: %s", exc)
            return None

        async def _count_media(entity) -> tuple[int, int]:
            vid_res = await client(
                SearchRequest(
                    peer=entity,
                    q="",
                    filter=InputMessagesFilterVideo(),
                    min_date=None,
                    max_date=None,
                    offset_id=0,
                    add_offset=0,
                    limit=0,
                    max_id=0,
                    min_id=0,
                    hash=0,
                )
            )
            vid_count = getattr(vid_res, "count", None)
            if vid_count is None:
                vid_count = len(getattr(vid_res, "messages", []) or [])

            pho_res = await client(
                SearchRequest(
                    peer=entity,
                    q="",
                    filter=InputMessagesFilterPhotos(),
                    min_date=None,
                    max_date=None,
                    offset_id=0,
                    add_offset=0,
                    limit=0,
                    max_id=0,
                    min_id=0,
                    hash=0,
                )
            )
            pho_count = getattr(pho_res, "count", None)
            if pho_count is None:
                pho_count = len(getattr(pho_res, "messages", []) or [])

            return int(pho_count), int(vid_count)

        entity = None
        joined_temporarily = False
        title = ""
        subscribers = ""

        try:
            await _pace_telethon_call()
            if is_invite:
                inv_hash = extract_invite_hash(clean_link)
                if not inv_hash:
                    return None
                try:
                    inv = await client(CheckChatInviteRequest(inv_hash))
                except (InviteHashExpiredError, InviteHashInvalidError, ChannelPrivateError, ChannelInvalidError):
                    return {
                        "is_alive": False,
                        "status_reason": "Invite link is expired, banned, or invalid",
                        "name": "",
                        "videos": "",
                        "photos": "",
                        "subscribers": "",
                        "source": "telethon",
                    }

                ban, is_adult_flagged = _check_mtproto_restrictions(inv)
                if ban:
                    return {
                        "is_alive": False,
                        "status_reason": ban,
                        "name": "",
                        "videos": "",
                        "photos": "",
                        "subscribers": "",
                        "source": "telethon",
                    }

                title = str(getattr(inv, "title", None) or getattr(getattr(inv, "chat", None), "title", None) or "").strip()
                p_cnt = getattr(inv, "participants_count", None)
                if p_cnt:
                    subscribers = str(p_cnt)

                # Read-only mode (default): NEVER join/leave channels — return exact title & subscribers immediately!
                if not count_media:
                    status_lbl = (
                        f"{title} (18+ Sensitive Content)"
                        if (title and is_adult_flagged)
                        else (title or "Active")
                    )
                    logger.info(
                        "[INSPECTOR] Telethon read-only extracted '%s' (subs=%s) for %s",
                        title, subscribers or "n/a", clean_link,
                    )
                    return {
                        "is_alive": True,
                        "status_reason": status_lbl,
                        "name": title,
                        "videos": "",
                        "photos": "",
                        "subscribers": subscribers,
                        "source": "telethon_readonly",
                    }

                if isinstance(inv, (ChatInviteAlready, ChatInvitePeek)):
                    entity = inv.chat
                elif getattr(inv, "request_needed", False):
                    return {
                        "is_alive": True,
                        "status_reason": f"{title or 'Active'} (Join-request channel)",
                        "name": title,
                        "videos": "",
                        "photos": "",
                        "subscribers": subscribers,
                        "source": "telethon",
                    }
                else:
                    try:
                        updates = await client(ImportChatInviteRequest(inv_hash))
                        chats = getattr(updates, "chats", None) or []
                        if chats:
                            entity = chats[0]
                            joined_temporarily = True
                            if not title:
                                title = str(getattr(entity, "title", "") or "").strip()
                    except UserAlreadyParticipantError:
                        inv2 = await client(CheckChatInviteRequest(inv_hash))
                        entity = getattr(inv2, "chat", None)
                    except InviteRequestSentError:
                        return {
                            "is_alive": True,
                            "status_reason": f"{title or 'Active'} (Join request required)",
                            "name": title,
                            "videos": "",
                            "photos": "",
                            "subscribers": subscribers,
                            "source": "telethon",
                        }
                    except FloodWaitError as fw:
                        logger.warning("[INSPECTOR] Telethon FloodWait (%ds) joining %s", fw.seconds, clean_link)
                        return {
                            "is_alive": True,
                            "status_reason": title or "Active",
                            "name": title,
                            "videos": "",
                            "photos": "",
                            "subscribers": subscribers,
                            "source": "telethon_preview",
                        }
            elif public_slug:
                try:
                    res = await client(ResolveUsernameRequest(public_slug))
                except (UsernameInvalidError, UsernameNotOccupiedError, ChannelPrivateError, ChannelInvalidError, ValueError):
                    return {
                        "is_alive": False,
                        "status_reason": "Channel not found or banned",
                        "name": "",
                        "videos": "",
                        "photos": "",
                        "subscribers": "",
                        "source": "telethon",
                    }
                chats = getattr(res, "chats", None) or []
                if not chats:
                    return None
                entity = chats[0]
                ban, is_adult_flagged = _check_mtproto_restrictions(entity)
                if ban:
                    return {
                        "is_alive": False,
                        "status_reason": ban,
                        "name": "",
                        "videos": "",
                        "photos": "",
                        "subscribers": "",
                        "source": "telethon",
                    }
                title = str(getattr(entity, "title", "") or f"@{public_slug}").strip()
                p_cnt = getattr(entity, "participants_count", None)
                if p_cnt:
                    subscribers = str(p_cnt)

                if not count_media:
                    status_lbl = (
                        f"{title} (18+ Sensitive Content)"
                        if (title and is_adult_flagged)
                        else (title or "Active")
                    )
                    logger.info(
                        "[INSPECTOR] Telethon read-only resolved @%s -> '%s' (subs=%s)",
                        public_slug, title, subscribers or "n/a",
                    )
                    return {
                        "is_alive": True,
                        "status_reason": status_lbl,
                        "name": title,
                        "videos": "",
                        "photos": "",
                        "subscribers": subscribers,
                        "source": "telethon_readonly",
                    }

            photos_str = ""
            videos_str = ""
            if entity is not None and count_media:
                try:
                    pho_n, vid_n = await _count_media(entity)
                    photos_str = str(pho_n)
                    videos_str = str(vid_n)
                    logger.info(
                        "[INSPECTOR] Telethon extracted '%s': %s videos, %s photos",
                        title, videos_str, photos_str,
                    )
                except FloodWaitError as fw:
                    logger.warning("[INSPECTOR] Telethon FloodWait (%ds) counting media for %s", fw.seconds, clean_link)
                except Exception as count_exc:
                    logger.warning("[INSPECTOR] Telethon media count error for %s: %s", clean_link, count_exc)
                finally:
                    if joined_temporarily and leave_after:
                        try:
                            await asyncio.sleep(1.0)
                            if isinstance(entity, TLChannel):
                                await client(LeaveChannelRequest(entity))
                            else:
                                await client(DeleteChatUserRequest(entity.id, "me"))
                            logger.debug("[INSPECTOR] Left temporary channel '%s' cleanly.", title)
                        except Exception as leave_exc:
                            logger.debug("[INSPECTOR] Could not leave '%s': %s", title, leave_exc)

            return {
                "is_alive": True,
                "status_reason": title or "Active",
                "name": title,
                "videos": videos_str,
                "photos": photos_str,
                "subscribers": subscribers,
                "source": "telethon",
            }
        except FloodWaitError as fw:
            wait_s = _record_mtproto_flood_wait(int(getattr(fw, "seconds", 60) or 60))
            logger.warning("[INSPECTOR] Telethon FloodWait (%ds) inspecting %s", wait_s, clean_link)
            return {
                "is_alive": False,
                "status_reason": f"Telegram rate limit (MTProto FloodWait {wait_s}s — retry shortly)",
                "name": title,
                "videos": "",
                "photos": "",
                "subscribers": subscribers,
                "source": "telethon_floodwait",
            }
        except (AuthKeyDuplicatedError, AuthKeyUnregisteredError, SessionRevokedError, UserDeactivatedBanError) as auth_exc:
            await _invalidate_telethon_session(str(auth_exc))
            return None
        except Exception as exc:
            logger.warning("[INSPECTOR] Telethon inspection error for %s: %s", clean_link, exc)
            return None


async def fetch_channel_details(
    link: str,
    *,
    bot=None,
    alive_checker=None,
    existing_name: str = "",
    existing_media: str = "",
) -> dict[str, Any]:
    """
    Automatically inspect a Telegram channel link and return:
      {
        "clean_link": str,
        "is_alive": bool,
        "status_reason": str,
        "name": str,
        "videos": str,
        "photos": str,
        "subscribers": str,
        "media_counts": str,
        "source": str,
      }
    """
    clean_link, is_invite, public_slug = normalize_telegram_link(link)
    if not clean_link:
        return {
            "clean_link": "",
            "is_alive": False,
            "status_reason": "Empty channel link",
            "name": existing_name,
            "videos": "",
            "photos": "",
            "subscribers": "",
            "media_counts": existing_media,
            "source": "none",
        }

    ex_photos, ex_videos = parse_counts_from_media_text(existing_media)
    name = (existing_name or "").strip()
    videos = ""
    photos = ""
    subscribers = ""
    source = "web_preview"

    # 1. Telethon MTProto user session FIRST when configured — works natively for BOTH
    #    private `t.me/+...` invites AND public channels with ZERO `t.me` web throttling!
    if is_telethon_configured():
        tg_data = await _inspect_via_telethon(clean_link, is_invite, public_slug)
        if tg_data is not None:
            if not tg_data.get("is_alive"):
                return {
                    "clean_link": clean_link,
                    "is_alive": False,
                    "status_reason": tg_data.get("status_reason") or "Expired or banned",
                    "name": tg_data.get("name") or name,
                    "videos": "",
                    "photos": "",
                    "subscribers": "",
                    "media_counts": "",
                    "source": tg_data.get("source") or "telethon",
                }
            if tg_data.get("name"):
                name = tg_data["name"]
            if tg_data.get("videos") != "":
                videos = tg_data["videos"]
            if tg_data.get("photos") != "":
                photos = tg_data["photos"]
            if tg_data.get("subscribers"):
                subscribers = tg_data["subscribers"]
            source = tg_data.get("source") or "telethon"
            final_videos = videos if videos != "" else ex_videos
            final_photos = photos if photos != "" else ex_photos
            return {
                "clean_link": clean_link,
                "is_alive": True,
                "status_reason": tg_data.get("status_reason") or name or "Active",
                "name": name or (f"@{public_slug}" if public_slug else "VIP Channel"),
                "videos": final_videos,
                "photos": final_photos,
                "subscribers": subscribers,
                "media_counts": format_media_counts_summary(final_photos, final_videos),
                "source": source,
            }

    # 2. Public channel web preview (https://t.me/s/<slug>) — fallback when Telethon isn't configured
    if public_slug:
        web_data = await _scrape_public_web_preview(public_slug)
        if web_data.get("ban_reason"):
            return {
                "clean_link": clean_link,
                "is_alive": False,
                "status_reason": web_data["ban_reason"],
                "name": name,
                "videos": "",
                "photos": "",
                "subscribers": "",
                "media_counts": "",
                "source": "web_preview",
            }
        if web_data.get("name"):
            name = web_data["name"]
        if web_data.get("videos"):
            videos = web_data["videos"]
        if web_data.get("photos"):
            photos = web_data["photos"]
        if web_data.get("subscribers"):
            subscribers = web_data["subscribers"]

        if name and (videos or photos):
            return {
                "clean_link": clean_link,
                "is_alive": True,
                "status_reason": name,
                "name": name,
                "videos": videos or "0",
                "photos": photos or "0",
                "subscribers": subscribers,
                "media_counts": format_media_counts_summary(photos or "0", videos or "0"),
                "source": "web_preview",
            }

    # 3. Fallback: existing bot link-liveness check (t.me preview + embed + 18+ handling)
    is_alive = True
    status_reason = name or "Active"
    if alive_checker is not None:
        try:
            is_alive, detail = await alive_checker(clean_link, bot=bot)
            status_reason = detail
            if is_alive and detail:
                cleaned = re.sub(
                    r"\s*\((?:\d[\d\s,]*\s*(?:subscribers?|members?|online)[^)]*|18\+\s*Sensitive\s*Content|Active)\)\s*$",
                    "",
                    detail,
                    flags=re.I,
                ).strip()
                if cleaned and cleaned.lower() not in _GENERIC_TITLES and not cleaned.lower().startswith("active"):
                    name = name or cleaned
        except Exception as exc:
            logger.debug("[INSPECTOR] alive_checker fallback failed for %s: %s", clean_link, exc)

    # Reuse any previously saved counts from DB if available
    if not videos and ex_videos:
        videos = ex_videos
    if not photos and ex_photos:
        photos = ex_photos

    final_name = name or (f"@{public_slug}" if public_slug else "VIP Channel")
    return {
        "clean_link": clean_link,
        "is_alive": is_alive,
        "status_reason": status_reason,
        "name": final_name,
        "videos": videos,
        "photos": photos,
        "subscribers": subscribers,
        "media_counts": format_media_counts_summary(photos, videos),
        "source": source,
    }
