"""
database.py — SQLite database layer for Channel Link Provider Bot
"""

import sqlite3
import logging
import threading
import time
from datetime import datetime
from pathlib import Path
from typing import Optional

logger = logging.getLogger(__name__)


# ── Persistent Autocommit SQLite Connection Pool (Zero-Lock Contention) ──────
_WRITE_LOCK = threading.RLock()
_DB_CONNS: dict[str, "_SafeConnection"] = {}
_CENTRAL_INITIALISED: set[str] = set()


class _SafeConnection:
    """
    Thread-safe wrapper around a single autocommit (isolation_level=None) SQLite connection.
    - Eliminates cross-connection 'database is locked' errors inside the process
    - Never leaves an uncommitted transaction open
    - Retries automatically if an external process briefly locks the file
    - Ignores accidental .close() calls so the shared connection stays alive
    """

    def __init__(self, raw_conn: sqlite3.Connection) -> None:
        self._conn = raw_conn

    def execute(self, sql: str, parameters: tuple | list = ()) -> sqlite3.Cursor:
        for attempt in range(6):
            try:
                with _WRITE_LOCK:
                    return self._conn.execute(sql, parameters)
            except sqlite3.OperationalError as exc:
                if "locked" in str(exc).lower() and attempt < 5:
                    time.sleep(0.05 * (attempt + 1))
                    continue
                raise

    def cursor(self) -> "_SafeConnection":
        return self

    def commit(self) -> None:
        with _WRITE_LOCK:
            if self._conn.in_transaction:
                self._conn.commit()

    def close(self) -> None:
        # No-op: keep persistent connection alive
        pass

    @property
    def row_factory(self):
        return self._conn.row_factory

    @row_factory.setter
    def row_factory(self, val) -> None:
        self._conn.row_factory = val


def _create_safe_conn(db_path: str) -> _SafeConnection:
    raw = sqlite3.connect(
        db_path,
        timeout=30.0,
        isolation_level=None,  # Autocommit mode: never holds open transactions
        check_same_thread=False,
    )
    raw.row_factory = sqlite3.Row
    raw.execute("PRAGMA journal_mode=WAL")
    raw.execute("PRAGMA synchronous=NORMAL")
    raw.execute("PRAGMA busy_timeout=30000")
    raw.execute("PRAGMA cache_size=-32000")  # 32MB page cache
    raw.execute("PRAGMA foreign_keys=ON")
    raw.execute("PRAGMA temp_store=MEMORY")
    return _SafeConnection(raw)


def get_connection(db_path: str) -> _SafeConnection:
    """Return a thread-safe persistent autocommit SQLite connection per db_path."""
    with _WRITE_LOCK:
        conn = _DB_CONNS.get(db_path)
        if conn is not None:
            try:
                conn.execute("SELECT 1")
                return conn
            except Exception:
                _DB_CONNS.pop(db_path, None)

        conn = _create_safe_conn(db_path)
        _DB_CONNS[db_path] = conn
        return conn


def init_db(db_path: str) -> None:
    """Create all tables if they do not already exist."""
    conn = get_connection(db_path)
    cur = conn.cursor()

    # ── Users ─────────────────────────────────────────────────────────────────
    cur.execute("""
        CREATE TABLE IF NOT EXISTS users (
            user_id     INTEGER PRIMARY KEY,
            username    TEXT,
            first_name  TEXT,
            last_name   TEXT,
            joined_at   TEXT NOT NULL DEFAULT (datetime('now')),
            is_banned   INTEGER NOT NULL DEFAULT 0
        )
    """)

    # ── Channels ──────────────────────────────────────────────────────────────
    cur.execute("""
        CREATE TABLE IF NOT EXISTS channels (
            id           INTEGER PRIMARY KEY AUTOINCREMENT,
            name         TEXT NOT NULL,
            link         TEXT NOT NULL,
            price_inr    REAL NOT NULL,
            description  TEXT,
            is_active    INTEGER NOT NULL DEFAULT 1,
            created_at   TEXT NOT NULL DEFAULT (datetime('now')),
            created_by   INTEGER NOT NULL,
            chat_id      TEXT,
            media_counts TEXT
        )
    """)

    # Migrate existing channels table if chat_id, media_counts, shortener, or canonical channel_no columns are missing
    for ch_col in ("chat_id TEXT", "media_counts TEXT", "vplink_url TEXT", "arolink_url TEXT", "channel_no INTEGER"):
        try:
            cur.execute(f"ALTER TABLE channels ADD COLUMN {ch_col}")
        except sqlite3.OperationalError:
            pass

    # ── Payments ──────────────────────────────────────────────────────────────
    cur.execute("""
        CREATE TABLE IF NOT EXISTS payments (
            id                  INTEGER PRIMARY KEY AUTOINCREMENT,
            user_id             INTEGER NOT NULL,
            channel_id          INTEGER NOT NULL,
            razorpay_order_id   TEXT UNIQUE,
            razorpay_payment_id TEXT,
            amount_inr          REAL NOT NULL,
            status              TEXT NOT NULL DEFAULT 'pending',
            created_at          TEXT NOT NULL DEFAULT (datetime('now')),
            paid_at             TEXT,
            qr_message_chat_id  INTEGER,
            qr_message_id       INTEGER,
            FOREIGN KEY (user_id)    REFERENCES users(user_id),
            FOREIGN KEY (channel_id) REFERENCES channels(id)
        )
    """)

    # Migrate: add QR message tracking columns if missing
    for col in ("qr_message_chat_id INTEGER", "qr_message_id INTEGER"):
        try:
            cur.execute(f"ALTER TABLE payments ADD COLUMN {col}")
        except sqlite3.OperationalError:
            pass

    # ── User channel access ────────────────────────────────────────────────────
    cur.execute("""
        CREATE TABLE IF NOT EXISTS user_channel_access (
            user_id     INTEGER NOT NULL,
            channel_id  INTEGER NOT NULL,
            granted_at  TEXT NOT NULL DEFAULT (datetime('now')),
            PRIMARY KEY (user_id, channel_id),
            FOREIGN KEY (user_id)    REFERENCES users(user_id),
            FOREIGN KEY (channel_id) REFERENCES channels(id)
        )
    """)

    # ── Broadcast log ─────────────────────────────────────────────────────────
    cur.execute("""
        CREATE TABLE IF NOT EXISTS broadcasts (
            id           INTEGER PRIMARY KEY AUTOINCREMENT,
            admin_id     INTEGER NOT NULL,
            channel_id   INTEGER,
            message_text TEXT NOT NULL,
            sent_count   INTEGER DEFAULT 0,
            fail_count   INTEGER DEFAULT 0,
            created_at   TEXT NOT NULL DEFAULT (datetime('now'))
        )
    """)

    # ── Channel Broadcast Posts ───────────────────────────────────────────────
    cur.execute("""
        CREATE TABLE IF NOT EXISTS posts (
            id              INTEGER PRIMARY KEY AUTOINCREMENT,
            admin_id        INTEGER NOT NULL,
            channel_id      INTEGER NOT NULL,
            title           TEXT NOT NULL,
            caption         TEXT,
            photo_file_id   TEXT,
            price_inr       REAL NOT NULL,
            target_channel  TEXT NOT NULL,
            channel_msg_id  INTEGER,
            created_at      TEXT NOT NULL DEFAULT (datetime('now')),
            FOREIGN KEY (channel_id) REFERENCES channels(id)
        )
    """)

    # Migrate: add cross_price_inr column to posts if missing
    try:
        cur.execute("ALTER TABLE posts ADD COLUMN cross_price_inr REAL")
    except sqlite3.OperationalError:
        pass

    # ── Bot Settings ──────────────────────────────────────────────────────────
    cur.execute("""
        CREATE TABLE IF NOT EXISTS settings (
            key   TEXT PRIMARY KEY,
            value TEXT
        )
    """)

    # ── Batch Link Queue (Numbered #1, #2, #3... for Hourly Auto-Posting) ────
    cur.execute("""
        CREATE TABLE IF NOT EXISTS link_queue (
            id              INTEGER PRIMARY KEY AUTOINCREMENT,
            link            TEXT NOT NULL,
            norm_link       TEXT NOT NULL UNIQUE,
            channel_name    TEXT,
            videos_count    TEXT,
            photos_count    TEXT,
            subscribers     TEXT,
            vplink_url      TEXT,
            arolink_url     TEXT,
            status          TEXT NOT NULL DEFAULT 'pending',
            target_channel  TEXT,
            channel_msg_id  INTEGER,
            channel_id      INTEGER,
            error_note      TEXT,
            added_by        INTEGER NOT NULL DEFAULT 0,
            created_at      TEXT NOT NULL DEFAULT (datetime('now')),
            posted_at       TEXT
        )
    """)

    for q_col in ("channel_no INTEGER",):
        try:
            cur.execute(f"ALTER TABLE link_queue ADD COLUMN {q_col}")
        except sqlite3.OperationalError:
            pass

    # Ensure all existing usernames in the database have exactly one @ prefix
    try:
        cur.row_factory = sqlite3.Row
        users = cur.execute("SELECT user_id, username FROM users WHERE username IS NOT NULL AND username != '' AND username NOT LIKE '@%'").fetchall()
        for u in users:
            clean_name = str(u["username"]).strip().lstrip("@")
            if clean_name:
                cur.execute("UPDATE users SET username = ? WHERE user_id = ?", (f"@{clean_name}", u["user_id"]))
    except Exception:
        pass

    # --- Performance indexes ---------------------------------------------------
    cur.execute("CREATE INDEX IF NOT EXISTS idx_payments_order ON payments(razorpay_order_id)")
    cur.execute("CREATE INDEX IF NOT EXISTS idx_payments_user ON payments(user_id, status)")
    cur.execute("CREATE INDEX IF NOT EXISTS idx_payments_status_created ON payments(status, created_at)")
    cur.execute("CREATE INDEX IF NOT EXISTS idx_access_user_channel ON user_channel_access(user_id, channel_id)")
    cur.execute("CREATE INDEX IF NOT EXISTS idx_posts_channel ON posts(channel_id)")
    cur.execute("CREATE INDEX IF NOT EXISTS idx_channels_active ON channels(is_active)")
    cur.execute("CREATE UNIQUE INDEX IF NOT EXISTS idx_channels_channel_no ON channels(channel_no) WHERE channel_no IS NOT NULL")
    cur.execute("CREATE INDEX IF NOT EXISTS idx_link_queue_status ON link_queue(status, id)")
    cur.execute("CREATE INDEX IF NOT EXISTS idx_link_queue_channel_no ON link_queue(channel_no)")

    conn.commit()
    reconcile_channel_numbers(db_path)
    logger.info("Database initialised at %s", db_path)


# ── User helpers ───────────────────────────────────────────────────────────────

def format_username(username: Optional[str]) -> str:
    """Ensure username is stored with exactly one @ prefix (e.g. @john_doe)."""
    if not username:
        return ""
    clean = str(username).strip().lstrip("@")
    if not clean:
        return ""
    return f"@{clean}"


def upsert_user(db_path: str, user_id: int, username: str,
                first_name: str, last_name: str) -> None:
    conn = get_connection(db_path)
    uname = format_username(username)
    with _WRITE_LOCK:
        conn.execute("""
            INSERT INTO users (user_id, username, first_name, last_name)
            VALUES (?, ?, ?, ?)
            ON CONFLICT(user_id) DO UPDATE SET
                username   = excluded.username,
                first_name = excluded.first_name,
                last_name  = excluded.last_name
        """, (user_id, uname, first_name, last_name))
        conn.commit()


def upsert_central_user(shared_db_path: str, user_id: int, username: str, first_name: str) -> None:
    """Safely upsert user into central shared DB using per-thread persistent connection."""
    if not shared_db_path:
        return
    try:
        conn = get_connection(shared_db_path)
        if shared_db_path not in _CENTRAL_INITIALISED:
            with _WRITE_LOCK:
                conn.execute("""
                    CREATE TABLE IF NOT EXISTS shared_users (
                        user_id     INTEGER PRIMARY KEY,
                        username    TEXT,
                        first_name  TEXT,
                        updated_at  TEXT NOT NULL DEFAULT (datetime('now'))
                    )
                """)
                conn.commit()
            _CENTRAL_INITIALISED.add(shared_db_path)

        uname = format_username(username)
        with _WRITE_LOCK:
            conn.execute("""
                INSERT INTO shared_users (user_id, username, first_name, updated_at)
                VALUES (?, ?, ?, datetime('now'))
                ON CONFLICT(user_id) DO UPDATE SET
                    username   = excluded.username,
                    first_name = excluded.first_name,
                    updated_at = excluded.updated_at
            """, (user_id, uname, first_name))
            conn.commit()
    except Exception as e:
        logger.debug("Could not upsert central user: %s", e)


def get_all_users(db_path: str) -> list:
    conn = get_connection(db_path)
    rows = conn.execute(
        "SELECT user_id FROM users WHERE is_banned = 0"
    ).fetchall()
    return [r["user_id"] for r in rows]


def get_user_count(db_path: str) -> int:
    conn = get_connection(db_path)
    count = conn.execute("SELECT COUNT(*) FROM users WHERE is_banned = 0").fetchone()[0]
    return count


def ban_user(db_path: str, user_id: int) -> None:
    conn = get_connection(db_path)
    with _WRITE_LOCK:
        conn.execute("UPDATE users SET is_banned = 1 WHERE user_id = ?", (user_id,))
        conn.commit()


def unban_user(db_path: str, user_id: int) -> None:
    conn = get_connection(db_path)
    with _WRITE_LOCK:
        conn.execute("UPDATE users SET is_banned = 0 WHERE user_id = ?", (user_id,))
        conn.commit()


def get_user(db_path: str, user_id: int) -> Optional[sqlite3.Row]:
    conn = get_connection(db_path)
    row = conn.execute(
        "SELECT * FROM users WHERE user_id = ?", (user_id,)
    ).fetchone()
    return row


def is_user_banned(db_path: str, user_id: int) -> bool:
    conn = get_connection(db_path)
    row = conn.execute(
        "SELECT is_banned FROM users WHERE user_id = ?", (int(user_id),)
    ).fetchone()
    return bool(row and row["is_banned"])


# ── Channel helpers ────────────────────────────────────────────────────────────

def _get_used_channel_numbers(conn) -> set[int]:
    rows = conn.execute("SELECT channel_no FROM channels WHERE channel_no IS NOT NULL").fetchall()
    used: set[int] = set()
    for r in rows:
        try:
            used.add(int(r["channel_no"]))
        except (TypeError, ValueError):
            pass
    return used


def _allocate_next_channel_no_unlocked(conn) -> int:
    """Allocate the next monotonic unique `channel_no` (caller holds _WRITE_LOCK)."""
    used = _get_used_channel_numbers(conn)
    row = conn.execute("SELECT value FROM settings WHERE key = 'next_channel_no'").fetchone()
    try:
        cand = max(1, int(str(row["value"]).strip())) if (row and row["value"] is not None) else 1
    except (TypeError, ValueError):
        cand = 1
    while cand in used:
        cand += 1
    conn.execute(
        """
        INSERT INTO settings (key, value) VALUES ('next_channel_no', ?)
        ON CONFLICT(key) DO UPDATE SET value = excluded.value
        """,
        (str(cand + 1),),
    )
    return cand


def preview_next_channel_no(db_path: str) -> int:
    """Return the next `channel_no` that will be assigned to a newly added/posted channel."""
    conn = get_connection(db_path)
    used = _get_used_channel_numbers(conn)
    row = conn.execute("SELECT value FROM settings WHERE key = 'next_channel_no'").fetchone()
    try:
        cand = max(1, int(str(row["value"]).strip())) if (row and row["value"] is not None) else 1
    except (TypeError, ValueError):
        cand = 1
    while cand in used:
        cand += 1
    return cand


def allocate_next_channel_no(db_path: str) -> int:
    conn = get_connection(db_path)
    with _WRITE_LOCK:
        val = _allocate_next_channel_no_unlocked(conn)
        conn.commit()
    return val


def ensure_channel_number(db_path: str, channel_id: int) -> int:
    """Ensure channel `channel_id` has a canonical non-null `channel_no` and return it."""
    conn = get_connection(db_path)
    with _WRITE_LOCK:
        row = conn.execute("SELECT id, channel_no FROM channels WHERE id = ?", (int(channel_id),)).fetchone()
        if not row:
            return int(channel_id)
        if row["channel_no"] is not None:
            return int(row["channel_no"])
        ch_no = _allocate_next_channel_no_unlocked(conn)
        conn.execute("UPDATE channels SET channel_no = ? WHERE id = ?", (ch_no, int(channel_id)))
        conn.execute(
            "UPDATE link_queue SET channel_no = ? WHERE channel_id = ? AND channel_no IS NULL",
            (ch_no, int(channel_id)),
        )
        conn.commit()
        return ch_no


def reconcile_channel_numbers(db_path: str) -> None:
    """
    Synchronize canonical `channel_no` across `channels` and posted `link_queue` rows so
    Main Channel Posts and inside-bot views (/menu, unlock card, /editchannel, /channels,
    /posts, /checkexpired) ALWAYS show the exact same `#` tag.
    """
    conn = get_connection(db_path)
    with _WRITE_LOCK:
        channels = conn.execute(
            "SELECT id, link, is_active, channel_no FROM channels ORDER BY id ASC"
        ).fetchall()
        if not channels:
            existing_next = conn.execute("SELECT value FROM settings WHERE key = 'next_channel_no'").fetchone()
            if not existing_next:
                conn.execute(
                    "INSERT INTO settings (key, value) VALUES ('next_channel_no', '1')"
                )
                conn.commit()
            return

        ch_by_id = {int(c["id"]): dict(c) for c in channels}
        ch_by_norm: dict[str, int] = {}
        used_nos: set[int] = set()
        for c in channels:
            cid = int(c["id"])
            if c["channel_no"] is not None:
                used_nos.add(int(c["channel_no"]))
            norm = _normalize_queue_key(str(c["link"] or ""))
            if norm:
                prev_cid = ch_by_norm.get(norm)
                if prev_cid is None or (c["is_active"] and not ch_by_id[prev_cid]["is_active"]):
                    ch_by_norm[norm] = cid

        posted_q = conn.execute(
            "SELECT id, link, norm_link, channel_id, channel_no FROM link_queue WHERE status = 'posted' ORDER BY id ASC"
        ).fetchall()
        posted_cids: set[int] = set()

        # 1. Align posted link_queue items with their channel so live posts match the bot # tag
        for qr in posted_q:
            qid = int(qr["id"])
            cid = int(qr["channel_id"]) if qr["channel_id"] else None
            if cid not in ch_by_id:
                norm = str(qr["norm_link"] or _normalize_queue_key(str(qr["link"] or "")))
                cid = ch_by_norm.get(norm)
                if cid:
                    conn.execute("UPDATE link_queue SET channel_id = ? WHERE id = ?", (cid, qid))
            if not cid or cid not in ch_by_id:
                continue
            posted_cids.add(cid)
            ch = ch_by_id[cid]
            if ch["channel_no"] is None:
                desired = int(qr["channel_no"]) if qr["channel_no"] is not None else qid
                # If an old inactive non-posted channel happens to hold `desired`, yield it
                if desired in used_nos:
                    holder = next(
                        (
                            h for h in ch_by_id.values()
                            if h["channel_no"] == desired and not h["is_active"] and h["id"] not in posted_cids
                        ),
                        None,
                    )
                    if holder:
                        conn.execute("UPDATE channels SET channel_no = NULL WHERE id = ?", (holder["id"],))
                        holder["channel_no"] = None
                        used_nos.discard(desired)
                if desired in used_nos:
                    desired = (max(used_nos) + 1) if used_nos else 1
                conn.execute("UPDATE channels SET channel_no = ? WHERE id = ?", (desired, cid))
                ch["channel_no"] = desired
                used_nos.add(desired)

            if qr["channel_no"] != ch["channel_no"]:
                conn.execute("UPDATE link_queue SET channel_no = ? WHERE id = ?", (ch["channel_no"], qid))

        # 2. Number any remaining ACTIVE channels (unnumbered legacy inactive rows keep NULL until reactivated)
        for cid in sorted(ch_by_id):
            ch = ch_by_id[cid]
            if not ch["is_active"] or ch["channel_no"] is not None:
                continue
            desired = cid if cid not in used_nos else ((max(used_nos) + 1) if used_nos else 1)
            conn.execute("UPDATE channels SET channel_no = ? WHERE id = ?", (desired, cid))
            ch["channel_no"] = desired
            used_nos.add(desired)

        # 3. Sync channel_no onto any other linked queue entries
        conn.execute(
            """
            UPDATE link_queue
            SET channel_no = (
                SELECT c.channel_no FROM channels c WHERE c.id = link_queue.channel_id
            )
            WHERE channel_id IS NOT NULL
              AND EXISTS (
                  SELECT 1 FROM channels c
                  WHERE c.id = link_queue.channel_id
                    AND c.channel_no IS NOT NULL
                    AND (link_queue.channel_no IS NULL OR link_queue.channel_no != c.channel_no)
              )
            """
        )

        # 4. Advance monotonic `next_channel_no` past contiguous/posted tags
        next_row = conn.execute("SELECT value FROM settings WHERE key = 'next_channel_no'").fetchone()
        try:
            cur_next = int(str(next_row["value"]).strip()) if (next_row and next_row["value"] is not None) else 1
        except (TypeError, ValueError):
            cur_next = 1

        max_posted_no = 0
        for cid in posted_cids:
            val = ch_by_id[cid].get("channel_no")
            if val:
                max_posted_no = max(max_posted_no, int(val))
        contig = 1
        while contig in used_nos:
            contig += 1
        target_next = max(cur_next, contig, max_posted_no + 1, 1)
        while target_next in used_nos:
            target_next += 1
        conn.execute(
            """
            INSERT INTO settings (key, value) VALUES ('next_channel_no', ?)
            ON CONFLICT(key) DO UPDATE SET value = excluded.value
            """,
            (str(target_next),),
        )
        conn.commit()


def reset_channel_tracking_from_scratch(db_path: str) -> dict:
    """
    Reset channels, link_queue, posts, and access records so channel & post numbering
    restarts cleanly from #1 (while keeping users, ban list, and bot configuration).
    """
    conn = get_connection(db_path)
    with _WRITE_LOCK:
        old_counts = {
            "channels": conn.execute("SELECT COUNT(*) FROM channels").fetchone()[0],
            "link_queue": conn.execute("SELECT COUNT(*) FROM link_queue").fetchone()[0],
            "posts": conn.execute("SELECT COUNT(*) FROM posts").fetchone()[0],
        }
        try:
            conn.execute("PRAGMA foreign_keys = OFF")
            conn.execute("DELETE FROM posts")
            conn.execute("DELETE FROM user_channel_access")
            conn.execute("DELETE FROM link_queue")
            conn.execute("DELETE FROM channels")
            try:
                conn.execute(
                    "DELETE FROM sqlite_sequence WHERE name IN ('channels', 'link_queue', 'posts')"
                )
            except sqlite3.OperationalError:
                pass
            conn.execute(
                """
                INSERT INTO settings (key, value) VALUES ('next_channel_no', '1')
                ON CONFLICT(key) DO UPDATE SET value = '1'
                """
            )
            conn.execute(
                """
                INSERT INTO settings (key, value) VALUES ('last_queue_post_ts', '0')
                ON CONFLICT(key) DO UPDATE SET value = '0'
                """
            )
            conn.commit()
        finally:
            conn.execute("PRAGMA foreign_keys = ON")
    return old_counts


def add_channel(db_path: str, name: str, link: str,
                price_inr: float, description: str, admin_id: int,
                chat_id: Optional[str] = None,
                media_counts: Optional[str] = None,
                channel_no: Optional[int] = None) -> int:
    conn = get_connection(db_path)
    with _WRITE_LOCK:
        assigned_no = int(channel_no) if channel_no is not None else _allocate_next_channel_no_unlocked(conn)
        cur = conn.execute("""
            INSERT INTO channels (name, link, price_inr, description, created_by, chat_id, media_counts, channel_no)
            VALUES (?, ?, ?, ?, ?, ?, ?, ?)
        """, (name, link, price_inr, description, admin_id, chat_id, media_counts, assigned_no))
        channel_id = cur.lastrowid
        conn.commit()
    return channel_id


def update_channel(db_path: str, channel_id: int, **kwargs) -> bool:
    allowed = {
        "name", "link", "price_inr", "description", "is_active",
        "chat_id", "media_counts", "vplink_url", "arolink_url", "channel_no",
    }
    updates = {k: v for k, v in kwargs.items() if k in allowed}
    if not updates:
        return False
    setters = ", ".join(f"{k} = ?" for k in updates)
    conn = get_connection(db_path)
    with _WRITE_LOCK:
        conn.execute(
            f"UPDATE channels SET {setters} WHERE id = ?",
            (*updates.values(), channel_id)
        )
        conn.commit()
    return True


def get_channel_by_number(db_path: str, channel_no: int) -> Optional[sqlite3.Row]:
    """Find a channel by its canonical display `channel_no`, preferring active rows."""
    conn = get_connection(db_path)
    return conn.execute(
        "SELECT * FROM channels WHERE channel_no = ? ORDER BY is_active DESC, id DESC LIMIT 1",
        (int(channel_no),),
    ).fetchone()


def get_channel_by_chat_id(db_path: str, chat_id: str | int) -> Optional[sqlite3.Row]:
    conn = get_connection(db_path)
    cid_str = str(chat_id).strip()
    # Normalize with or without -100 prefix for channel IDs
    variations = [cid_str]
    if cid_str.startswith("-100"):
        variations.append(cid_str[4:])
    elif cid_str.startswith("-"):
        variations.append(cid_str[1:])
    else:
        variations.append(f"-100{cid_str}")

    placeholders = ",".join("?" for _ in variations)
    row = conn.execute(
        f"SELECT * FROM channels WHERE chat_id IN ({placeholders}) AND is_active = 1 LIMIT 1",
        variations,
    ).fetchone()
    return row


def get_channel(db_path: str, channel_id: int) -> Optional[sqlite3.Row]:
    conn = get_connection(db_path)
    row = conn.execute(
        "SELECT * FROM channels WHERE id = ?", (channel_id,)
    ).fetchone()
    return row


def get_channel_by_link(db_path: str, link: str) -> Optional[sqlite3.Row]:
    """Find an existing channel by its invite/public link (exact or canonical normalized key)."""
    if not link or not link.strip():
        return None
    clean = link.strip()
    norm = _normalize_queue_key(clean)
    conn = get_connection(db_path)
    row = conn.execute(
        "SELECT * FROM channels WHERE link = ? ORDER BY is_active DESC, id DESC LIMIT 1",
        (clean,),
    ).fetchone()
    if row:
        return row
    candidates = conn.execute(
        "SELECT * FROM channels ORDER BY is_active DESC, id DESC"
    ).fetchall()
    for ch in candidates:
        if _normalize_queue_key(str(ch["link"] or "")) == norm:
            return ch
    return None


def get_active_channels(db_path: str) -> list:
    conn = get_connection(db_path)
    rows = conn.execute(
        "SELECT * FROM channels WHERE is_active = 1 ORDER BY COALESCE(channel_no, id) ASC, id ASC"
    ).fetchall()
    return rows


def get_monitorable_channels(db_path: str) -> list:
    """
    Return only currently ACTIVE channels (is_active = 1) for the 10-minute link monitor.
    Already-deactivated channels (is_active = 0) are never scanned or alerted again.
    """
    return get_active_channels(db_path)


def get_all_channels(db_path: str) -> list:
    conn = get_connection(db_path)
    rows = conn.execute("SELECT * FROM channels ORDER BY id").fetchall()
    return rows


def delete_channel(db_path: str, channel_id: int) -> None:
    conn = get_connection(db_path)
    with _WRITE_LOCK:
        conn.execute("UPDATE channels SET is_active = 0 WHERE id = ?", (channel_id,))
        conn.commit()


# ── Payment helpers ────────────────────────────────────────────────────────────

def create_payment(db_path: str, user_id: int, channel_id: int,
                   razorpay_order_id: str, amount_inr: float) -> int:
    conn = get_connection(db_path)
    with _WRITE_LOCK:
        cur = conn.execute("""
            INSERT INTO payments (user_id, channel_id, razorpay_order_id, amount_inr)
            VALUES (?, ?, ?, ?)
        """, (user_id, channel_id, razorpay_order_id, amount_inr))
        payment_id = cur.lastrowid
        conn.commit()
    return payment_id


def store_qr_message_id(db_path: str, order_id: str, chat_id: int, message_id: int) -> None:
    """Persist the QR payment message location so it can be deleted after payment."""
    conn = get_connection(db_path)
    with _WRITE_LOCK:
        conn.execute("""
            UPDATE payments
            SET qr_message_chat_id = ?, qr_message_id = ?
            WHERE razorpay_order_id = ?
        """, (chat_id, message_id, order_id))
        conn.commit()


def get_qr_message_info(db_path: str, order_id: str) -> Optional[dict]:
    """Return {chat_id, message_id} for the QR message, or None."""
    conn = get_connection(db_path)
    row = conn.execute("""
        SELECT qr_message_chat_id, qr_message_id
        FROM payments
        WHERE razorpay_order_id = ?
          AND qr_message_id IS NOT NULL
        ORDER BY id DESC LIMIT 1
    """, (order_id,)).fetchone()
    if row and row["qr_message_id"]:
        return {"chat_id": row["qr_message_chat_id"], "message_id": row["qr_message_id"]}
    return None


def get_latest_qr_message_for_user(db_path: str, user_id: int) -> Optional[dict]:
    """Return {chat_id, message_id} for the latest QR message of a user."""
    conn = get_connection(db_path)
    row = conn.execute("""
        SELECT qr_message_chat_id, qr_message_id
        FROM payments
        WHERE user_id = ?
          AND qr_message_id IS NOT NULL
        ORDER BY id DESC LIMIT 1
    """, (user_id,)).fetchone()
    if row and row["qr_message_id"]:
        return {"chat_id": row["qr_message_chat_id"], "message_id": row["qr_message_id"]}
    return None


def get_payment_by_order(db_path: str, order_id: str) -> Optional[sqlite3.Row]:
    conn = get_connection(db_path)
    row = conn.execute(
        "SELECT * FROM payments WHERE razorpay_order_id = ?", (order_id,)
    ).fetchone()
    return row


def find_payment(db_path: str, identifier: str) -> Optional[sqlite3.Row]:
    """Search for payment record by order_id, invoice_payload, or Star charge ID."""
    raw_id = (identifier or "").strip()
    clean_id = raw_id.replace("CLP5000-", "").strip()
    if clean_id.startswith("stars:"):
        clean_id = clean_id[len("stars:"):].strip()
    conn = get_connection(db_path)
    row = conn.execute("""
        SELECT * FROM payments 
        WHERE razorpay_order_id = ? 
           OR razorpay_payment_id = ?
           OR razorpay_order_id = ?
           OR razorpay_payment_id = ?
        ORDER BY created_at DESC LIMIT 1
    """, (clean_id, clean_id, raw_id, raw_id)).fetchone()
    return row


def get_pending_payment(db_path: str, user_id: int, channel_id: int) -> Optional[sqlite3.Row]:
    conn = get_connection(db_path)
    row = conn.execute("""
        SELECT * FROM payments
        WHERE user_id = ? AND channel_id = ? AND status = 'pending'
        ORDER BY created_at DESC LIMIT 1
    """, (user_id, channel_id)).fetchone()
    return row


def get_all_pending_payments(
    db_path: str,
    hours: Optional[int] = None,
    minutes: Optional[int] = None,
    min_age_minutes: int = 0,
    limit: int = 30,
) -> list:
    """Fetch recent pending payments to poll Razorpay without scanning hundreds of stale rows."""
    conn = get_connection(db_path)
    if minutes is not None:
        max_age_expr = f"-{int(minutes)} minutes"
    else:
        h = int(hours) if hours is not None else 1
        max_age_expr = f"-{h} hours"

    if min_age_minutes > 0:
        min_age_expr = f"-{int(min_age_minutes)} minutes"
        rows = conn.execute("""
            SELECT * FROM payments
            WHERE status = 'pending'
              AND created_at >= datetime('now', ?)
              AND created_at < datetime('now', ?)
            ORDER BY created_at DESC
            LIMIT ?
        """, (max_age_expr, min_age_expr, int(limit))).fetchall()
    else:
        rows = conn.execute("""
            SELECT * FROM payments
            WHERE status = 'pending'
              AND created_at >= datetime('now', ?)
            ORDER BY created_at DESC
            LIMIT ?
        """, (max_age_expr, int(limit))).fetchall()
    return rows


def expire_old_pending_payments(db_path: str, hours: int = 2) -> int:
    """Mark abandoned pending QR orders older than `hours` as expired so poller stays fast."""
    conn = get_connection(db_path)
    with _WRITE_LOCK:
        cur = conn.execute("""
            UPDATE payments
            SET status = 'expired'
            WHERE status = 'pending'
              AND created_at < datetime('now', ?)
        """, (f"-{int(hours)} hours",))
        count = cur.rowcount
        if count > 0:
            conn.commit()
    return count


def confirm_payment(db_path: str, order_id: str, razorpay_payment_id: str) -> Optional[int]:
    """Mark payment as paid. Returns channel_id on success."""
    conn = get_connection(db_path)
    row = conn.execute(
        "SELECT * FROM payments WHERE razorpay_order_id = ?", (order_id,)
    ).fetchone()
    if not row:
        return None
    with _WRITE_LOCK:
        conn.execute("""
            UPDATE payments
            SET status = 'paid', razorpay_payment_id = ?, paid_at = datetime('now')
            WHERE razorpay_order_id = ?
        """, (razorpay_payment_id, order_id))
        # Grant access
        conn.execute("""
            INSERT OR IGNORE INTO user_channel_access (user_id, channel_id)
            VALUES (?, ?)
        """, (row["user_id"], row["channel_id"]))
        conn.commit()
    return row["channel_id"]


def grant_free_access(db_path: str, user_id: int, channel_id: int) -> None:
    conn = get_connection(db_path)
    with _WRITE_LOCK:
        conn.execute("""
            INSERT OR IGNORE INTO user_channel_access (user_id, channel_id)
            VALUES (?, ?)
        """, (user_id, channel_id))
        conn.commit()


def has_access(db_path: str, user_id: int, channel_id: int) -> bool:
    conn = get_connection(db_path)
    row = conn.execute("""
        SELECT 1 FROM user_channel_access
        WHERE user_id = ?
          AND (
              channel_id = ?
              OR channel_id IN (
                  SELECT c2.id FROM channels c1
                  JOIN channels c2 ON c1.link = c2.link
                  WHERE c1.id = ? AND c1.link IS NOT NULL AND c1.link != ''
              )
          )
        LIMIT 1
    """, (user_id, channel_id, channel_id)).fetchone()
    return row is not None


def get_user_purchases(db_path: str, user_id: int) -> list:
    conn = get_connection(db_path)
    rows = conn.execute("""
        SELECT c.id, c.name, c.link, c.price_inr, uca.granted_at
        FROM user_channel_access uca
        JOIN channels c ON c.id = uca.channel_id
        WHERE uca.user_id = ?
        ORDER BY uca.granted_at DESC
    """, (user_id,)).fetchall()
    return rows


# ── Statistics helpers ─────────────────────────────────────────────────────────

def get_stats(db_path: str) -> dict:
    conn = get_connection(db_path)
    total_users   = conn.execute("SELECT COUNT(*) FROM users").fetchone()[0]
    active_users  = conn.execute("SELECT COUNT(*) FROM users WHERE is_banned=0").fetchone()[0]
    total_channels= conn.execute("SELECT COUNT(*) FROM channels").fetchone()[0]
    active_ch     = conn.execute("SELECT COUNT(*) FROM channels WHERE is_active=1").fetchone()[0]
    total_paid    = conn.execute("SELECT COUNT(*) FROM payments WHERE status='paid'").fetchone()[0]
    total_revenue = conn.execute(
        "SELECT COALESCE(SUM(amount_inr),0) FROM payments WHERE status='paid'"
    ).fetchone()[0]
    pending       = conn.execute("SELECT COUNT(*) FROM payments WHERE status='pending'").fetchone()[0]

    # Revenue per channel
    ch_revenue = conn.execute("""
        SELECT c.id, c.name, c.is_active, COUNT(p.id) as sales, COALESCE(SUM(p.amount_inr),0) as revenue
        FROM channels c
        LEFT JOIN payments p ON p.channel_id = c.id AND p.status='paid'
        GROUP BY c.id
        ORDER BY revenue DESC, sales DESC, c.id ASC
    """).fetchall()

    return {
        "total_users": total_users,
        "active_users": active_users,
        "total_channels": total_channels,
        "active_channels": active_ch,
        "total_paid_txns": total_paid,
        "total_revenue": total_revenue,
        "pending_payments": pending,
        "channel_breakdown": [dict(r) for r in ch_revenue],
    }


def log_broadcast(db_path: str, admin_id: int, channel_id: Optional[int],
                  message_text: str, sent: int, failed: int) -> None:
    conn = get_connection(db_path)
    with _WRITE_LOCK:
        conn.execute("""
            INSERT INTO broadcasts (admin_id, channel_id, message_text, sent_count, fail_count)
            VALUES (?, ?, ?, ?, ?)
        """, (admin_id, channel_id, message_text, sent, failed))
        conn.commit()


def get_payments_for_channel(db_path: str, channel_id: int) -> list:
    conn = get_connection(db_path)
    rows = conn.execute("""
        SELECT p.*, u.username, u.first_name
        FROM payments p
        JOIN users u ON u.user_id = p.user_id
        WHERE p.channel_id = ? AND p.status = 'paid'
        ORDER BY p.paid_at DESC
    """, (channel_id,)).fetchall()
    return rows


# ── Broadcast Posts Helpers ───────────────────────────────────────────────────

def create_post(db_path: str, admin_id: int, channel_id: int, title: str,
                caption: str, photo_file_id: Optional[str], price_inr: float,
                target_channel: str, channel_msg_id: Optional[int] = None,
                cross_price_inr: Optional[float] = None) -> int:
    conn = get_connection(db_path)
    with _WRITE_LOCK:
        cur = conn.execute("""
            INSERT INTO posts (admin_id, channel_id, title, caption, photo_file_id, price_inr, target_channel, channel_msg_id, cross_price_inr)
            VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
        """, (admin_id, channel_id, title, caption, photo_file_id, price_inr, target_channel, channel_msg_id, cross_price_inr))
        post_id = cur.lastrowid
        conn.commit()
    return post_id


def update_post_msg_id(db_path: str, post_id: int, channel_msg_id: Optional[int]) -> None:
    conn = get_connection(db_path)
    with _WRITE_LOCK:
        conn.execute("UPDATE posts SET channel_msg_id = ? WHERE id = ?", (channel_msg_id, post_id))
        conn.commit()


def clear_post_msg_id(db_path: str, post_id: int) -> None:
    """Clear channel_msg_id when a post is removed from main channel, preserving photo_file_id & pricing for reactivation."""
    conn = get_connection(db_path)
    with _WRITE_LOCK:
        conn.execute("UPDATE posts SET channel_msg_id = NULL WHERE id = ?", (post_id,))
        conn.commit()


def get_latest_post_for_channel(
    db_path: str,
    channel_id: int,
    channel_link: str = "",
    channel_name: str = "",
) -> Optional[sqlite3.Row]:
    """Return the most recent post record for a channel (preferring exact channel_id and full AgAC photo_file_id)."""
    def _pick_best(rows: list) -> Optional[sqlite3.Row]:
        if not rows:
            return None
        with_photo = [
            p for p in rows
            if p["photo_file_id"] and str(p["photo_file_id"]).startswith("AgAC")
        ]
        if with_photo:
            return sorted(with_photo, key=lambda r: r["id"], reverse=True)[0]
        with_media = [p for p in rows if p["photo_file_id"]]
        if with_media:
            return sorted(with_media, key=lambda r: r["id"], reverse=True)[0]
        return sorted(rows, key=lambda r: r["id"], reverse=True)[0]

    exact_posts = get_posts_for_channel_exact(db_path, channel_id, channel_link)
    best_exact = _pick_best(exact_posts)
    if best_exact and best_exact["photo_file_id"]:
        return best_exact

    fallback_posts = get_posts_for_channel(db_path, channel_id, channel_link, channel_name)
    best_fallback = _pick_best(fallback_posts)
    return best_fallback or best_exact


def recover_deleted_posts_from_sqlite_bytes(db_path: str) -> int:
    """
    Carve and restore deleted `posts` rows (including photo_file_id, caption, price_inr,
    cross_price_inr, target_channel) from unallocated SQLite page/WAL bytes for any channel
    whose post row was previously hard-deleted.
    """
    import os
    import re
    import struct

    def _read_varint(buf: bytes, pos: int) -> tuple[int, int]:
        v = 0
        for i in range(9):
            b = buf[pos + i]
            if i == 8:
                v = (v << 8) | b
                return v, pos + 9
            v = (v << 7) | (b & 0x7F)
            if not (b & 0x80):
                return v, pos + i + 1
        return v, pos

    def _st_len(st: int) -> int:
        if st in (0, 8, 9):
            return 0
        if st in (1, 2, 3, 4):
            return st
        if st == 5:
            return 6
        if st in (6, 7):
            return 8
        if st >= 12:
            return (st - 12) // 2 if st % 2 == 0 else (st - 13) // 2
        return 0

    def _decode_num(st: int, b: bytes) -> Optional[float]:
        if st == 0:
            return None
        if st == 8:
            return 0.0
        if st == 9:
            return 1.0
        if st in (1, 2, 3, 4, 5, 6):
            return float(int.from_bytes(b, "big", signed=True))
        if st == 7 and len(b) == 8:
            return struct.unpack(">d", b)[0]
        return None

    raw_blobs = []
    for candidate in (db_path + "-wal", db_path, db_path + "-journal"):
        if os.path.exists(candidate):
            try:
                with open(candidate, "rb") as f:
                    raw_blobs.append(f.read())
            except Exception:
                pass
    if not raw_blobs:
        return 0

    raw = b"\n".join(raw_blobs)
    conn = get_connection(db_path)
    channels = get_all_channels(db_path)
    default_target = get_setting(db_path, "main_channel_id") or ""
    recovered = 0

    fallback_pat = re.compile(
        rb"^(?P<caption>.{0,300}?)(?P<file_id>(?:AgAC|BAAC|CgAC|BQAC|DQAC)[A-Za-z0-9_-]{60,120}?)(?=-100\d{7,15}|@[A-Za-z0-9_]{4,35}|[\x00-\x1f])",
        re.DOTALL,
    )

    for ch in channels:
        cid = ch["id"]
        existing = conn.execute(
            "SELECT id, photo_file_id FROM posts WHERE channel_id = ? ORDER BY id DESC LIMIT 1",
            (cid,),
        ).fetchone()
        existing_fid = (existing["photo_file_id"] or "").strip() if existing else ""
        if existing and len(existing_fid) >= 70 and "-100" not in existing_fid:
            continue

        title_str = (ch["name"] or "").strip()
        if cid == 1:
            cid_b = b""
        elif 2 <= cid <= 127:
            cid_b = bytes([cid])
        else:
            cid_b = cid.to_bytes(2, "big", signed=True)

        title_alts = [rb"VIP Channel #\d+"]
        if title_str and not re.match(r"^VIP Channel #\d+$", title_str, re.IGNORECASE):
            title_alts.insert(0, re.escape(title_str.encode("utf-8")))
        needle_re = re.compile(
            re.escape(cid_b) + rb"(?P<rec_title>" + b"|".join(title_alts) + rb")"
        )

        best_match = None
        for m_needle in needle_re.finditer(raw):
            idx = m_needle.start()
            title_b = m_needle.group("rec_title")
            needle_len = len(cid_b) + len(title_b)
            after_title_idx = idx + needle_len

            # Strategy 1: Exact SQLite record header varint decoding
            parsed = None
            for hstart in range(max(0, idx - 26), max(0, idx - 7)):
                try:
                    pos = hstart
                    sts = []
                    for _ in range(9):  # Col 2..10
                        st, pos = _read_varint(raw, pos)
                        sts.append(st)
                    if sts[1] == len(title_b) * 2 + 13 and sts[7] == 51:
                        body_pos = idx + needle_len
                        vals = []
                        col_sts = sts[2:9] if (idx - pos) in (4, 6, 8) else sts[2:8]
                        for st in col_sts:
                            ln = _st_len(st)
                            vals.append((st, raw[body_pos : body_pos + ln]))
                            body_pos += ln
                        caption_val = vals[0][1].decode("utf-8", "ignore")
                        file_id_val = vals[1][1].decode("ascii", "ignore") if vals[1][0] >= 13 else None
                        price_val = _decode_num(*vals[2])
                        target_val = vals[3][1].decode("utf-8", "ignore")
                        created_val = vals[5][1].decode("ascii", "ignore")
                        cross_val = _decode_num(*vals[6]) if len(vals) > 6 else None
                        if created_val.startswith("20") and (file_id_val or target_val):
                            parsed = {
                                "caption": caption_val,
                                "photo_file_id": file_id_val,
                                "price_inr": price_val if (price_val is not None and price_val >= 0) else ch["price_inr"],
                                "target_channel": target_val or default_target,
                                "created_at": created_val,
                                "cross_price_inr": cross_val,
                            }
                            break
                except Exception:
                    pass

            # Strategy 2: Regex fallback for file_id right after title
            if not parsed:
                tail = raw[after_title_idx : after_title_idx + 400]
                if b"https://t.me/" not in tail[:60]:
                    m = fallback_pat.match(tail)
                    if m:
                        fid = m.group("file_id").decode("ascii", "ignore")
                        cap = m.group("caption").decode("utf-8", "ignore")
                        t_match = re.search(rb"(-100\d{7,15}|@[A-Za-z0-9_]{4,35})", tail[m.end("file_id") : m.end("file_id") + 60])
                        tgt = t_match.group(1).decode("ascii", "ignore") if t_match else default_target
                        parsed = {
                            "caption": cap,
                            "photo_file_id": fid,
                            "price_inr": ch["price_inr"],
                            "target_channel": tgt,
                            "created_at": ch["created_at"],
                            "cross_price_inr": None,
                        }

            if parsed and parsed.get("photo_file_id"):
                best_match = parsed

        if best_match:
            with _WRITE_LOCK:
                if existing:
                    conn.execute(
                        """
                        UPDATE posts
                        SET photo_file_id = ?,
                            caption = COALESCE(NULLIF(caption, ''), ?),
                            cross_price_inr = COALESCE(cross_price_inr, ?)
                        WHERE id = ?
                        """,
                        (
                            best_match["photo_file_id"],
                            best_match["caption"],
                            best_match["cross_price_inr"],
                            existing["id"],
                        ),
                    )
                else:
                    conn.execute(
                        """
                        INSERT INTO posts (
                            admin_id, channel_id, title, caption, photo_file_id,
                            price_inr, target_channel, channel_msg_id, created_at, cross_price_inr
                        )
                        VALUES (?, ?, ?, ?, ?, ?, ?, NULL, ?, ?)
                        """,
                        (
                            ch["created_by"] or 0,
                            cid,
                            title_str,
                            best_match["caption"],
                            best_match["photo_file_id"],
                            best_match["price_inr"] if best_match["price_inr"] else ch["price_inr"],
                            best_match["target_channel"] or default_target,
                            best_match["created_at"],
                            best_match["cross_price_inr"],
                        ),
                    )
                conn.commit()
            recovered += 1
            logger.info(
                "Recovered deleted post media for channel #%d (%s): file_id=%s...",
                cid, title_str, best_match["photo_file_id"][:20],
            )

    return recovered


def get_post(db_path: str, post_id: int) -> Optional[sqlite3.Row]:
    conn = get_connection(db_path)
    row = conn.execute("""
        SELECT p.*, c.name as channel_name, c.link as channel_link,
               c.chat_id as channel_chat_id, c.channel_no as channel_no
        FROM posts p
        JOIN channels c ON c.id = p.channel_id
        WHERE p.id = ?
    """, (post_id,)).fetchone()
    return row


def get_recent_posts(db_path: str, limit: int = 10) -> list:
    conn = get_connection(db_path)
    rows = conn.execute("""
        SELECT p.*, c.name as channel_name, c.channel_no as channel_no
        FROM posts p
        JOIN channels c ON c.id = p.channel_id
        ORDER BY p.id DESC LIMIT ?
    """, (limit,)).fetchall()
    return rows


def get_posts_for_channel_exact(
    db_path: str, channel_id: int, channel_link: str = ""
) -> list:
    """Return promotional posts belonging strictly to channel_id (or duplicate channel rows with exact same link)."""
    conn = get_connection(db_path)
    if channel_link and channel_link.strip():
        rows = conn.execute(
            "SELECT * FROM posts WHERE channel_id = ? OR channel_id IN (SELECT id FROM channels WHERE link = ?) ORDER BY id DESC",
            (channel_id, channel_link.strip()),
        ).fetchall()
    else:
        rows = conn.execute(
            "SELECT * FROM posts WHERE channel_id = ? ORDER BY id DESC",
            (channel_id,),
        ).fetchall()
    return rows


def get_posts_for_channel(db_path: str, channel_id: int, channel_link: str = "", channel_name: str = "") -> list:
    """Return all promotional posts created for a specific channel, matching by ID, shared link, link hash, or title."""
    conn = get_connection(db_path)
    query = "SELECT * FROM posts WHERE channel_id = ?"
    params: list = [channel_id]
    if channel_link:
        clean = channel_link.strip()
        query += " OR channel_id IN (SELECT id FROM channels WHERE link = ?)"
        params.append(clean)
        link_hash = clean.rstrip("/").split("+")[-1].split("/")[-1].strip()
        if link_hash and len(link_hash) >= 5:
            query += " OR caption LIKE ? OR title LIKE ?"
            params.extend([f"%{link_hash}%", f"%{link_hash}%"])
    if channel_name:
        query += " OR title = ?"
        params.append(channel_name)
    rows = conn.execute(query, tuple(params)).fetchall()
    return rows


def delete_post(db_path: str, post_id: int) -> None:
    """Delete a single post from the database."""
    conn = get_connection(db_path)
    with _WRITE_LOCK:
        conn.execute("DELETE FROM posts WHERE id = ?", (post_id,))
        conn.commit()


def delete_posts_for_channel(db_path: str, channel_id: int) -> int:
    """Delete promotional posts for a specific channel from the DB without touching channel or purchases."""
    conn = get_connection(db_path)
    with _WRITE_LOCK:
        cur = conn.execute("DELETE FROM posts WHERE channel_id = ?", (channel_id,))
        count = cur.rowcount
        conn.commit()
    return count


def deactivate_channel(db_path: str, channel_id: int, channel_link: str = "") -> None:
    """Soft-deactivate a channel (sets is_active = 0) without purging records or user access."""
    conn = get_connection(db_path)
    with _WRITE_LOCK:
        if channel_link and channel_link.strip():
            conn.execute(
                "UPDATE channels SET is_active = 0 WHERE id = ? OR link = ?",
                (channel_id, channel_link.strip()),
            )
        else:
            conn.execute("UPDATE channels SET is_active = 0 WHERE id = ?", (channel_id,))
        conn.commit()


def get_post_by_msg_or_id(db_path: str, id_val: int) -> list:
    """Find posts matching id_val as either post.id or channel_msg_id."""
    conn = get_connection(db_path)
    rows = conn.execute("""
        SELECT * FROM posts WHERE id = ? OR channel_msg_id = ?
    """, (id_val, id_val)).fetchall()
    return rows


def purge_channel_and_posts(db_path: str, channel_id: int) -> None:
    """Completely delete a channel and all its promotional posts from the database."""
    conn = get_connection(db_path)
    with _WRITE_LOCK:
        try:
            conn.execute("PRAGMA foreign_keys = OFF")
            conn.execute("DELETE FROM posts WHERE channel_id = ?", (channel_id,))
            conn.execute("DELETE FROM user_channel_access WHERE channel_id = ?", (channel_id,))
            conn.execute("DELETE FROM channels WHERE id = ?", (channel_id,))
            conn.commit()
        finally:
            conn.execute("PRAGMA foreign_keys = ON")

# ── Settings Helpers ──────────────────────────────────────────────────────────

def get_setting(db_path: str, key: str, default: Optional[str] = None) -> Optional[str]:
    conn = get_connection(db_path)
    row = conn.execute("SELECT value FROM settings WHERE key = ?", (key,)).fetchone()
    return row["value"] if row else default


def set_setting(db_path: str, key: str, value: str) -> None:
    conn = get_connection(db_path)
    with _WRITE_LOCK:
        conn.execute("""
            INSERT INTO settings (key, value) VALUES (?, ?)
            ON CONFLICT(key) DO UPDATE SET value = excluded.value
        """, (key, value))
        conn.commit()


# ── Batch Link Queue Helpers (/add_links + Hourly Auto-Poster) ────────────────

def _normalize_queue_key(link: str) -> str:
    """Case-preserving invite hash key; lowercased public username key."""
    clean = (link or "").strip().rstrip("/")
    if "/+" in clean or "joinchat/" in clean.lower():
        # Preserve case of invite hash while normalizing protocol/domain
        if "t.me/" in clean.lower():
            idx = clean.lower().index("t.me/")
            return "https://" + clean[idx:]
        return clean
    return clean.lower()


def add_links_to_queue(
    db_path: str,
    links: list[str],
    added_by: int,
) -> dict:
    """
    Save a batch of channel links one by one into `link_queue` with sequential numbering (#1, #2, #3...).
    Skips duplicates already present in the queue.
    Returns:
        {
            "added": [(queue_id, clean_link), ...],
            "duplicates": [(existing_id, clean_link, existing_status), ...],
        }
    """
    conn = get_connection(db_path)
    added: list[tuple[int, str]] = []
    duplicates: list[tuple[int, str, str]] = []
    seen_in_batch: set[str] = set()

    with _WRITE_LOCK:
        for raw_link in links:
            clean_link = (raw_link or "").strip()
            if not clean_link:
                continue
            norm = _normalize_queue_key(clean_link)
            if norm in seen_in_batch:
                continue
            seen_in_batch.add(norm)

            existing = conn.execute(
                "SELECT id, status FROM link_queue WHERE norm_link = ? OR link = ? LIMIT 1",
                (norm, clean_link),
            ).fetchone()
            if existing:
                duplicates.append((int(existing["id"]), clean_link, str(existing["status"])))
                continue

            cur = conn.execute(
                """
                INSERT INTO link_queue (link, norm_link, status, added_by)
                VALUES (?, ?, 'pending', ?)
                """,
                (clean_link, norm, int(added_by)),
            )
            added.append((int(cur.lastrowid), clean_link))
        conn.commit()

    return {"added": added, "duplicates": duplicates}


def get_next_pending_queue_link(db_path: str) -> Optional[sqlite3.Row]:
    """Return the lowest-numbered pending link in `link_queue` (#1, #2, #3...)."""
    conn = get_connection(db_path)
    return conn.execute(
        "SELECT * FROM link_queue WHERE status = 'pending' ORDER BY id ASC LIMIT 1"
    ).fetchone()


def get_queue_link_by_id(db_path: str, queue_id: int) -> Optional[sqlite3.Row]:
    conn = get_connection(db_path)
    return conn.execute(
        "SELECT * FROM link_queue WHERE id = ?", (int(queue_id),)
    ).fetchone()


def get_queue_links(
    db_path: str,
    status: Optional[str] = None,
    limit: int = 100,
) -> list:
    conn = get_connection(db_path)
    if status:
        return conn.execute(
            "SELECT * FROM link_queue WHERE status = ? ORDER BY id ASC LIMIT ?",
            (status, int(limit)),
        ).fetchall()
    return conn.execute(
        "SELECT * FROM link_queue ORDER BY id ASC LIMIT ?",
        (int(limit),),
    ).fetchall()


def get_queue_counts(db_path: str) -> dict:
    conn = get_connection(db_path)
    counts = {"pending": 0, "posted": 0, "expired": 0, "failed": 0, "deleted": 0, "total": 0}
    rows = conn.execute(
        "SELECT status, COUNT(*) AS cnt FROM link_queue GROUP BY status"
    ).fetchall()
    for r in rows:
        st = str(r["status"] or "")
        c = int(r["cnt"] or 0)
        if st in counts:
            counts[st] = c
        counts["total"] += c
    return counts


def get_posted_queue_links(db_path: str) -> list:
    """Return all links in `link_queue` that have already been posted to a channel."""
    conn = get_connection(db_path)
    return conn.execute(
        "SELECT * FROM link_queue WHERE status = 'posted' ORDER BY id ASC"
    ).fetchall()


def get_queue_link_for_channel(
    db_path: str,
    channel_id: Optional[int] = None,
    link: str = "",
) -> Optional[sqlite3.Row]:
    """Find the most relevant `link_queue` entry for a posted channel by channel_id or link."""
    conn = get_connection(db_path)
    if channel_id is not None:
        row = conn.execute(
            "SELECT * FROM link_queue WHERE channel_id = ? ORDER BY (status = 'posted') DESC, id DESC LIMIT 1",
            (int(channel_id),),
        ).fetchone()
        if row:
            return row
    clean = (link or "").strip()
    if clean:
        norm = _normalize_queue_key(clean)
        row = conn.execute(
            "SELECT * FROM link_queue WHERE norm_link = ? OR link = ? ORDER BY (status = 'posted') DESC, id DESC LIMIT 1",
            (norm, clean),
        ).fetchone()
        if row:
            return row
    return None


def mark_queue_link_deleted(
    db_path: str,
    *,
    queue_id: Optional[int] = None,
    channel_id: Optional[int] = None,
    link: str = "",
) -> int:
    """Mark posted `link_queue` row(s) as deleted after admin removes the Main Channel post."""
    conn = get_connection(db_path)
    affected = 0
    with _WRITE_LOCK:
        if queue_id is not None:
            cur = conn.execute(
                "UPDATE link_queue SET status = 'deleted', channel_msg_id = NULL WHERE id = ?",
                (int(queue_id),),
            )
            affected += cur.rowcount
        if channel_id is not None:
            cur = conn.execute(
                "UPDATE link_queue SET status = 'deleted', channel_msg_id = NULL WHERE channel_id = ? AND status = 'posted'",
                (int(channel_id),),
            )
            affected += cur.rowcount
        clean = (link or "").strip()
        if clean:
            norm = _normalize_queue_key(clean)
            cur = conn.execute(
                "UPDATE link_queue SET status = 'deleted', channel_msg_id = NULL WHERE (norm_link = ? OR link = ?) AND status = 'posted'",
                (norm, clean),
            )
            affected += cur.rowcount
        if affected > 0:
            conn.commit()
    return affected


def update_queue_link(db_path: str, queue_id: int, **kwargs) -> bool:
    allowed = {
        "link", "channel_name", "videos_count", "photos_count", "subscribers",
        "vplink_url", "arolink_url", "status", "target_channel",
        "channel_msg_id", "channel_id", "channel_no", "error_note", "posted_at",
    }
    updates = {k: v for k, v in kwargs.items() if k in allowed}
    if not updates:
        return False
    setters = ", ".join(f"{k} = ?" for k in updates)
    conn = get_connection(db_path)
    with _WRITE_LOCK:
        conn.execute(
            f"UPDATE link_queue SET {setters} WHERE id = ?",
            (*updates.values(), int(queue_id)),
        )
        conn.commit()
    return True


def delete_queue_link(db_path: str, queue_id: int) -> bool:
    conn = get_connection(db_path)
    with _WRITE_LOCK:
        cur = conn.execute("DELETE FROM link_queue WHERE id = ?", (int(queue_id),))
        conn.commit()
        return cur.rowcount > 0


def clear_pending_queue_links(db_path: str) -> int:
    conn = get_connection(db_path)
    with _WRITE_LOCK:
        cur = conn.execute("DELETE FROM link_queue WHERE status = 'pending'")
        conn.commit()
        return cur.rowcount
