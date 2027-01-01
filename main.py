"""
AUTO POST MANAGER PRO — Yagona fayl (GitHub / Render / Railway / VPS uchun juda qulay).
Faqat 4 ta fayl (papkalarsiz!): main.py, index.html, requirements.txt, Procfile
"""
from __future__ import annotations

import os
from pathlib import Path

BASE_DIR = Path(__file__).resolve().parent
INDEX_HTML_PATH = BASE_DIR / "index.html"


# ==========================================================================
# 1. KONFIGURATSIYA VA LOGLASH
# ==========================================================================

"""Konfiguratsiya va loglash tizimi."""


import logging
import os
from dataclasses import dataclass
from pathlib import Path

from dotenv import load_dotenv

LOGS_DIR = BASE_DIR / "logs"
LOGS_DIR.mkdir(exist_ok=True)

load_dotenv(BASE_DIR / ".env")


@dataclass(frozen=True)
class Config:
    bot_token: str
    api_id: int
    api_hash: str
    admin_id: int
    db_path: str
    webapp_url: str
    host: str = "0.0.0.0"
    port: int = 8080
    session_string: str = ""
    session_name: str = "userbot_session"
    require_tg_auth: bool = False
    admin_access_key: str = ""
    max_sources_per_target: int = 30
    album_delay: float = 1.6
    max_retries: int = 3
    reconnect_initial_delay: float = 3.0
    reconnect_max_delay: float = 60.0


def _parse_bool(value: str, default: bool = False) -> bool:
    if not value:
        return default
    return value.strip().lower() in {"1", "true", "yes", "on", "ha"}


def load_config() -> Config:
    # DIQQAT: Hosting (Render/Railway) da qiymatlarni Environment Variables ga kiriting.
    # Lokal ishlatganda pastdagi YOUR_..._HERE o'rniga o'zingiznikini yozishingiz mumkin (GitHub ga haqiqiy token yuklamang!).
    bot_token = os.getenv("BOT_TOKEN", "YOUR_BOT_TOKEN_HERE").strip()
    api_id_raw = os.getenv("API_ID", "YOUR_API_ID_HERE").strip()
    api_hash = os.getenv("API_HASH", "YOUR_API_HASH_HERE").strip()
    admin_id_raw = os.getenv("ADMIN_ID", "YOUR_ADMIN_ID_HERE").strip()
    if bot_token == "YOUR_BOT_TOKEN_HERE":
        bot_token = ""

    if (
        not api_id_raw
        or not api_hash
        or api_id_raw == "YOUR_API_ID_HERE"
        or api_hash == "YOUR_API_HASH_HERE"
    ):
        raise ValueError(
            "API_ID va API_HASH kiritilishi shart! "
            ".env fayli, Render Environment Variables yoki main.py ichidagi YOUR_..._HERE joylariga kiriting."
        )

    try:
        api_id = int(api_id_raw)
    except ValueError as exc:
        raise ValueError("API_ID butun son bo'lishi kerak!") from exc

    admin_id = 0
    if admin_id_raw and admin_id_raw != "YOUR_ADMIN_ID_HERE":
        try:
            admin_id = int(admin_id_raw)
        except ValueError as exc:
            raise ValueError("ADMIN_ID butun son bo'lishi kerak!") from exc

    db_raw = os.getenv("DB_PATH", "autopost.db").strip()
    db_path = db_raw if Path(db_raw).is_absolute() else str(BASE_DIR / db_raw)

    port = int(os.getenv("PORT", "8080").strip() or "8080")
    host = os.getenv("HOST", "0.0.0.0").strip() or "0.0.0.0"
    webapp_url = (
        os.getenv("WEBAPP_URL", "").strip()
        or os.getenv("RENDER_EXTERNAL_URL", "").strip()
        or os.getenv("RAILWAY_STATIC_URL", "").strip()
        or f"http://127.0.0.1:{port}"
    ).rstrip("/")
    if webapp_url and not webapp_url.startswith(("http://", "https://")):
        webapp_url = f"https://{webapp_url}"
    max_sources = int(os.getenv("MAX_SOURCES_PER_TARGET", "30").strip() or "30")

    return Config(
        bot_token=bot_token,
        api_id=api_id,
        api_hash=api_hash,
        admin_id=admin_id,
        db_path=db_path,
        webapp_url=webapp_url,
        host=host,
        port=port,
        session_string=os.getenv("SESSION_STRING", "").strip(),
        session_name=str(BASE_DIR / os.getenv("SESSION_NAME", "userbot_session").strip()),
        require_tg_auth=_parse_bool(os.getenv("REQUIRE_TG_AUTH", "false"), False),
        admin_access_key=os.getenv("ADMIN_ACCESS_KEY", "").strip(),
        max_sources_per_target=max(1, min(max_sources, 100)),
        album_delay=float(os.getenv("ALBUM_DELAY", "1.6").strip() or "1.6"),
        max_retries=max(1, int(os.getenv("MAX_RETRIES", "3").strip() or "3")),
    )


def setup_logging() -> logging.Logger:
    log_file = LOGS_DIR / "bot.log"
    formatter = logging.Formatter(
        "%(asctime)s | %(levelname)-8s | %(name)s | %(message)s"
    )
    root = logging.getLogger()
    root.setLevel(logging.INFO)
    if not root.handlers:
        file_handler = logging.FileHandler(log_file, encoding="utf-8")
        file_handler.setFormatter(formatter)
        stream_handler = logging.StreamHandler()
        stream_handler.setFormatter(formatter)
        root.addHandler(file_handler)
        root.addHandler(stream_handler)

    logging.getLogger("telethon").setLevel(logging.WARNING)
    logging.getLogger("aiogram").setLevel(logging.INFO)
    logging.getLogger("aiohttp.access").setLevel(logging.WARNING)
    return logging.getLogger("AutoPostPro")


logger = setup_logging()

# ==========================================================================
# 2. MA'LUMOTLAR BAZASI (SQLite + WAL)
# ==========================================================================

"""Ma'lumotlar bazasi (SQLite + aiosqlite + WAL rejimi)."""


import asyncio
from datetime import datetime, timedelta
from typing import Any, Dict, List, Optional

import aiosqlite


class Database:
    def __init__(self, db_path: str):
        self.db_path = db_path
        self._conn: Optional[aiosqlite.Connection] = None
        self._lock = asyncio.Lock()

    async def connect(self) -> None:
        self._conn = await aiosqlite.connect(self.db_path)
        self._conn.row_factory = aiosqlite.Row
        await self._conn.execute("PRAGMA journal_mode = WAL;")
        await self._conn.execute("PRAGMA foreign_keys = ON;")
        await self._conn.execute("PRAGMA synchronous = NORMAL;")
        await self._init_schema()

    async def close(self) -> None:
        if self._conn:
            await self._conn.close()
            self._conn = None

    @property
    def conn(self) -> aiosqlite.Connection:
        if not self._conn:
            raise RuntimeError("Database ulanmagan. Avval connect() chaqiring.")
        return self._conn

    async def _ensure_column(self, table: str, column: str, definition: str) -> None:
        async with self.conn.execute(f"PRAGMA table_info({table})") as cur:
            cols = {row["name"] for row in await cur.fetchall()}
        if column not in cols:
            await self.conn.execute(f"ALTER TABLE {table} ADD COLUMN {column} {definition}")

    async def _init_schema(self) -> None:
        async with self._lock:
            await self.conn.executescript(
                """
                CREATE TABLE IF NOT EXISTS target_channels (
                    id INTEGER PRIMARY KEY AUTOINCREMENT,
                    chat_id INTEGER UNIQUE NOT NULL,
                    title TEXT NOT NULL,
                    username TEXT,
                    invite_link TEXT,
                    is_private INTEGER DEFAULT 0,
                    default_link TEXT DEFAULT '',
                    replace_all INTEGER DEFAULT 1,
                    add_if_none INTEGER DEFAULT 1,
                    auto_verify INTEGER DEFAULT 1,
                    created_at TEXT DEFAULT CURRENT_TIMESTAMP
                );

                CREATE TABLE IF NOT EXISTS source_channels (
                    id INTEGER PRIMARY KEY AUTOINCREMENT,
                    chat_id INTEGER UNIQUE NOT NULL,
                    title TEXT NOT NULL,
                    username TEXT,
                    invite_link TEXT,
                    is_private INTEGER DEFAULT 0,
                    target_chat_id INTEGER,
                    is_active INTEGER DEFAULT 1,
                    created_at TEXT DEFAULT CURRENT_TIMESTAMP,
                    FOREIGN KEY (target_chat_id) REFERENCES target_channels(chat_id) ON DELETE SET NULL
                );

                CREATE TABLE IF NOT EXISTS link_rules (
                    id INTEGER PRIMARY KEY AUTOINCREMENT,
                    target_chat_id INTEGER,
                    old_url TEXT NOT NULL,
                    new_url TEXT NOT NULL,
                    created_at TEXT DEFAULT CURRENT_TIMESTAMP,
                    UNIQUE(old_url, target_chat_id)
                );

                CREATE TABLE IF NOT EXISTS settings (
                    key TEXT PRIMARY KEY,
                    value TEXT NOT NULL
                );

                CREATE TABLE IF NOT EXISTS processed_posts (
                    id INTEGER PRIMARY KEY AUTOINCREMENT,
                    source_chat_id INTEGER NOT NULL,
                    source_msg_id INTEGER NOT NULL,
                    target_chat_id INTEGER,
                    target_msg_id INTEGER,
                    grouped_id INTEGER,
                    post_type TEXT,
                    caption_preview TEXT,
                    status TEXT DEFAULT 'success',
                    was_edited INTEGER DEFAULT 0,
                    link_verified INTEGER DEFAULT 0,
                    replaced_count INTEGER DEFAULT 0,
                    error_msg TEXT,
                    created_at TEXT DEFAULT CURRENT_TIMESTAMP,
                    UNIQUE(source_chat_id, source_msg_id)
                );

                CREATE TABLE IF NOT EXISTS event_logs (
                    id INTEGER PRIMARY KEY AUTOINCREMENT,
                    level TEXT NOT NULL DEFAULT 'info',
                    category TEXT NOT NULL DEFAULT 'system',
                    message TEXT NOT NULL,
                    created_at TEXT DEFAULT CURRENT_TIMESTAMP
                );

                CREATE INDEX IF NOT EXISTS idx_processed_status_id
                    ON processed_posts(status, id DESC);
                CREATE INDEX IF NOT EXISTS idx_processed_created
                    ON processed_posts(created_at DESC);
                CREATE INDEX IF NOT EXISTS idx_sources_target
                    ON source_channels(target_chat_id);
                """
            )

            # Eski bazalar bilan moslik (avtomatik migratsiya)
            await self._ensure_column("target_channels", "default_link", "TEXT DEFAULT ''")
            await self._ensure_column("target_channels", "replace_all", "INTEGER DEFAULT 1")
            await self._ensure_column("target_channels", "add_if_none", "INTEGER DEFAULT 1")
            await self._ensure_column("target_channels", "auto_verify", "INTEGER DEFAULT 1")
            await self._ensure_column("link_rules", "target_chat_id", "INTEGER")
            await self._ensure_column("processed_posts", "target_msg_id", "INTEGER")
            await self._ensure_column("processed_posts", "was_edited", "INTEGER DEFAULT 0")
            await self._ensure_column("processed_posts", "link_verified", "INTEGER DEFAULT 0")
            await self._ensure_column("processed_posts", "replaced_count", "INTEGER DEFAULT 0")

            defaults = {
                "monitoring_active": "1",
                "replace_all_links": "1",
                "default_new_link": "",
                "add_link_if_none": "1",
                "auto_verify_edit": "1",
                "session_string": "",
            }
            for k, v in defaults.items():
                await self.conn.execute(
                    "INSERT OR IGNORE INTO settings (key, value) VALUES (?, ?)", (k, v)
                )
            await self.conn.commit()

    # ------------------------------------------------------------------
    # Settings & Logs
    # ------------------------------------------------------------------
    async def get_setting(self, key: str, default: str = "") -> str:
        async with self._lock:
            async with self.conn.execute(
                "SELECT value FROM settings WHERE key = ?", (key,)
            ) as cur:
                row = await cur.fetchone()
                return row["value"] if row else default

    async def set_setting(self, key: str, value: str) -> None:
        async with self._lock:
            await self.conn.execute(
                """
                INSERT INTO settings (key, value) VALUES (?, ?)
                ON CONFLICT(key) DO UPDATE SET value = excluded.value
                """,
                (key, value),
            )
            await self.conn.commit()

    async def add_log(self, level: str, category: str, message: str) -> None:
        now = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
        async with self._lock:
            await self.conn.execute(
                "INSERT INTO event_logs (level, category, message, created_at) VALUES (?, ?, ?, ?)",
                (level[:16], category[:32], message[:500], now),
            )
            # Faqat oxirgi 250 ta logni saqlaymiz
            await self.conn.execute(
                """
                DELETE FROM event_logs
                WHERE id NOT IN (SELECT id FROM event_logs ORDER BY id DESC LIMIT 250)
                """
            )
            await self.conn.commit()

    async def get_logs(self, limit: int = 40) -> List[Dict[str, Any]]:
        async with self._lock:
            async with self.conn.execute(
                "SELECT * FROM event_logs ORDER BY id DESC LIMIT ?", (limit,)
            ) as cur:
                return [dict(r) for r in await cur.fetchall()]

    # ------------------------------------------------------------------
    # Target Channels (Qabul qiluvchi kanallar)
    # ------------------------------------------------------------------
    async def add_target_channel(
        self,
        chat_id: int,
        title: str,
        username: Optional[str],
        invite_link: Optional[str],
        is_private: bool,
        default_link: str = "",
    ) -> None:
        async with self._lock:
            await self.conn.execute(
                """
                INSERT INTO target_channels (chat_id, title, username, invite_link, is_private, default_link)
                VALUES (?, ?, ?, ?, ?, ?)
                ON CONFLICT(chat_id) DO UPDATE SET
                    title = excluded.title,
                    username = excluded.username,
                    invite_link = COALESCE(excluded.invite_link, target_channels.invite_link),
                    is_private = excluded.is_private,
                    default_link = CASE
                        WHEN excluded.default_link != '' THEN excluded.default_link
                        ELSE target_channels.default_link
                    END
                """,
                (chat_id, title, username, invite_link, int(is_private), default_link.strip()),
            )
            await self.conn.commit()

    async def get_target_channels(self) -> List[Dict[str, Any]]:
        async with self._lock:
            async with self.conn.execute(
                """
                SELECT t.*,
                    (SELECT COUNT(*) FROM source_channels s WHERE s.target_chat_id = t.chat_id) AS source_count,
                    (SELECT COUNT(*) FROM source_channels s WHERE s.target_chat_id = t.chat_id AND s.is_active = 1) AS active_source_count,
                    (SELECT COUNT(*) FROM processed_posts p WHERE p.target_chat_id = t.chat_id AND p.status = 'success') AS posts_count,
                    (SELECT COUNT(*) FROM processed_posts p WHERE p.target_chat_id = t.chat_id AND p.was_edited = 1) AS edited_count
                FROM target_channels t
                ORDER BY t.id DESC
                """
            ) as cur:
                return [dict(r) for r in await cur.fetchall()]

    async def get_target_by_chat_id(self, chat_id: int) -> Optional[Dict[str, Any]]:
        async with self._lock:
            async with self.conn.execute(
                "SELECT * FROM target_channels WHERE chat_id = ?", (chat_id,)
            ) as cur:
                row = await cur.fetchone()
                return dict(row) if row else None

    async def update_target_settings(
        self,
        chat_id: int,
        default_link: Optional[str] = None,
        replace_all: Optional[bool] = None,
        add_if_none: Optional[bool] = None,
        auto_verify: Optional[bool] = None,
    ) -> Optional[Dict[str, Any]]:
        fields: List[str] = []
        values: List[Any] = []
        if default_link is not None:
            fields.append("default_link = ?")
            values.append(default_link.strip())
        if replace_all is not None:
            fields.append("replace_all = ?")
            values.append(int(replace_all))
        if add_if_none is not None:
            fields.append("add_if_none = ?")
            values.append(int(add_if_none))
        if auto_verify is not None:
            fields.append("auto_verify = ?")
            values.append(int(auto_verify))

        if not fields:
            return await self.get_target_by_chat_id(chat_id)

        values.append(chat_id)
        async with self._lock:
            await self.conn.execute(
                f"UPDATE target_channels SET {', '.join(fields)} WHERE chat_id = ?",
                tuple(values),
            )
            await self.conn.commit()
        return await self.get_target_by_chat_id(chat_id)

    async def delete_target_channel(self, chat_id: int) -> None:
        async with self._lock:
            await self.conn.execute(
                "UPDATE source_channels SET target_chat_id = NULL WHERE target_chat_id = ?",
                (chat_id,),
            )
            await self.conn.execute(
                "DELETE FROM target_channels WHERE chat_id = ?", (chat_id,)
            )
            await self.conn.commit()

    # ------------------------------------------------------------------
    # Source Channels (Manba kanallar)
    # ------------------------------------------------------------------
    async def count_sources_for_target(self, target_chat_id: int) -> int:
        async with self._lock:
            async with self.conn.execute(
                "SELECT COUNT(*) FROM source_channels WHERE target_chat_id = ?",
                (target_chat_id,),
            ) as cur:
                return int((await cur.fetchone())[0])

    async def add_source_channel(
        self,
        chat_id: int,
        title: str,
        username: Optional[str],
        invite_link: Optional[str],
        is_private: bool,
        target_chat_id: Optional[int] = None,
    ) -> None:
        async with self._lock:
            await self.conn.execute(
                """
                INSERT INTO source_channels (chat_id, title, username, invite_link, is_private, target_chat_id, is_active)
                VALUES (?, ?, ?, ?, ?, ?, 1)
                ON CONFLICT(chat_id) DO UPDATE SET
                    title = excluded.title,
                    username = excluded.username,
                    invite_link = COALESCE(excluded.invite_link, source_channels.invite_link),
                    is_private = excluded.is_private,
                    target_chat_id = COALESCE(excluded.target_chat_id, source_channels.target_chat_id),
                    is_active = 1
                """,
                (chat_id, title, username, invite_link, int(is_private), target_chat_id),
            )
            await self.conn.commit()

    async def bind_source_to_target(self, source_chat_id: int, target_chat_id: int) -> None:
        async with self._lock:
            await self.conn.execute(
                "UPDATE source_channels SET target_chat_id = ? WHERE chat_id = ?",
                (target_chat_id, source_chat_id),
            )
            await self.conn.commit()

    async def set_source_active(self, source_chat_id: int, is_active: bool) -> None:
        async with self._lock:
            await self.conn.execute(
                "UPDATE source_channels SET is_active = ? WHERE chat_id = ?",
                (int(is_active), source_chat_id),
            )
            await self.conn.commit()

    async def get_source_channels(self, target_chat_id: Optional[int] = None) -> List[Dict[str, Any]]:
        async with self._lock:
            if target_chat_id is not None:
                sql = """
                    SELECT s.*, t.title AS target_title, t.username AS target_username, t.default_link AS target_default_link
                    FROM source_channels s
                    LEFT JOIN target_channels t ON s.target_chat_id = t.chat_id
                    WHERE s.target_chat_id = ?
                    ORDER BY s.id DESC
                """
                params = (target_chat_id,)
            else:
                sql = """
                    SELECT s.*, t.title AS target_title, t.username AS target_username, t.default_link AS target_default_link
                    FROM source_channels s
                    LEFT JOIN target_channels t ON s.target_chat_id = t.chat_id
                    ORDER BY s.id DESC
                """
                params = ()
            async with self.conn.execute(sql, params) as cur:
                return [dict(r) for r in await cur.fetchall()]

    async def get_source_by_chat_id(self, chat_id: int) -> Optional[Dict[str, Any]]:
        async with self._lock:
            async with self.conn.execute(
                "SELECT * FROM source_channels WHERE chat_id = ?", (chat_id,)
            ) as cur:
                row = await cur.fetchone()
                return dict(row) if row else None

    async def delete_source_channel(self, chat_id: int) -> None:
        async with self._lock:
            await self.conn.execute(
                "DELETE FROM source_channels WHERE chat_id = ?", (chat_id,)
            )
            await self.conn.commit()

    # ------------------------------------------------------------------
    # Link Rules (Maxsus eski -> yangi qoidalar)
    # ------------------------------------------------------------------
    async def add_link_rule(
        self, old_url: str, new_url: str, target_chat_id: Optional[int] = None
    ) -> None:
        async with self._lock:
            if target_chat_id is None:
                await self.conn.execute(
                    "DELETE FROM link_rules WHERE old_url = ? AND target_chat_id IS NULL",
                    (old_url.strip(),),
                )
            else:
                await self.conn.execute(
                    "DELETE FROM link_rules WHERE old_url = ? AND target_chat_id = ?",
                    (old_url.strip(), target_chat_id),
                )
            await self.conn.execute(
                "INSERT INTO link_rules (target_chat_id, old_url, new_url) VALUES (?, ?, ?)",
                (target_chat_id, old_url.strip(), new_url.strip()),
            )
            await self.conn.commit()

    async def get_link_rules(self, target_chat_id: Optional[int] = None) -> List[Dict[str, Any]]:
        async with self._lock:
            if target_chat_id is not None:
                async with self.conn.execute(
                    """
                    SELECT r.*, t.title AS target_title
                    FROM link_rules r
                    LEFT JOIN target_channels t ON r.target_chat_id = t.chat_id
                    WHERE r.target_chat_id = ? OR r.target_chat_id IS NULL
                    ORDER BY CASE WHEN r.target_chat_id IS NOT NULL THEN 0 ELSE 1 END, r.id DESC
                    """,
                    (target_chat_id,),
                ) as cur:
                    return [dict(r) for r in await cur.fetchall()]
            async with self.conn.execute(
                """
                SELECT r.*, t.title AS target_title
                FROM link_rules r
                LEFT JOIN target_channels t ON r.target_chat_id = t.chat_id
                ORDER BY r.id DESC
                """
            ) as cur:
                return [dict(r) for r in await cur.fetchall()]

    async def delete_link_rule(self, rule_id: int) -> None:
        async with self._lock:
            await self.conn.execute("DELETE FROM link_rules WHERE id = ?", (rule_id,))
            await self.conn.commit()

    # ------------------------------------------------------------------
    # Processed Posts & Live Stats
    # ------------------------------------------------------------------
    async def is_post_processed(self, source_chat_id: int, source_msg_id: int) -> bool:
        async with self._lock:
            async with self.conn.execute(
                """
                SELECT 1 FROM processed_posts
                WHERE source_chat_id = ? AND source_msg_id = ? AND status = 'success'
                """,
                (source_chat_id, source_msg_id),
            ) as cur:
                return (await cur.fetchone()) is not None

    async def log_post(
        self,
        source_chat_id: int,
        source_msg_id: int,
        target_chat_id: Optional[int],
        grouped_id: Optional[int],
        post_type: str,
        caption_preview: str,
        status: str = "success",
        error_msg: Optional[str] = None,
        target_msg_id: Optional[int] = None,
        was_edited: bool = False,
        link_verified: bool = False,
        replaced_count: int = 0,
    ) -> None:
        now = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
        preview = (caption_preview or "")[:140]
        async with self._lock:
            await self.conn.execute(
                """
                INSERT INTO processed_posts
                (source_chat_id, source_msg_id, target_chat_id, target_msg_id, grouped_id,
                 post_type, caption_preview, status, was_edited, link_verified, replaced_count,
                 error_msg, created_at)
                VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                ON CONFLICT(source_chat_id, source_msg_id) DO UPDATE SET
                    target_chat_id = excluded.target_chat_id,
                    target_msg_id = excluded.target_msg_id,
                    grouped_id = excluded.grouped_id,
                    post_type = excluded.post_type,
                    caption_preview = excluded.caption_preview,
                    status = excluded.status,
                    was_edited = excluded.was_edited,
                    link_verified = excluded.link_verified,
                    replaced_count = excluded.replaced_count,
                    error_msg = excluded.error_msg,
                    created_at = excluded.created_at
                """,
                (
                    source_chat_id,
                    source_msg_id,
                    target_chat_id,
                    target_msg_id,
                    grouped_id,
                    post_type,
                    preview,
                    status,
                    int(was_edited),
                    int(link_verified),
                    int(replaced_count),
                    error_msg[:300] if error_msg else None,
                    now,
                ),
            )
            await self.conn.commit()

    async def get_recent_posts(self, limit: int = 20) -> List[Dict[str, Any]]:
        async with self._lock:
            async with self.conn.execute(
                """
                SELECT p.*,
                    s.title AS source_title,
                    t.title AS target_title
                FROM processed_posts p
                LEFT JOIN source_channels s ON p.source_chat_id = s.chat_id
                LEFT JOIN target_channels t ON p.target_chat_id = t.chat_id
                ORDER BY p.id DESC
                LIMIT ?
                """,
                (limit,),
            ) as cur:
                return [dict(r) for r in await cur.fetchall()]

    async def get_hourly_chart(self, hours: int = 12) -> List[Dict[str, Any]]:
        now = datetime.now().replace(minute=0, second=0, microsecond=0)
        buckets: Dict[str, int] = {}
        ordered_keys: List[str] = []
        for i in range(hours - 1, -1, -1):
            dt = now - timedelta(hours=i)
            key = dt.strftime("%Y-%m-%d %H")
            buckets[key] = 0
            ordered_keys.append(key)

        since = (now - timedelta(hours=hours - 1)).strftime("%Y-%m-%d %H:%M:%S")
        async with self._lock:
            async with self.conn.execute(
                """
                SELECT substr(created_at, 1, 13) AS hour_key, COUNT(*) AS cnt
                FROM processed_posts
                WHERE status = 'success' AND created_at >= ?
                GROUP BY hour_key
                """,
                (since,),
            ) as cur:
                for row in await cur.fetchall():
                    if row["hour_key"] in buckets:
                        buckets[row["hour_key"]] = int(row["cnt"])

        return [{"label": k[-2:] + ":00", "count": buckets[k]} for k in ordered_keys]

    async def get_stats(self) -> Dict[str, Any]:
        today_prefix = datetime.now().strftime("%Y-%m-%d")
        async with self._lock:
            async with self.conn.execute("SELECT COUNT(*) FROM source_channels") as cur:
                sources_count = int((await cur.fetchone())[0])
            async with self.conn.execute("SELECT COUNT(*) FROM target_channels") as cur:
                targets_count = int((await cur.fetchone())[0])
            async with self.conn.execute(
                "SELECT COUNT(*) FROM processed_posts WHERE status = 'success'"
            ) as cur:
                success_count = int((await cur.fetchone())[0])
            async with self.conn.execute(
                "SELECT COUNT(*) FROM processed_posts WHERE status = 'error'"
            ) as cur:
                error_count = int((await cur.fetchone())[0])
            async with self.conn.execute(
                "SELECT COUNT(*) FROM processed_posts WHERE was_edited = 1"
            ) as cur:
                edited_count = int((await cur.fetchone())[0])
            async with self.conn.execute(
                "SELECT COUNT(*) FROM processed_posts WHERE status = 'success' AND created_at LIKE ?",
                (f"{today_prefix}%",),
            ) as cur:
                today_count = int((await cur.fetchone())[0])
            async with self.conn.execute(
                "SELECT COALESCE(SUM(replaced_count), 0) FROM processed_posts WHERE status = 'success'"
            ) as cur:
                replaced_total = int((await cur.fetchone())[0])
            async with self.conn.execute(
                "SELECT COUNT(*) FROM link_rules"
            ) as cur:
                rules_count = int((await cur.fetchone())[0])
            async with self.conn.execute(
                "SELECT created_at FROM processed_posts WHERE status = 'success' ORDER BY id DESC LIMIT 1"
            ) as cur:
                row = await cur.fetchone()
                last_post_time = row[0] if row else "Hali yo'q"

        monitoring = (await self.get_setting("monitoring_active", "1")) == "1"
        chart = await self.get_hourly_chart(12)
        return {
            "sources": sources_count,
            "targets": targets_count,
            "success": success_count,
            "today": today_count,
            "edited": edited_count,
            "replaced_links": replaced_total,
            "rules": rules_count,
            "errors": error_count,
            "last_post": last_post_time,
            "monitoring": monitoring,
            "chart": chart,
        }

# ==========================================================================
# 3. AQLLI LINK ALMASHTIRISH VA TEKSHIRISH
# ==========================================================================

"""Aqlli link almashtirish, UTF-16 entity siljitish va xatolikni tekshirib tahrirlash moduli."""


import copy
import re
from dataclasses import dataclass
from typing import Any, Dict, List, Optional, Tuple

from telethon.tl.types import (
    MessageEntityTextUrl,
    MessageEntityUrl,
    TypeMessageEntity,
)

# URL, t.me / telegram.me va @mention havolalarini aniqlaydi
URL_REGEX = re.compile(
    r"(https?://[^\s<>\"'\)\]]+|(?:t\.me|telegram\.me)/[a-zA-Z0-9_+/-]+|@[a-zA-Z0-9_]{4,})",
    re.IGNORECASE,
)


@dataclass
class LinkProcessResult:
    text: str
    entities: List[TypeMessageEntity]
    found_any_link: bool
    replaced_count: int
    added_default_link: bool
    expected_link: str


def _utf16_len(text: str) -> int:
    return len(text.encode("utf-16-le")) // 2


def normalize_link_for_compare(link: str) -> str:
    """Linkni solishtirish uchun tozalash (http/https, oxirgi slash, katta-kichik harf)."""
    cleaned = (link or "").strip().lower()
    for prefix in ("https://", "http://", "www."):
        if cleaned.startswith(prefix):
            cleaned = cleaned[len(prefix):]
    return cleaned.rstrip("/")


def _replace_with_entity_shift(
    text: str,
    entities: List[TypeMessageEntity],
    start_char: int,
    end_char: int,
    replacement: str,
) -> Tuple[str, List[TypeMessageEntity]]:
    old_segment = text[start_char:end_char]
    offset_utf16 = _utf16_len(text[:start_char])
    old_len_utf16 = _utf16_len(old_segment)
    new_len_utf16 = _utf16_len(replacement)
    delta = new_len_utf16 - old_len_utf16

    new_text = text[:start_char] + replacement + text[end_char:]
    new_entities: List[TypeMessageEntity] = []

    for ent in entities:
        e = copy.copy(ent)
        ent_end = e.offset + e.length

        if e.offset >= offset_utf16 + old_len_utf16:
            # Almashtirilgan qismdan keyingi entity -> delta ga siljitamiz
            e.offset += delta
            new_entities.append(e)
        elif ent_end <= offset_utf16:
            # Almashtirilgan qismdan oldingi entity -> o'zgarmaydi
            new_entities.append(e)
        elif e.offset <= offset_utf16 and ent_end >= offset_utf16 + old_len_utf16:
            # Almashtirilgan qismni to'liq qamrab olgan entity (masalan bold/italic/url)
            if isinstance(e, MessageEntityUrl) and e.offset == offset_utf16 and e.length == old_len_utf16:
                if replacement:
                    e.length = new_len_utf16
                    new_entities.append(e)
            else:
                e.length = max(0, e.length + delta)
                if e.length > 0:
                    new_entities.append(e)
        else:
            # Qisman kesishish — xavfsiz qisqartiramiz
            if e.offset < offset_utf16:
                e.length = max(0, offset_utf16 - e.offset)
            else:
                overlap = (offset_utf16 + old_len_utf16) - e.offset
                e.offset = offset_utf16 + new_len_utf16
                e.length = max(0, e.length - overlap)
            if e.length > 0:
                new_entities.append(e)

    return new_text, new_entities


def process_links(
    text: Optional[str],
    entities: Optional[List[TypeMessageEntity]],
    rules: List[Dict[str, Any]],
    replace_all: bool = True,
    default_new_link: str = "",
    add_if_none: bool = True,
) -> LinkProcessResult:
    """
    Post ichidagi eski havolalarni qoidalar va kanal standart havolasiga almashtiradi.
    Hidden TextUrl entity lar ham, oddiy URL / t.me / @username lar ham almashtiriladi.
    """
    expected = (default_new_link or "").strip()
    expected_norm = normalize_link_for_compare(expected)

    if not text:
        if add_if_none and expected:
            return LinkProcessResult(
                text=expected,
                entities=[],
                found_any_link=False,
                replaced_count=0,
                added_default_link=True,
                expected_link=expected,
            )
        return LinkProcessResult("", [], False, 0, False, expected)

    current_text = text
    current_entities: List[TypeMessageEntity] = [copy.copy(e) for e in (entities or [])]
    found_any_link = False
    replaced_count = 0

    # 1. Yashirin hyperlink (MessageEntityTextUrl) larni almashtirish
    for ent in current_entities:
        if isinstance(ent, MessageEntityTextUrl):
            found_any_link = True
            matched = False
            ent_url_lower = (ent.url or "").lower()
            for rule in rules:
                old_u = (rule.get("old_url") or "").strip()
                new_u = (rule.get("new_url") or "").strip()
                if old_u and new_u and old_u.lower() in ent_url_lower:
                    if ent.url != new_u:
                        ent.url = new_u
                        replaced_count += 1
                    matched = True
                    break
            if not matched and replace_all and expected:
                if normalize_link_for_compare(ent.url) != expected_norm:
                    ent.url = expected
                    replaced_count += 1

    # 2. Maxsus qoidalar (old_url -> new_url) bo'yicha matn ichida almashtirish
    for rule in rules:
        old_u = (rule.get("old_url") or "").strip()
        new_u = (rule.get("new_url") or "").strip()
        if not old_u or not new_u or old_u.lower() == new_u.lower():
            continue
        pattern = re.compile(re.escape(old_u), re.IGNORECASE)
        guards = 0
        while guards < 50:
            m = pattern.search(current_text)
            if not m:
                break
            found_any_link = True
            replaced_count += 1
            current_text, current_entities = _replace_with_entity_shift(
                current_text, current_entities, m.start(), m.end(), new_u
            )
            guards += 1

    # 3. Barcha qolgan URL / t.me / @username havolalarni kanal standart linkiga almashtirish
    if replace_all and expected:
        matches = list(URL_REGEX.finditer(current_text))
        for m in reversed(matches):
            val = m.group(0)
            found_any_link = True
            if normalize_link_for_compare(val) == expected_norm:
                continue
            current_text, current_entities = _replace_with_entity_shift(
                current_text, current_entities, m.start(), m.end(), expected
            )
            replaced_count += 1

    if not found_any_link and URL_REGEX.search(current_text):
        found_any_link = True

    # 4. Agar postda umuman link bo'lmasa va add_if_none yoqilgan bo'lsa — qo'shib qo'yamiz
    added_default = False
    if expected and add_if_none and not verify_link_present(current_text, current_entities, expected):
        if not found_any_link:
            current_text = f"{current_text.rstrip()}\n\n{expected}"
            added_default = True
        elif replace_all:
            # Yashirin/buzilgan link tufayli kutilgan link chiqmay qolsa ham qo'shish
            current_text = f"{current_text.rstrip()}\n\n{expected}"
            added_default = True

    return LinkProcessResult(
        text=current_text,
        entities=current_entities,
        found_any_link=found_any_link,
        replaced_count=replaced_count,
        added_default_link=added_default,
        expected_link=expected,
    )


def verify_link_present(
    text: Optional[str],
    entities: Optional[List[TypeMessageEntity]],
    expected_link: str,
) -> bool:
    """Yuborilgan xabar ichida kutilgan link haqiqatan ham mavjudligini tekshiradi."""
    expected_norm = normalize_link_for_compare(expected_link)
    if not expected_norm:
        return True

    if text:
        text_lower = text.lower()
        if expected_norm in text_lower:
            return True
        for m in URL_REGEX.finditer(text):
            if normalize_link_for_compare(m.group(0)) == expected_norm:
                return True

    if entities:
        for ent in entities:
            if isinstance(ent, MessageEntityTextUrl) and ent.url:
                if expected_norm in normalize_link_for_compare(ent.url):
                    return True

    return False


def build_verified_edit_payload(
    current_text: Optional[str],
    current_entities: Optional[List[TypeMessageEntity]],
    expected_link: str,
    rules: List[Dict[str, Any]],
    replace_all: bool = True,
) -> Tuple[str, List[TypeMessageEntity]]:
    """
    Agar yuborilgan postda link chiqmay qolsa, edit_message uchun kafolatlangan matn va entity qaytaradi.
    """
    res = process_links(
        text=current_text or "",
        entities=current_entities or [],
        rules=rules,
        replace_all=replace_all,
        default_new_link=expected_link,
        add_if_none=True,
    )
    final_text = res.text
    final_entities = res.entities
    if expected_link and not verify_link_present(final_text, final_entities, expected_link):
        sep = "\n\n" if final_text.strip() else ""
        final_text = f"{final_text.rstrip()}{sep}{expected_link.strip()}"
    return final_text, final_entities


def simulate_link_replace(
    text: str,
    rules: List[Dict[str, Any]],
    replace_all: bool,
    default_new_link: str,
    add_if_none: bool,
) -> Dict[str, Any]:
    """Web App jonli sinov (preview) uchun oddiy JSON-serializable natija."""
    res = process_links(
        text=text,
        entities=[],
        rules=rules,
        replace_all=replace_all,
        default_new_link=default_new_link,
        add_if_none=add_if_none,
    )
    verified = verify_link_present(res.text, res.entities, default_new_link)
    return {
        "result_text": res.text,
        "found_any_link": res.found_any_link,
        "replaced_count": res.replaced_count,
        "added_default_link": res.added_default_link,
        "link_verified": verified,
    }

# ==========================================================================
# 4. TELETHON USERBOT (LOGIN + STRING SESSION + AVTO-QAYTA ULANISH)
# ==========================================================================

"""Telethon Userbot boshqaruvchi: Web App login (Telefon -> Kod -> 2FA), StringSession va avto-qayta ulanish."""


import asyncio
import re
from typing import Any, Awaitable, Callable, Dict, List, Optional, Tuple

from telethon import TelegramClient
from telethon.errors import (
    FloodWaitError,
    InviteHashExpiredError,
    InviteHashInvalidError,
    PasswordHashInvalidError,
    PhoneCodeExpiredError,
    PhoneCodeInvalidError,
    PhoneNumberInvalidError,
    SessionPasswordNeededError,
    UserAlreadyParticipantError,
)
from telethon.sessions import StringSession
from telethon.tl.functions.messages import CheckChatInviteRequest, ImportChatInviteRequest
from telethon.tl.types import Channel, Chat, ChatInviteAlready


INVITE_PATTERN = re.compile(
    r"(?:https?://)?t\.me/(?:\+|joinchat/)([a-zA-Z0-9_-]+)", re.IGNORECASE
)
USERNAME_PATTERN = re.compile(r"(?:https?://)?t\.me/(?:s/)?([a-zA-Z0-9_]{4,})", re.IGNORECASE)


def print_session_banner(session_str: str, user_label: str) -> None:
    """Terminalda xavfsiz StringSession kodini chiqaradi."""
    border = "=" * 72
    print(f"\n{border}")
    print(f"  TELEGRAM SESSION ULANDI: {user_label}")
    print("  SESSION_STRING (bu kodni hech kimga bermang!):")
    print(f"  {session_str}")
    print(f"{border}\n", flush=True)


def mask_session(session_str: str) -> str:
    if not session_str:
        return ""
    if len(session_str) <= 18:
        return "•" * len(session_str)
    return f"{session_str[:10]}...{session_str[-8:]}"


class UserbotManager:
    def __init__(self, cfg: Config, db: Database):
        self.cfg = cfg
        self.db = db
        self.client: Optional[TelegramClient] = None
        self.session_string: str = ""
        self.authorized: bool = False
        self.connected: bool = False
        self.connection_state: str = "disconnected"  # disconnected | connecting | connected | reconnecting | unauthorized | error
        self.last_error: str = ""
        self.me_info: Optional[Dict[str, Any]] = None
        self.reconnect_attempts: int = 0

        # Web App login jarayoni va reconnect uchun qulflar (race condition oldini olish)
        self._auth_lock = asyncio.Lock()
        self._connect_lock = asyncio.Lock()
        self._last_reconnect_ts: float = 0.0
        self._pending_client: Optional[TelegramClient] = None
        self._pending_phone: str = ""
        self._pending_phone_hash: str = ""
        self._awaiting_2fa: bool = False

        # Event handler callback va status broadcast callback
        self._on_client_ready_callbacks: List[Callable[[TelegramClient], Awaitable[None]]] = []
        self._on_state_change_callbacks: List[Callable[[Dict[str, Any]], Awaitable[None]]] = []
        self._stop_event = asyncio.Event()
        self._watchdog_task: Optional[asyncio.Task] = None

    def on_client_ready(self, cb: Callable[[TelegramClient], Awaitable[None]]) -> None:
        self._on_client_ready_callbacks.append(cb)

    def on_state_change(self, cb: Callable[[Dict[str, Any]], Awaitable[None]]) -> None:
        self._on_state_change_callbacks.append(cb)

    async def _emit_state(self) -> None:
        payload = self.get_status()
        for cb in self._on_state_change_callbacks:
            try:
                await cb(payload)
            except Exception as exc:
                logger.debug("State callback xatosi: %s", exc)

    def get_status(self) -> Dict[str, Any]:
        return {
            "authorized": self.authorized,
            "connected": self.connected,
            "state": self.connection_state,
            "last_error": self.last_error,
            "reconnect_attempts": self.reconnect_attempts,
            "awaiting_2fa": self._awaiting_2fa,
            "pending_phone": self._pending_phone if self._pending_client else "",
            "has_session_string": bool(self.session_string),
            "session_preview": mask_session(self.session_string),
            "user": self.me_info,
        }

    def _build_user_info(self, me: Any) -> Dict[str, Any]:
        first = getattr(me, "first_name", "") or ""
        last = getattr(me, "last_name", "") or ""
        full_name = f"{first} {last}".strip() or "Telegram Foydalanuvchi"
        phone = getattr(me, "phone", "") or ""
        masked_phone = f"+{phone[:4]}***{phone[-2:]}" if len(phone) >= 6 else (f"+{phone}" if phone else "")
        return {
            "id": getattr(me, "id", 0),
            "first_name": first,
            "last_name": last,
            "full_name": full_name,
            "username": getattr(me, "username", "") or "",
            "phone": masked_phone,
            "premium": bool(getattr(me, "premium", False)),
        }

    async def _load_initial_session(self) -> str:
        # 1) .env dagi SESSION_STRING
        if self.cfg.session_string:
            return self.cfg.session_string.strip()
        # 2) DB dagi saqlangan session_string
        saved = (await self.db.get_setting("session_string", "")).strip()
        return saved

    async def start(self) -> None:
        self._stop_event.clear()
        initial_session = await self._load_initial_session()
        if initial_session:
            try:
                await self._activate_session(initial_session, print_banner=False)
            except Exception as exc:
                logger.warning("Saqlangan session bilan ulanish amalga oshmadi: %s", exc)
                self.last_error = str(exc)
                self.connection_state = "unauthorized"
                self.authorized = False
                self.connected = False
                await self.db.add_log("warn", "auth", f"Saqlangan session ishlamadi: {exc}")
        else:
            self.connection_state = "unauthorized"
            self.authorized = False
            self.connected = False
            logger.info(
                "Telegram akkaunt ulanmagan. Web App orqali kiring yoki 'python main.py --login' ishlating."
            )

        await self._emit_state()
        self._watchdog_task = asyncio.create_task(self._run_watchdog())

    async def _activate_session(self, session_str: str, print_banner: bool = True) -> Dict[str, Any]:
        async with self._connect_lock:
            self.connection_state = "connecting"
            await self._emit_state()

            new_client = TelegramClient(
                StringSession(session_str),
                self.cfg.api_id,
                self.cfg.api_hash,
                auto_reconnect=True,
                connection_retries=5,
                retry_delay=2,
            )
            await new_client.connect()
            if not await new_client.is_user_authorized():
                await new_client.disconnect()
                raise RuntimeError("Session yaroqsiz yoki muddati tugagan. Qayta kiring.")

            me = await new_client.get_me()
            # Kanallar keshini yangilaymiz
            try:
                await new_client.get_dialogs(limit=100)
            except Exception as exc:
                logger.debug("Dialogs keshlash ogohlantirishi: %s", exc)

            # Eski clientni yopamiz
            if self.client and self.client is not new_client:
                try:
                    await self.client.disconnect()
                except Exception:
                    pass

            self.client = new_client
            self.session_string = new_client.session.save()
            self.me_info = self._build_user_info(me)
            self.authorized = True
            self.connected = True
            self.connection_state = "connected"
            self.reconnect_attempts = 0
            self.last_error = ""
            self._last_reconnect_ts = asyncio.get_running_loop().time()

            await self.db.set_setting("session_string", self.session_string)
            label = f"{self.me_info['full_name']} (@{self.me_info['username'] or 'username_yoq'})"
            logger.info("Telethon userbot muvaffaqiyatli ulandi: %s", label)
            await self.db.add_log("info", "auth", f"Telegram akkaunt ulandi: {label}")

            if print_banner:
                print_session_banner(self.session_string, label)

            for cb in self._on_client_ready_callbacks:
                await cb(new_client)

            await self._emit_state()
            return self.me_info

    # ------------------------------------------------------------------
    # Web App Login Wizard: Telefon -> Rasmiy kod -> 2FA parol
    # ------------------------------------------------------------------
    async def _cleanup_pending(self) -> None:
        if self._pending_client:
            try:
                await self._pending_client.disconnect()
            except Exception:
                pass
        self._pending_client = None
        self._pending_phone = ""
        self._pending_phone_hash = ""
        self._awaiting_2fa = False

    async def send_login_code(self, phone: str) -> Dict[str, Any]:
        cleaned = re.sub(r"[^\d+]", "", (phone or "").strip())
        if not cleaned.startswith("+"):
            cleaned = "+" + cleaned
        if len(cleaned) < 9:
            raise ValueError("Telefon raqam noto'g'ri formatda. Masalan: +998901234567")

        async with self._auth_lock:
            await self._cleanup_pending()
            temp = TelegramClient(StringSession(), self.cfg.api_id, self.cfg.api_hash)
            await temp.connect()
            try:
                sent = await temp.send_code_request(cleaned)
            except PhoneNumberInvalidError as exc:
                await temp.disconnect()
                raise ValueError("Telefon raqami Telegramda mavjud emas yoki noto'g'ri!") from exc
            except FloodWaitError as exc:
                await temp.disconnect()
                raise ValueError(f"Juda ko'p urinish. {exc.seconds} soniya kuting.") from exc
            except Exception:
                await temp.disconnect()
                raise

            self._pending_client = temp
            self._pending_phone = cleaned
            self._pending_phone_hash = sent.phone_code_hash
            self._awaiting_2fa = False
            await self.db.add_log("info", "auth", f"Tasdiqlash kodi yuborildi: {cleaned[:5]}***")
            await self._emit_state()
            return {"status": "code_sent", "phone": cleaned}

    async def verify_login_code(self, code: str) -> Dict[str, Any]:
        cleaned_code = re.sub(r"\D", "", (code or "").strip())
        if len(cleaned_code) < 4:
            raise ValueError("Tasdiqlash kodini to'liq kiriting.")

        async with self._auth_lock:
            if not self._pending_client or not self._pending_phone_hash:
                raise ValueError("Avval telefon raqamingizni yuborib, kod so'rang.")

            temp = self._pending_client
            try:
                await temp.sign_in(
                    phone=self._pending_phone,
                    code=cleaned_code,
                    phone_code_hash=self._pending_phone_hash,
                )
            except SessionPasswordNeededError:
                self._awaiting_2fa = True
                await self._emit_state()
                return {
                    "status": "2fa_required",
                    "message": "Ikki bosqichli tekshiruv (2FA) parolingizni kiriting.",
                }
            except PhoneCodeInvalidError as exc:
                raise ValueError("Tasdiqlash kodi noto'g'ri. Qaytadan tekshiring.") from exc
            except PhoneCodeExpiredError as exc:
                await self._cleanup_pending()
                raise ValueError("Tasdiqlash kodi muddati tugagan. Qayta kod so'rang.") from exc
            except FloodWaitError as exc:
                raise ValueError(f"Kutish kerak: {exc.seconds} soniya.") from exc

            session_str = temp.session.save()
            await self._cleanup_pending()

        user_info = await self._activate_session(session_str, print_banner=True)
        return {
            "status": "authorized",
            "user": user_info,
            "session_preview": mask_session(self.session_string),
        }

    async def verify_2fa_password(self, password: str) -> Dict[str, Any]:
        pwd = password or ""
        if not pwd:
            raise ValueError("2FA parolini kiriting.")

        async with self._auth_lock:
            if not self._pending_client or not self._awaiting_2fa:
                raise ValueError("2FA bosqichi faol emas. Qaytadan boshlang.")

            temp = self._pending_client
            try:
                await temp.sign_in(password=pwd)
            except PasswordHashInvalidError as exc:
                raise ValueError("2FA paroli noto'g'ri! Qaytadan kiriting.") from exc
            except FloodWaitError as exc:
                raise ValueError(f"Kutish kerak: {exc.seconds} soniya.") from exc

            session_str = temp.session.save()
            await self._cleanup_pending()

        user_info = await self._activate_session(session_str, print_banner=True)
        return {
            "status": "authorized",
            "user": user_info,
            "session_preview": mask_session(self.session_string),
        }

    async def connect_with_session_string(self, session_str: str) -> Dict[str, Any]:
        cleaned = (session_str or "").strip()
        if len(cleaned) < 20:
            raise ValueError("StringSession kodi noto'g'ri yoki juda qisqa.")
        async with self._auth_lock:
            await self._cleanup_pending()
        user_info = await self._activate_session(cleaned, print_banner=True)
        return {
            "status": "authorized",
            "user": user_info,
            "session_preview": mask_session(self.session_string),
        }

    async def cancel_login(self) -> None:
        async with self._auth_lock:
            await self._cleanup_pending()
        await self._emit_state()

    async def logout(self) -> None:
        async with self._auth_lock:
            await self._cleanup_pending()
            if self.client:
                try:
                    await self.client.log_out()
                except Exception:
                    try:
                        await self.client.disconnect()
                    except Exception:
                        pass
                self.client = None
            self.session_string = ""
            self.authorized = False
            self.connected = False
            self.me_info = None
            self.connection_state = "unauthorized"
            self.last_error = ""
            await self.db.set_setting("session_string", "")
            await self.db.add_log("info", "auth", "Telegram akkauntdan chiqildi.")
        await self._emit_state()

    # ------------------------------------------------------------------
    # Avto-qayta ulanish (Watchdog with exponential backoff)
    # ------------------------------------------------------------------
    async def force_reconnect(self) -> Dict[str, Any]:
        if not self.session_string:
            raise ValueError("Faol session mavjud emas. Avval akkauntga kiring.")
        if self._connect_lock.locked():
            return self.get_status()
        now = asyncio.get_running_loop().time()
        if self.connected and (now - self._last_reconnect_ts) < 3.0:
            return self.get_status()
        await self._activate_session(self.session_string, print_banner=False)
        return self.get_status()

    async def _run_watchdog(self) -> None:
        delay = self.cfg.reconnect_initial_delay
        while not self._stop_event.is_set():
            try:
                await asyncio.wait_for(self._stop_event.wait(), timeout=5.0)
                break
            except asyncio.TimeoutError:
                pass

            if not self.authorized or not self.session_string:
                continue

            if self.client and self.client.is_connected():
                if not self.connected:
                    self.connected = True
                    self.connection_state = "connected"
                    self.reconnect_attempts = 0
                    await self._emit_state()
                delay = self.cfg.reconnect_initial_delay
                continue

            # Ulanish uzilgan — avtomatik qayta ulanamiz
            self.connected = False
            self.connection_state = "reconnecting"
            self.reconnect_attempts += 1
            await self._emit_state()
            logger.warning(
                "Telethon ulanishi uzildi. %s soniyadan so'ng qayta ulaniladi (#%d)...",
                int(delay),
                self.reconnect_attempts,
            )
            await self.db.add_log(
                "warn",
                "reconnect",
                f"Aloqa uzildi. Qayta ulanish urinishi #{self.reconnect_attempts} ({int(delay)}s)",
            )

            try:
                await asyncio.wait_for(self._stop_event.wait(), timeout=delay)
                break
            except asyncio.TimeoutError:
                pass

            try:
                await self._activate_session(self.session_string, print_banner=False)
                await self.db.add_log("info", "reconnect", "Telethon avtomatik qayta ulandi!")
                delay = self.cfg.reconnect_initial_delay
            except Exception as exc:
                self.last_error = str(exc)
                self.connection_state = "error"
                logger.error("Avto-qayta ulanish xatosi: %s", exc)
                await self._emit_state()
                delay = min(delay * 2, self.cfg.reconnect_max_delay)

    async def close(self) -> None:
        self._stop_event.set()
        if self._watchdog_task:
            self._watchdog_task.cancel()
            try:
                await self._watchdog_task
            except asyncio.CancelledError:
                pass
        await self._cleanup_pending()
        if self.client and self.client.is_connected():
            await self.client.disconnect()
        self.connected = False

    # ------------------------------------------------------------------
    # Kanalni aniqlash va qo'shilish
    # ------------------------------------------------------------------
    async def resolve_and_join_channel(
        self, link_or_username: str
    ) -> Tuple[int, str, Optional[str], bool]:
        if not self.client or not self.authorized or not self.connected:
            raise RuntimeError("Avval Telegram akkauntga kiring!")

        raw = (link_or_username or "").strip()
        if not raw:
            raise ValueError("Kanal havolasi yoki username bo'sh bo'lishi mumkin emas.")

        try:
            invite_match = INVITE_PATTERN.search(raw)
            if invite_match:
                invite_hash = invite_match.group(1)
                try:
                    checked = await self.client(CheckChatInviteRequest(invite_hash))
                    if isinstance(checked, ChatInviteAlready):
                        entity = checked.chat
                    else:
                        updates = await self.client(ImportChatInviteRequest(invite_hash))
                        entity = updates.chats[0]
                except UserAlreadyParticipantError:
                    checked = await self.client(CheckChatInviteRequest(invite_hash))
                    entity = checked.chat
                except (InviteHashExpiredError, InviteHashInvalidError) as e:
                    raise ValueError("Taklif havolasi yaroqsiz yoki muddati tugagan.") from e

                chat_id = self._normalize_chat_id(entity)
                title = getattr(entity, "title", "Noma'lum kanal")
                username = getattr(entity, "username", None)
                return chat_id, title, username, username is None

            user_match = USERNAME_PATTERN.search(raw)
            target: Any = user_match.group(1) if user_match else raw.lstrip("@")
            if isinstance(target, str) and (
                target.isdigit() or (target.startswith("-") and target[1:].isdigit())
            ):
                target = int(target)

            entity = await self.client.get_entity(target)
            chat_id = self._normalize_chat_id(entity)
            title = getattr(entity, "title", str(target))
            username = getattr(entity, "username", None)
            return chat_id, title, username, username is None
        except FloodWaitError as exc:
            raise RuntimeError(f"Telegram FloodWait: {exc.seconds} soniya kuting.") from exc

    @staticmethod
    def _normalize_chat_id(entity: Any) -> int:
        raw_id = entity.id
        if isinstance(entity, Channel):
            return int(f"-100{raw_id}")
        if isinstance(entity, Chat):
            return -raw_id
        return raw_id

# ==========================================================================
# 5. POST KO'CHIRISH + ALBOM + EDIT BILAN TEKSHIRISH
# ==========================================================================

"""Post ko'chirish, albom yig'ish, aqlli link almashtirish va yuborilgandan so'ng tekshirib tahrirlash (auto-verify & edit)."""


import asyncio
from typing import Any, Awaitable, Callable, Dict, List, Optional, Set, Tuple

from telethon import TelegramClient, events
from telethon.errors import FloodWaitError, MessageNotModifiedError
from telethon.tl.types import Message as TelethonMessage, TypeMessageEntity



class PostHandler:
    def __init__(self, userbot: UserbotManager, db: Database, cfg: Config):
        self.userbot = userbot
        self.db = db
        self.cfg = cfg
        self._album_buffers: Dict[int, List[TelethonMessage]] = {}
        self._album_tasks: Dict[int, asyncio.Task] = {}
        self._inflight_messages: Set[Tuple[int, int]] = set()
        self._registered_client_id: Optional[int] = None
        self._on_post_event_callbacks: List[Callable[[Dict[str, Any]], Awaitable[None]]] = []

    def on_post_event(self, cb: Callable[[Dict[str, Any]], Awaitable[None]]) -> None:
        self._on_post_event_callbacks.append(cb)

    async def _emit_post_event(self, payload: Dict[str, Any]) -> None:
        for cb in self._on_post_event_callbacks:
            try:
                await cb(payload)
            except Exception as exc:
                logger.debug("Post event callback xatosi: %s", exc)

    async def attach_to_client(self, client: TelegramClient) -> None:
        if self._registered_client_id == id(client):
            return
        client.add_event_handler(self._on_new_message, events.NewMessage())
        self._registered_client_id = id(client)
        logger.info("PostHandler yangi Telethon clientga muvaffaqiyatli ulandi.")

    async def _on_new_message(self, event: events.NewMessage.Event) -> None:
        try:
            if await self.db.get_setting("monitoring_active", "1") != "1":
                return

            msg: TelethonMessage = event.message
            chat_id = event.chat_id
            if not chat_id or not msg or getattr(msg, "action", None) is not None:
                return

            key = (chat_id, msg.id)
            if key in self._inflight_messages:
                return

            source = await self.db.get_source_by_chat_id(chat_id)
            if not source or not source.get("is_active"):
                return

            target_chat_id = source.get("target_chat_id")
            if not target_chat_id:
                return

            if await self.db.is_post_processed(chat_id, msg.id):
                return

            if msg.grouped_id:
                gid = msg.grouped_id
                self._album_buffers.setdefault(gid, []).append(msg)
                if gid in self._album_tasks:
                    self._album_tasks[gid].cancel()
                self._album_tasks[gid] = asyncio.create_task(
                    self._flush_album_after_delay(gid, chat_id, target_chat_id)
                )
                return

            self._inflight_messages.add(key)
            try:
                await self._send_single_message(msg, chat_id, target_chat_id)
            finally:
                self._inflight_messages.discard(key)
        except Exception as exc:
            logger.exception("Yangi xabarni qayta ishlashda xatolik: %s", exc)

    async def _flush_album_after_delay(
        self, grouped_id: int, source_chat_id: int, target_chat_id: int
    ) -> None:
        try:
            await asyncio.sleep(self.cfg.album_delay)
            messages = self._album_buffers.pop(grouped_id, [])
            self._album_tasks.pop(grouped_id, None)
            if not messages:
                return

            unique_msgs = {m.id: m for m in messages}
            ordered = sorted(unique_msgs.values(), key=lambda m: m.id)
            keys = [(source_chat_id, m.id) for m in ordered]
            self._inflight_messages.update(keys)
            try:
                await self._send_album(ordered, source_chat_id, target_chat_id, grouped_id)
            finally:
                for k in keys:
                    self._inflight_messages.discard(k)
        except asyncio.CancelledError:
            pass
        except Exception as exc:
            logger.exception("Albomni yuborishda xatolik: %s", exc)

    async def _get_target_link_config(
        self, target_chat_id: int
    ) -> Tuple[List[Dict[str, Any]], bool, str, bool, bool]:
        """Qabul qiluvchi kanal uchun maxsus link sozlamalarini oladi (global fallback bilan)."""
        target = await self.db.get_target_by_chat_id(target_chat_id)
        rules = await self.db.get_link_rules(target_chat_id=target_chat_id)

        global_replace_all = (await self.db.get_setting("replace_all_links", "1")) == "1"
        global_default_link = (await self.db.get_setting("default_new_link", "")).strip()
        global_add_if_none = (await self.db.get_setting("add_link_if_none", "1")) == "1"
        global_auto_verify = (await self.db.get_setting("auto_verify_edit", "1")) == "1"

        if target:
            default_link = (target.get("default_link") or "").strip() or global_default_link
            replace_all = bool(target.get("replace_all", 1))
            add_if_none = bool(target.get("add_if_none", 1))
            auto_verify = bool(target.get("auto_verify", 1)) and global_auto_verify
        else:
            default_link = global_default_link
            replace_all = global_replace_all
            add_if_none = global_add_if_none
            auto_verify = global_auto_verify

        return rules, replace_all, default_link, add_if_none, auto_verify

    @staticmethod
    def _detect_post_type(msg: TelethonMessage) -> str:
        if msg.photo:
            return "photo"
        if msg.gif:
            return "gif"
        if msg.video:
            return "video"
        if msg.audio:
            return "audio"
        if msg.voice:
            return "voice"
        if msg.document:
            return "document"
        return "text"

    async def _verify_and_edit_if_missing(
        self,
        client: TelegramClient,
        target_chat_id: int,
        sent_msg: TelethonMessage,
        expected_link: str,
        rules: List[Dict[str, Any]],
        replace_all: bool,
        expected_text: str,
        expected_entities: List[TypeMessageEntity],
    ) -> Tuple[bool, bool, str]:
        """
        Yuborilgan postni tekshiradi. Agar kutilgan link chiqmay qolgan bo'lsa,
        avtomatik ravishda edit_message orqali linkni qo'yib qo'yadi.
        Qaytaradi: (link_verified, was_edited, final_text)
        """
        if not expected_link:
            return True, False, sent_msg.message or expected_text

        # Telegram serverida xabar matni va entity lar to'liq shakllanishi uchun qisqa pauza
        actual_msg = sent_msg
        if verify_link_present(actual_msg.message, actual_msg.entities, expected_link):
            return True, False, actual_msg.message or expected_text

        # Qayta olib tekshirib ko'ramiz
        try:
            await asyncio.sleep(0.7)
            fetched = await client.get_messages(target_chat_id, ids=sent_msg.id)
            if fetched:
                actual_msg = fetched
        except Exception as exc:
            logger.debug("Tekshirish uchun xabarni olishda ogohlantirish: %s", exc)

        if verify_link_present(actual_msg.message, actual_msg.entities, expected_link):
            return True, False, actual_msg.message or expected_text

        # Link haqiqatan chiqmay qolgan — edit orqali tuzatamiz!
        base_text = actual_msg.message or expected_text or ""
        base_entities = actual_msg.entities if actual_msg.message else expected_entities
        fixed_text, fixed_entities = build_verified_edit_payload(
            current_text=base_text,
            current_entities=base_entities,
            expected_link=expected_link,
            rules=rules,
            replace_all=replace_all,
        )

        # Telegram media caption chegarasi (1024 belgi)dan oshib ketmasligi uchun xavfsiz qisqartirish
        is_media = bool(
            sent_msg.photo or sent_msg.video or sent_msg.document or sent_msg.gif or sent_msg.audio or sent_msg.voice
        )
        max_len = 1024 if is_media else 4096
        if len(fixed_text) > max_len and expected_link:
            suffix = f"\n\n{expected_link.strip()}"
            keep = max(0, max_len - len(suffix) - 3)
            fixed_text = f"{fixed_text[:keep].rstrip()}...{suffix}"
            fixed_entities = []

        try:
            await client.edit_message(
                target_chat_id,
                sent_msg.id,
                fixed_text,
                formatting_entities=fixed_entities or None,
                link_preview=bool(fixed_text) if not is_media else None,
            )
            logger.info(
                "Link chiqmagani aniqlandi va edit orqali tuzatildi: target=%s msg=%s",
                target_chat_id,
                sent_msg.id,
            )
            await self.db.add_log(
                "warn",
                "verify_edit",
                f"Post #{sent_msg.id} da link chiqmagan edi — edit orqali qo'yildi ({expected_link})",
            )
            return True, True, fixed_text
        except MessageNotModifiedError:
            return True, False, fixed_text
        except Exception as exc:
            logger.error("Linkni edit orqali qo'yishda xatolik: %s", exc)
            await self.db.add_log(
                "error",
                "verify_edit",
                f"Post #{sent_msg.id} ni tahrirlashda xato: {exc}",
            )
            return False, False, actual_msg.message or expected_text

    async def _send_single_message(
        self, msg: TelethonMessage, source_chat_id: int, target_chat_id: int
    ) -> None:
        client = self.userbot.client
        if not client or not self.userbot.connected:
            return

        rules, replace_all, default_link, add_if_none, auto_verify = (
            await self._get_target_link_config(target_chat_id)
        )
        raw_text = msg.message or ""
        proc = process_links(
            raw_text, msg.entities, rules, replace_all, default_link, add_if_none
        )
        post_type = self._detect_post_type(msg)

        # Media caption (1024) va oddiy matn (4096) limitlaridan oshishdan himoya
        max_len = 4096 if post_type == "text" else 1024
        if len(proc.text) > max_len and default_link and add_if_none:
            suffix = f"\n\n{default_link.strip()}"
            keep = max(0, max_len - len(suffix) - 3)
            proc.text = f"{proc.text[:keep].rstrip()}...{suffix}"
            proc.entities = []

        for attempt in range(1, self.cfg.max_retries + 1):
            try:
                if post_type == "text":
                    if not proc.text:
                        return
                    sent_msg = await client.send_message(
                        target_chat_id,
                        proc.text,
                        formatting_entities=proc.entities or None,
                        link_preview=bool(proc.text),
                    )
                else:
                    sent_msg = await client.send_file(
                        target_chat_id,
                        file=msg.media,
                        caption=proc.text or None,
                        formatting_entities=proc.entities or None,
                    )

                link_verified = verify_link_present(
                    sent_msg.message, sent_msg.entities, default_link
                )
                was_edited = False
                final_preview = proc.text

                if auto_verify and default_link:
                    link_verified, was_edited, final_preview = (
                        await self._verify_and_edit_if_missing(
                            client=client,
                            target_chat_id=target_chat_id,
                            sent_msg=sent_msg,
                            expected_link=default_link,
                            rules=rules,
                            replace_all=replace_all,
                            expected_text=proc.text,
                            expected_entities=proc.entities,
                        )
                    )

                await self.db.log_post(
                    source_chat_id=source_chat_id,
                    source_msg_id=msg.id,
                    target_chat_id=target_chat_id,
                    grouped_id=None,
                    post_type=post_type,
                    caption_preview=final_preview,
                    status="success",
                    target_msg_id=sent_msg.id,
                    was_edited=was_edited,
                    link_verified=link_verified,
                    replaced_count=proc.replaced_count + (1 if proc.added_default_link else 0),
                )
                await self._emit_post_event(
                    {
                        "type": "post_processed",
                        "status": "success",
                        "post_type": post_type,
                        "was_edited": was_edited,
                        "link_verified": link_verified,
                    }
                )
                return
            except FloodWaitError as exc:
                logger.warning("FloodWait %s soniya kutilmoqda...", exc.seconds)
                await asyncio.sleep(exc.seconds + 1)
            except Exception as exc:
                logger.error(
                    "Post yuborishda xatolik (urinish %d/%d): %s",
                    attempt,
                    self.cfg.max_retries,
                    exc,
                )
                if attempt == self.cfg.max_retries:
                    await self.db.log_post(
                        source_chat_id=source_chat_id,
                        source_msg_id=msg.id,
                        target_chat_id=target_chat_id,
                        grouped_id=None,
                        post_type=post_type,
                        caption_preview=proc.text,
                        status="error",
                        error_msg=str(exc),
                    )
                    await self.db.add_log("error", "post", f"Post yuborilmadi: {exc}")
                    await self._emit_post_event({"type": "post_processed", "status": "error"})

    async def _send_album(
        self,
        messages: List[TelethonMessage],
        source_chat_id: int,
        target_chat_id: int,
        grouped_id: int,
    ) -> None:
        client = self.userbot.client
        if not client or not self.userbot.connected:
            return

        rules, replace_all, default_link, add_if_none, auto_verify = (
            await self._get_target_link_config(target_chat_id)
        )
        files = [
            m.media
            for m in messages
            if (m.photo or m.video or m.document or m.gif or m.audio or m.voice) and m.media
        ]
        if not files:
            return

        caption_text = ""
        caption_entities: List[TypeMessageEntity] = []
        replaced_count = 0
        added_default = False

        for m in messages:
            if m.message:
                proc = process_links(
                    m.message, m.entities, rules, replace_all, default_link, add_if_none
                )
                caption_text = proc.text
                caption_entities = proc.entities
                replaced_count = proc.replaced_count
                added_default = proc.added_default_link
                break

        if not caption_text and add_if_none and default_link:
            caption_text = default_link
            added_default = True

        for attempt in range(1, self.cfg.max_retries + 1):
            try:
                sent_result = await client.send_file(
                    target_chat_id,
                    file=files,
                    caption=caption_text or None,
                    formatting_entities=caption_entities or None,
                )
                sent_list = sent_result if isinstance(sent_result, list) else [sent_result]
                caption_msg = sent_list[0] if sent_list else None

                link_verified = True
                was_edited = False
                final_preview = caption_text

                if auto_verify and default_link and caption_msg is not None:
                    # Albomda caption odatda 1-chi xabarda bo'ladi
                    has_any_link = any(
                        verify_link_present(sm.message, sm.entities, default_link)
                        for sm in sent_list
                    )
                    if not has_any_link:
                        link_verified, was_edited, final_preview = (
                            await self._verify_and_edit_if_missing(
                                client=client,
                                target_chat_id=target_chat_id,
                                sent_msg=caption_msg,
                                expected_link=default_link,
                                rules=rules,
                                replace_all=replace_all,
                                expected_text=caption_text,
                                expected_entities=caption_entities,
                            )
                        )

                for idx, m in enumerate(messages):
                    await self.db.log_post(
                        source_chat_id=source_chat_id,
                        source_msg_id=m.id,
                        target_chat_id=target_chat_id,
                        grouped_id=grouped_id,
                        post_type="album",
                        caption_preview=final_preview,
                        status="success",
                        target_msg_id=sent_list[idx].id if idx < len(sent_list) else None,
                        was_edited=was_edited if idx == 0 else False,
                        link_verified=link_verified,
                        replaced_count=(replaced_count + (1 if added_default else 0)) if idx == 0 else 0,
                    )
                await self._emit_post_event(
                    {
                        "type": "post_processed",
                        "status": "success",
                        "post_type": "album",
                        "was_edited": was_edited,
                        "link_verified": link_verified,
                    }
                )
                return
            except FloodWaitError as exc:
                logger.warning("Albom FloodWait %s soniya...", exc.seconds)
                await asyncio.sleep(exc.seconds + 1)
            except Exception as exc:
                logger.error(
                    "Albom yuborishda xatolik (urinish %d/%d): %s",
                    attempt,
                    self.cfg.max_retries,
                    exc,
                )
                if attempt == self.cfg.max_retries:
                    for m in messages:
                        await self.db.log_post(
                            source_chat_id=source_chat_id,
                            source_msg_id=m.id,
                            target_chat_id=target_chat_id,
                            grouped_id=grouped_id,
                            post_type="album",
                            caption_preview=caption_text,
                            status="error",
                            error_msg=str(exc),
                        )
                    await self.db.add_log("error", "album", f"Albom yuborilmadi: {exc}")
                    await self._emit_post_event({"type": "post_processed", "status": "error"})

# ==========================================================================
# 6. AIOHTTP WEB APP SERVER + REST API + WEBSOCKET
# ==========================================================================

"""aiohttp REST API + WebSocket jonli yangilanishlar + Telegram Web App static server."""


import asyncio
import hashlib
import hmac
import json
import time
import urllib.parse
from typing import Any, Dict, Optional, Set

from aiohttp import WSMsgType, web



def verify_telegram_init_data(init_data: str, bot_token: str, admin_id: int) -> bool:
    """Telegram WebApp initData ni HMAC-SHA256 orqali xavfsiz tekshiradi."""
    if not init_data or not bot_token:
        return False
    try:
        parsed = dict(urllib.parse.parse_qsl(init_data, keep_blank_values=True))
        received_hash = parsed.pop("hash", "")
        if not received_hash:
            return False

        data_check_string = "\n".join(
            f"{k}={v}" for k, v in sorted(parsed.items(), key=lambda x: x[0])
        )
        secret_key = hmac.new(
            b"WebAppData", bot_token.encode("utf-8"), hashlib.sha256
        ).digest()
        calculated_hash = hmac.new(
            secret_key, data_check_string.encode("utf-8"), hashlib.sha256
        ).hexdigest()
        if not hmac.compare_digest(calculated_hash, received_hash):
            return False

        # Admin ID mosligini tekshirish
        if admin_id:
            user_raw = parsed.get("user", "")
            if not user_raw:
                return False
            user_obj = json.loads(user_raw)
            if int(user_obj.get("id", 0)) != admin_id:
                return False
        return True
    except Exception:
        return False


class WebSocketHub:
    def __init__(self) -> None:
        self._clients: Set[web.WebSocketResponse] = set()

    def add(self, ws: web.WebSocketResponse) -> None:
        self._clients.add(ws)

    def discard(self, ws: web.WebSocketResponse) -> None:
        self._clients.discard(ws)

    async def broadcast(self, event_type: str, data: Dict[str, Any]) -> None:
        if not self._clients:
            return
        payload = json.dumps({"event": event_type, "data": data}, ensure_ascii=False)
        stale: Set[web.WebSocketResponse] = set()
        for ws in list(self._clients):
            if ws.closed:
                stale.add(ws)
                continue
            try:
                await ws.send_str(payload)
            except Exception:
                stale.add(ws)
        for ws in stale:
            self._clients.discard(ws)

    async def close_all(self) -> None:
        for ws in list(self._clients):
            try:
                await ws.close()
            except Exception:
                pass
        self._clients.clear()


def _json_ok(data: Any = None, **extra: Any) -> web.Response:
    body: Dict[str, Any] = {"ok": True}
    if data is not None:
        body["data"] = data
    body.update(extra)
    return web.json_response(body)


def _json_err(message: str, status: int = 400) -> web.Response:
    return web.json_response({"ok": False, "error": message}, status=status)


def create_web_app(
    cfg: Config,
    db: Database,
    userbot: UserbotManager,
    post_handler: PostHandler,
    ws_hub: WebSocketHub,
    started_at: float,
) -> web.Application:
    def _is_authorized_request(request: web.Request) -> bool:
        if not cfg.require_tg_auth:
            return True
        admin_key = request.headers.get("X-Admin-Key", "") or request.query.get("key", "")
        if cfg.admin_access_key and hmac.compare_digest(admin_key, cfg.admin_access_key):
            return True
        init_data = request.headers.get("X-Telegram-Init-Data", "") or request.query.get("initData", "")
        return verify_telegram_init_data(init_data, cfg.bot_token, cfg.admin_id)

    @web.middleware
    async def auth_and_error_middleware(request: web.Request, handler):
        if request.path.startswith("/api/") and request.path != "/api/health":
            if not _is_authorized_request(request):
                return _json_err("Ruxsat berilmadi! Telegram Web App orqali oching.", 401)
        try:
            resp = await handler(request)
        except web.HTTPException:
            # 404/401/304 kabi HTTP holatlarini 500 qilib yubormaslik uchun qayta uzatamiz
            raise
        except json.JSONDecodeError:
            return _json_err("Noto'g'ri JSON so'rov.", 400)
        except ValueError as exc:
            return _json_err(str(exc), 400)
        except RuntimeError as exc:
            return _json_err(str(exc), 409)
        except Exception as exc:
            logger.exception("API xatolik (%s %s): %s", request.method, request.path, exc)
            return _json_err(f"Ichki server xatosi: {exc}", 500)

        if request.path.startswith("/api/"):
            resp.headers["Cache-Control"] = "no-store"
        elif request.path == "/" or request.path.startswith("/static/"):
            resp.headers["Cache-Control"] = "no-cache"
        return resp

    app = web.Application(middlewares=[auth_and_error_middleware])

    async def build_full_state() -> Dict[str, Any]:
        stats = await db.get_stats()
        targets = await db.get_target_channels()
        sources = await db.get_source_channels()
        rules = await db.get_link_rules()
        recent = await db.get_recent_posts(25)
        logs = await db.get_logs(40)
        settings = {
            "monitoring_active": (await db.get_setting("monitoring_active", "1")) == "1",
            "replace_all_links": (await db.get_setting("replace_all_links", "1")) == "1",
            "add_link_if_none": (await db.get_setting("add_link_if_none", "1")) == "1",
            "auto_verify_edit": (await db.get_setting("auto_verify_edit", "1")) == "1",
            "default_new_link": await db.get_setting("default_new_link", ""),
            "max_sources_per_target": cfg.max_sources_per_target,
        }
        return {
            "auth": userbot.get_status(),
            "stats": stats,
            "targets": targets,
            "sources": sources,
            "rules": rules,
            "recent_posts": recent,
            "logs": logs,
            "settings": settings,
            "uptime_sec": int(time.time() - started_at),
            "server_time": time.strftime("%Y-%m-%d %H:%M:%S"),
        }

    # ------------------------------------------------------------------
    # Health & Bootstrap
    # ------------------------------------------------------------------
    async def api_health(_: web.Request) -> web.Response:
        return _json_ok(
            {
                "status": "ok",
                "userbot_connected": userbot.connected,
                "userbot_authorized": userbot.authorized,
                "uptime_sec": int(time.time() - started_at),
            }
        )

    async def api_bootstrap(_: web.Request) -> web.Response:
        return _json_ok(await build_full_state())

    async def api_stats(_: web.Request) -> web.Response:
        return _json_ok(
            {
                "stats": await db.get_stats(),
                "auth": userbot.get_status(),
                "recent_posts": await db.get_recent_posts(25),
                "uptime_sec": int(time.time() - started_at),
            }
        )

    # ------------------------------------------------------------------
    # WebSocket (Jonli statistika & status)
    # ------------------------------------------------------------------
    async def ws_handler(request: web.Request) -> web.WebSocketResponse:
        if cfg.require_tg_auth and not _is_authorized_request(request):
            raise web.HTTPUnauthorized(text="Unauthorized")

        ws = web.WebSocketResponse(heartbeat=25.0)
        await ws.prepare(request)
        ws_hub.add(ws)
        try:
            await ws.send_str(
                json.dumps(
                    {"event": "hello", "data": {"auth": userbot.get_status()}},
                    ensure_ascii=False,
                )
            )
            async for msg in ws:
                if msg.type == WSMsgType.TEXT:
                    if msg.data == "ping":
                        await ws.send_str(json.dumps({"event": "pong", "data": {}}))
                elif msg.type == WSMsgType.ERROR:
                    break
        finally:
            ws_hub.discard(ws)
        return ws

    # ------------------------------------------------------------------
    # Telegram Login & Session API (Telefon -> Kod -> 2FA / Session String)
    # ------------------------------------------------------------------
    async def api_auth_status(_: web.Request) -> web.Response:
        return _json_ok(userbot.get_status())

    async def api_auth_send_code(request: web.Request) -> web.Response:
        body = await request.json()
        res = await userbot.send_login_code(body.get("phone", ""))
        return _json_ok(res)

    async def api_auth_verify_code(request: web.Request) -> web.Response:
        body = await request.json()
        res = await userbot.verify_login_code(body.get("code", ""))
        await ws_hub.broadcast("state_refresh", {})
        return _json_ok(res)

    async def api_auth_verify_2fa(request: web.Request) -> web.Response:
        body = await request.json()
        res = await userbot.verify_2fa_password(body.get("password", ""))
        await ws_hub.broadcast("state_refresh", {})
        return _json_ok(res)

    async def api_auth_session_string(request: web.Request) -> web.Response:
        body = await request.json()
        res = await userbot.connect_with_session_string(body.get("session_string", ""))
        await ws_hub.broadcast("state_refresh", {})
        return _json_ok(res)

    async def api_auth_cancel(_: web.Request) -> web.Response:
        await userbot.cancel_login()
        return _json_ok({"status": "cancelled"})

    async def api_auth_logout(_: web.Request) -> web.Response:
        await userbot.logout()
        await ws_hub.broadcast("state_refresh", {})
        return _json_ok({"status": "logged_out"})

    async def api_auth_export_session(_: web.Request) -> web.Response:
        if not userbot.session_string:
            return _json_err("Faol session mavjud emas.", 404)
        return _json_ok({"session_string": userbot.session_string})

    async def api_auth_reconnect(_: web.Request) -> web.Response:
        status = await userbot.force_reconnect()
        await ws_hub.broadcast("state_refresh", {})
        return _json_ok(status)

    # ------------------------------------------------------------------
    # Target Channels (Qabul qiluvchi kanallar)
    # ------------------------------------------------------------------
    async def api_get_targets(_: web.Request) -> web.Response:
        return _json_ok(await db.get_target_channels())

    async def api_add_target(request: web.Request) -> web.Response:
        body = await request.json()
        link = (body.get("link") or "").strip()
        default_link = (body.get("default_link") or "").strip()
        if not link:
            return _json_err("Kanal havolasi yoki @username kiriting.")

        chat_id, title, username, is_private = await userbot.resolve_and_join_channel(link)
        await db.add_target_channel(chat_id, title, username, link, is_private, default_link)
        await db.add_log("info", "channel", f"Qabul qiluvchi kanal qo'shildi: {title}")
        await ws_hub.broadcast("state_refresh", {})
        return _json_ok(
            {"chat_id": chat_id, "title": title, "username": username, "is_private": is_private}
        )

    async def api_update_target(request: web.Request) -> web.Response:
        chat_id = int(request.match_info["chat_id"])
        body = await request.json()
        updated = await db.update_target_settings(
            chat_id=chat_id,
            default_link=body.get("default_link") if "default_link" in body else None,
            replace_all=bool(body["replace_all"]) if "replace_all" in body else None,
            add_if_none=bool(body["add_if_none"]) if "add_if_none" in body else None,
            auto_verify=bool(body["auto_verify"]) if "auto_verify" in body else None,
        )
        if not updated:
            return _json_err("Kanal topilmadi.", 404)
        await db.add_log("info", "settings", f"Kanal link sozlamasi yangilandi: {updated['title']}")
        await ws_hub.broadcast("state_refresh", {})
        return _json_ok(updated)

    async def api_delete_target(request: web.Request) -> web.Response:
        chat_id = int(request.match_info["chat_id"])
        await db.delete_target_channel(chat_id)
        await db.add_log("info", "channel", f"Qabul qiluvchi kanal o'chirildi: {chat_id}")
        await ws_hub.broadcast("state_refresh", {})
        return _json_ok({"deleted": chat_id})

    # ------------------------------------------------------------------
    # Source Channels (20–30 tagacha ommaviy qo'shish bilan)
    # ------------------------------------------------------------------
    async def api_get_sources(request: web.Request) -> web.Response:
        target_raw = request.query.get("target_chat_id")
        target_id = int(target_raw) if target_raw else None
        return _json_ok(await db.get_source_channels(target_chat_id=target_id))

    async def api_add_sources(request: web.Request) -> web.Response:
        body = await request.json()
        target_raw = body.get("target_chat_id")
        if not target_raw:
            return _json_err("Avval qabul qiluvchi kanalni tanlang!")
        target_chat_id = int(target_raw)

        target = await db.get_target_by_chat_id(target_chat_id)
        if not target:
            return _json_err("Tanlangan qabul qiluvchi kanal topilmadi.", 404)

        raw_links = body.get("links")
        if isinstance(raw_links, str):
            items = [x.strip() for x in raw_links.replace(",", "\n").splitlines() if x.strip()]
        elif isinstance(raw_links, list):
            items = [str(x).strip() for x in raw_links if str(x).strip()]
        else:
            single = str(body.get("link", "")).strip()
            items = [single] if single else []

        if not items:
            return _json_err("Kamida bitta manba kanal havolasini kiriting.")

        # Dublikatlarni olib tashlash
        seen = set()
        unique_items = []
        for it in items:
            key = it.lower()
            if key not in seen:
                seen.add(key)
                unique_items.append(it)

        current_count = await db.count_sources_for_target(target_chat_id)
        remaining = max(0, cfg.max_sources_per_target - current_count)
        if remaining == 0:
            return _json_err(
                f"Bu kanal uchun maksimal limit ({cfg.max_sources_per_target} ta manba kanal) to'lgan."
            )

        added = []
        errors = []
        skipped_limit = 0

        for idx, link in enumerate(unique_items):
            if len(added) >= remaining:
                skipped_limit += 1
                continue
            try:
                chat_id, title, username, is_private = await userbot.resolve_and_join_channel(link)
                if chat_id == target_chat_id:
                    errors.append({"link": link, "error": "Qabul qiluvchi kanalni manba qilib bo'lmaydi."})
                    continue
                await db.add_source_channel(
                    chat_id, title, username, link, is_private, target_chat_id
                )
                added.append(
                    {
                        "chat_id": chat_id,
                        "title": title,
                        "username": username,
                        "is_private": is_private,
                        "link": link,
                    }
                )
                if idx < len(unique_items) - 1 and len(unique_items) > 1:
                    await asyncio.sleep(0.35)
            except Exception as exc:
                errors.append({"link": link, "error": str(exc)})

        if added:
            await db.add_log(
                "info",
                "channel",
                f"{target['title']} kanaliga {len(added)} ta manba kanal qo'shildi.",
            )
            await ws_hub.broadcast("state_refresh", {})

        return _json_ok(
            {
                "added": added,
                "errors": errors,
                "skipped_limit": skipped_limit,
                "total_for_target": await db.count_sources_for_target(target_chat_id),
                "max_limit": cfg.max_sources_per_target,
            }
        )

    async def api_toggle_source(request: web.Request) -> web.Response:
        chat_id = int(request.match_info["chat_id"])
        body = await request.json()
        is_active = bool(body.get("is_active", True))
        await db.set_source_active(chat_id, is_active)
        await ws_hub.broadcast("state_refresh", {})
        return _json_ok({"chat_id": chat_id, "is_active": is_active})

    async def api_bind_source(request: web.Request) -> web.Response:
        chat_id = int(request.match_info["chat_id"])
        body = await request.json()
        target_chat_id = int(body["target_chat_id"])
        await db.bind_source_to_target(chat_id, target_chat_id)
        await ws_hub.broadcast("state_refresh", {})
        return _json_ok({"chat_id": chat_id, "target_chat_id": target_chat_id})

    async def api_delete_source(request: web.Request) -> web.Response:
        chat_id = int(request.match_info["chat_id"])
        await db.delete_source_channel(chat_id)
        await db.add_log("info", "channel", f"Manba kanal o'chirildi: {chat_id}")
        await ws_hub.broadcast("state_refresh", {})
        return _json_ok({"deleted": chat_id})

    # ------------------------------------------------------------------
    # Link Rules & Live Simulator
    # ------------------------------------------------------------------
    async def api_get_rules(_: web.Request) -> web.Response:
        return _json_ok(await db.get_link_rules())

    async def api_add_rule(request: web.Request) -> web.Response:
        body = await request.json()
        old_url = (body.get("old_url") or "").strip()
        new_url = (body.get("new_url") or "").strip()
        target_raw = body.get("target_chat_id")
        target_chat_id = int(target_raw) if target_raw not in (None, "", "all") else None
        if not old_url or not new_url:
            return _json_err("Eski va yangi linkni to'liq kiriting.")
        await db.add_link_rule(old_url, new_url, target_chat_id=target_chat_id)
        await db.add_log("info", "links", f"Link qoidasi qo'shildi: {old_url} -> {new_url}")
        await ws_hub.broadcast("state_refresh", {})
        return _json_ok({"old_url": old_url, "new_url": new_url, "target_chat_id": target_chat_id})

    async def api_delete_rule(request: web.Request) -> web.Response:
        rule_id = int(request.match_info["rule_id"])
        await db.delete_link_rule(rule_id)
        await ws_hub.broadcast("state_refresh", {})
        return _json_ok({"deleted": rule_id})

    async def api_simulate_link(request: web.Request) -> web.Response:
        body = await request.json()
        sample_text = str(body.get("text", ""))
        target_raw = body.get("target_chat_id")
        target_id = int(target_raw) if target_raw not in (None, "", "all") else None

        rules = await db.get_link_rules(target_chat_id=target_id)
        if target_id:
            target = await db.get_target_by_chat_id(target_id)
            default_link = (target.get("default_link") if target else "") or await db.get_setting(
                "default_new_link", ""
            )
            replace_all = bool(target.get("replace_all", 1)) if target else True
            add_if_none = bool(target.get("add_if_none", 1)) if target else True
        else:
            default_link = await db.get_setting("default_new_link", "")
            replace_all = (await db.get_setting("replace_all_links", "1")) == "1"
            add_if_none = (await db.get_setting("add_link_if_none", "1")) == "1"

        if body.get("override_link"):
            default_link = str(body["override_link"]).strip()

        res = simulate_link_replace(sample_text, rules, replace_all, default_link, add_if_none)
        res["expected_link"] = default_link
        return _json_ok(res)

    # ------------------------------------------------------------------
    # Global Settings & Logs
    # ------------------------------------------------------------------
    async def api_update_settings(request: web.Request) -> web.Response:
        body = await request.json()
        allowed_bools = {
            "monitoring_active",
            "replace_all_links",
            "add_link_if_none",
            "auto_verify_edit",
        }
        for key in allowed_bools:
            if key in body:
                await db.set_setting(key, "1" if body[key] else "0")
        if "default_new_link" in body:
            await db.set_setting("default_new_link", str(body["default_new_link"]).strip())

        await db.add_log("info", "settings", "Global sozlamalar yangilandi.")
        await ws_hub.broadcast("state_refresh", {})
        return _json_ok(
            {
                "monitoring_active": (await db.get_setting("monitoring_active", "1")) == "1",
                "replace_all_links": (await db.get_setting("replace_all_links", "1")) == "1",
                "add_link_if_none": (await db.get_setting("add_link_if_none", "1")) == "1",
                "auto_verify_edit": (await db.get_setting("auto_verify_edit", "1")) == "1",
                "default_new_link": await db.get_setting("default_new_link", ""),
            }
        )

    async def api_get_logs(_: web.Request) -> web.Response:
        return _json_ok(await db.get_logs(60))

    # ------------------------------------------------------------------
    # Routes
    # ------------------------------------------------------------------
    app.router.add_get("/api/health", api_health)
    app.router.add_get("/api/bootstrap", api_bootstrap)
    app.router.add_get("/api/stats", api_stats)
    app.router.add_get("/ws", ws_handler)

    app.router.add_get("/api/auth/status", api_auth_status)
    app.router.add_post("/api/auth/send-code", api_auth_send_code)
    app.router.add_post("/api/auth/verify-code", api_auth_verify_code)
    app.router.add_post("/api/auth/verify-2fa", api_auth_verify_2fa)
    app.router.add_post("/api/auth/session-string", api_auth_session_string)
    app.router.add_post("/api/auth/cancel", api_auth_cancel)
    app.router.add_post("/api/auth/logout", api_auth_logout)
    app.router.add_post("/api/auth/export-session", api_auth_export_session)
    app.router.add_post("/api/auth/reconnect", api_auth_reconnect)

    app.router.add_get("/api/targets", api_get_targets)
    app.router.add_post("/api/targets", api_add_target)
    app.router.add_patch("/api/targets/{chat_id}", api_update_target)
    app.router.add_delete("/api/targets/{chat_id}", api_delete_target)

    app.router.add_get("/api/sources", api_get_sources)
    app.router.add_post("/api/sources", api_add_sources)
    app.router.add_patch("/api/sources/{chat_id}/toggle", api_toggle_source)
    app.router.add_patch("/api/sources/{chat_id}/bind", api_bind_source)
    app.router.add_delete("/api/sources/{chat_id}", api_delete_source)

    app.router.add_get("/api/rules", api_get_rules)
    app.router.add_post("/api/rules", api_add_rule)
    app.router.add_delete("/api/rules/{rule_id}", api_delete_rule)
    app.router.add_post("/api/links/simulate", api_simulate_link)

    app.router.add_patch("/api/settings", api_update_settings)
    app.router.add_get("/api/logs", api_get_logs)

    # Static Web App fayllari va SVG favicon
    async def serve_index(_: web.Request) -> web.FileResponse:
        return web.FileResponse(INDEX_HTML_PATH)

    async def serve_favicon(_: web.Request) -> web.Response:
        svg = (
            '<svg xmlns="http://www.w3.org/2000/svg" viewBox="0 0 64 64">'
            '<defs><linearGradient id="g" x1="0" y1="0" x2="1" y2="1">'
            '<stop offset="0" stop-color="#38bdf8"/><stop offset="1" stop-color="#6366f1"/>'
            '</linearGradient></defs>'
            '<rect width="64" height="64" rx="18" fill="url(#g)"/>'
            '<g stroke="#fff" stroke-width="4" stroke-linecap="round">'
            '<path d="M32 12v40M12 32h40M18 18l28 28M46 18L18 46"/>'
            '</g></svg>'
        )
        return web.Response(
            text=svg,
            content_type="image/svg+xml",
            headers={"Cache-Control": "public, max-age=86400"},
        )

    app.router.add_get("/", serve_index)
    app.router.add_get("/favicon.ico", serve_favicon)
    # Bitta index.html ishlatilgani uchun alohida /static papka kerak emas

    return app

# ==========================================================================
# 7. AIOGRAM 3 BOSHQARUV BOTI
# ==========================================================================

"""Aiogram 3 bot: Web App tugmasi va qisqa Telegram admin boshqaruvi."""


from typing import Optional

from aiogram import F, Router
from aiogram.exceptions import TelegramBadRequest
from aiogram.filters import CommandStart
from aiogram.types import (
    CallbackQuery,
    InlineKeyboardButton,
    InlineKeyboardMarkup,
    Message,
    WebAppInfo,
)



def _main_kb(cfg: Config, monitoring: bool) -> InlineKeyboardMarkup:
    rows = []
    if cfg.webapp_url.startswith("https://"):
        rows.append(
            [
                InlineKeyboardButton(
                    text="❄️ Web App Panelni ochish",
                    web_app=WebAppInfo(url=cfg.webapp_url),
                )
            ]
        )
    mon_btn = (
        InlineKeyboardButton(text="⏸ Monitoringni to'xtatish", callback_data="mon_stop")
        if monitoring
        else InlineKeyboardButton(text="▶️ Monitoringni boshlash", callback_data="mon_start")
    )
    rows.append([mon_btn])
    rows.append(
        [
            InlineKeyboardButton(text="📊 Jonli statistika", callback_data="stats"),
            InlineKeyboardButton(text="🔄 Qayta ulash", callback_data="reconnect"),
        ]
    )
    return InlineKeyboardMarkup(inline_keyboard=rows)


async def _safe_edit(
    call: CallbackQuery, text: str, reply_markup: Optional[InlineKeyboardMarkup] = None
) -> None:
    if not call.message:
        return
    try:
        await call.message.edit_text(text, reply_markup=reply_markup, parse_mode="HTML")
    except TelegramBadRequest as exc:
        if "message is not modified" not in str(exc).lower():
            raise


def create_bot_router(cfg: Config, db: Database, userbot: UserbotManager) -> Router:
    router = Router()

    def is_admin(user_id: Optional[int]) -> bool:
        if not cfg.admin_id:
            return True
        return user_id == cfg.admin_id

    @router.message(CommandStart())
    async def cmd_start(message: Message) -> None:
        if not message.from_user or not is_admin(message.from_user.id):
            return
        monitoring = (await db.get_setting("monitoring_active", "1")) == "1"
        auth = userbot.get_status()
        tg_status = (
            f"🟢 Ulangan ({auth['user']['full_name']})"
            if auth["connected"] and auth["user"]
            else "🟡 Akkauntga kirish kutilmoqda"
        )
        mon_status = "🟢 FAOL" if monitoring else "🔴 TO'XTATILGAN"
        url_note = (
            f"\nWeb App manzili: <code>{cfg.webapp_url}</code>"
            if not cfg.webapp_url.startswith("https://")
            else ""
        )
        await message.answer(
            "<b>❄️ AUTO POST MANAGER PRO</b>\n\n"
            f"• Telegram session: {tg_status}\n"
            f"• Monitoring: <b>{mon_status}</b>"
            f"{url_note}\n\n"
            "Boshqarish uchun Web App panelini oching:",
            reply_markup=_main_kb(cfg, monitoring),
            parse_mode="HTML",
        )

    @router.callback_query(F.data == "mon_start")
    async def cb_mon_start(call: CallbackQuery) -> None:
        if not is_admin(call.from_user.id):
            return
        await db.set_setting("monitoring_active", "1")
        await _safe_edit(
            call,
            "<b>❄️ AUTO POST MANAGER PRO</b>\n\nMonitoring holati: <b>🟢 FAOL</b>",
            reply_markup=_main_kb(cfg, True),
        )
        await call.answer("Monitoring yoqildi")

    @router.callback_query(F.data == "mon_stop")
    async def cb_mon_stop(call: CallbackQuery) -> None:
        if not is_admin(call.from_user.id):
            return
        await db.set_setting("monitoring_active", "0")
        await _safe_edit(
            call,
            "<b>❄️ AUTO POST MANAGER PRO</b>\n\nMonitoring holati: <b>🔴 TO'XTATILGAN</b>",
            reply_markup=_main_kb(cfg, False),
        )
        await call.answer("Monitoring to'xtatildi")

    @router.callback_query(F.data == "stats")
    async def cb_stats(call: CallbackQuery) -> None:
        if not is_admin(call.from_user.id):
            return
        st = await db.get_stats()
        txt = (
            "<b>📊 JONLI STATISTIKA</b>\n\n"
            f"• Qabul qiluvchi kanallar: <b>{st['targets']}</b>\n"
            f"• Manba kanallar: <b>{st['sources']}</b>\n"
            f"• Ko'chirilgan postlar: <b>{st['success']}</b>\n"
            f"• Tekshirib tahrirlangan: <b>{st['edited']}</b>\n"
            f"• Xatoliklar: <b>{st['errors']}</b>\n"
            f"• Oxirgi post: <code>{st['last_post']}</code>"
        )
        await _safe_edit(call, txt, reply_markup=_main_kb(cfg, st["monitoring"]))
        await call.answer()

    @router.callback_query(F.data == "reconnect")
    async def cb_reconnect(call: CallbackQuery) -> None:
        if not is_admin(call.from_user.id):
            return
        try:
            await userbot.force_reconnect()
            await call.answer("Qayta ulandi!", show_alert=True)
        except Exception as exc:
            await call.answer(f"Xatolik: {exc}", show_alert=True)

    return router

# ==========================================================================
# 8. ASOSIY ISHGA TUSHIRISH
# ==========================================================================

"""Asosiy ishga tushirish fayli: Web App Server + REST/WS API + Telethon Userbot + Aiogram 3 Bot."""


import asyncio
import contextlib
import signal
import sys
import time
from typing import Optional

from aiogram import Bot, Dispatcher
from aiogram.fsm.storage.memory import MemoryStorage
from aiogram.types import MenuButtonWebApp, WebAppInfo
from aiohttp import web
from telethon import TelegramClient
from telethon.sessions import StringSession



async def cli_login(cfg: Config) -> None:
    """Terminal orqali StringSession olish (--login)."""
    client = TelegramClient(StringSession(), cfg.api_id, cfg.api_hash)
    await client.start()
    me = await client.get_me()
    session_str = client.session.save()
    label = f"{me.first_name or ''} (@{me.username or 'username_yoq'})"
    print_session_banner(session_str, label)
    await client.disconnect()


async def main() -> None:
    cfg = load_config()
    if "--login" in sys.argv:
        await cli_login(cfg)
        return

    started_at = time.time()
    db = Database(cfg.db_path)
    await db.connect()

    userbot = UserbotManager(cfg, db)
    post_handler = PostHandler(userbot, db, cfg)
    ws_hub = WebSocketHub()

    # Callback ulanishlari
    userbot.on_client_ready(post_handler.attach_to_client)

    async def on_state_change(status: dict) -> None:
        await ws_hub.broadcast("auth_status", status)

    async def on_post_event(event: dict) -> None:
        await ws_hub.broadcast("post_event", event)

    userbot.on_state_change(on_state_change)
    post_handler.on_post_event(on_post_event)

    await userbot.start()

    # aiohttp Web App & API
    app = create_web_app(cfg, db, userbot, post_handler, ws_hub, started_at)
    runner = web.AppRunner(app, access_log=None)
    await runner.setup()
    site = web.TCPSite(runner, cfg.host, cfg.port)
    await site.start()
    logger.info("Web App server ishga tushdi: http://%s:%d", cfg.host, cfg.port)

    stop_event = asyncio.Event()
    loop = asyncio.get_running_loop()
    for sig in (signal.SIGINT, signal.SIGTERM):
        try:
            loop.add_signal_handler(sig, stop_event.set)
        except NotImplementedError:
            pass

    # Aiogram 3 Bot (agar BOT_TOKEN berilgan bo'lsa)
    bot: Optional[Bot] = None
    dp: Optional[Dispatcher] = None
    polling_task: Optional[asyncio.Task] = None
    if cfg.bot_token:
        async def run_bot_safely() -> None:
            nonlocal bot, dp
            while not stop_event.is_set():
                try:
                    bot = Bot(token=cfg.bot_token)
                    dp = Dispatcher(storage=MemoryStorage())
                    dp.include_router(create_bot_router(cfg, db, userbot))
                    if cfg.webapp_url.startswith("https://"):
                        with contextlib.suppress(Exception):
                            await bot.set_chat_menu_button(
                                menu_button=MenuButtonWebApp(
                                    text="❄️ AutoPost Panel",
                                    web_app=WebAppInfo(url=cfg.webapp_url),
                                )
                            )
                    logger.info("Aiogram 3 boshqaruv boti ishga tushdi.")
                    await dp.start_polling(bot, handle_signals=False)
                    break
                except asyncio.CancelledError:
                    break
                except Exception as exc:
                    logger.warning(
                        "Bot polling to'xtadi (%s). Web App ishlashda davom etadi; 15s dan keyin qayta uriniladi.",
                        exc,
                    )
                    if bot:
                        with contextlib.suppress(Exception):
                            await bot.session.close()
                    try:
                        await asyncio.wait_for(stop_event.wait(), timeout=15.0)
                        break
                    except asyncio.TimeoutError:
                        pass

        polling_task = asyncio.create_task(run_bot_safely())
    else:
        logger.warning("BOT_TOKEN berilmagan — faqat Web App server va Userbot rejimida ishlayapti.")

    logger.info("AUTO POST MANAGER PRO tayyor!")
    try:
        if polling_task:
            done, pending = await asyncio.wait(
                {polling_task, asyncio.create_task(stop_event.wait())},
                return_when=asyncio.FIRST_COMPLETED,
            )
            for t in pending:
                t.cancel()
            await asyncio.gather(*pending, return_exceptions=True)
        else:
            await stop_event.wait()
    finally:
        await ws_hub.close_all()
        await runner.cleanup()
        if dp:
            with contextlib.suppress(RuntimeError):
                await dp.stop_polling()
        if bot:
            await bot.session.close()
        await userbot.close()
        await db.close()
        logger.info("AUTO POST MANAGER PRO xavfsiz to'xtatildi.")


if __name__ == "__main__":
    try:
        asyncio.run(main())
    except KeyboardInterrupt:
        pass