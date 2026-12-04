"""Schema migrations for SQLite."""
from __future__ import annotations

from .database import cursor


SCHEMA = [
    # v1
    """
    CREATE TABLE IF NOT EXISTS schema_version (
        version INTEGER PRIMARY KEY,
        applied_at TEXT NOT NULL
    );
    """,
    """
    CREATE TABLE IF NOT EXISTS media_items (
        id TEXT PRIMARY KEY,
        source_key TEXT UNIQUE,
        chat_id INTEGER,
        chat_title TEXT,
        message_id INTEGER,
        file_unique_id TEXT,
        original_name TEXT,
        safe_name TEXT,
        media_type TEXT,
        extension TEXT,
        size_bytes INTEGER,
        message_date TEXT,
        state TEXT NOT NULL DEFAULT 'Pending',
        download_pct REAL DEFAULT 0,
        upload_pct REAL DEFAULT 0,
        temp_path TEXT,
        drive_file_id TEXT,
        drive_folder_id TEXT,
        attempts INTEGER DEFAULT 0,
        last_error_code TEXT,
        last_error_msg TEXT,
        priority INTEGER DEFAULT 100,
        created_at TEXT,
        updated_at TEXT
    );
    """,
    "CREATE INDEX IF NOT EXISTS idx_media_state ON media_items(state);",
    "CREATE INDEX IF NOT EXISTS idx_media_priority ON media_items(priority);",
    """
    CREATE TABLE IF NOT EXISTS transfer_jobs (
        id TEXT PRIMARY KEY,
        started_at TEXT,
        ended_at TEXT,
        note TEXT
    );
    """,
    """
    CREATE TABLE IF NOT EXISTS events (
        id TEXT PRIMARY KEY,
        item_id TEXT,
        kind TEXT,
        message TEXT,
        at TEXT,
        data TEXT
    );
    """,
    "CREATE INDEX IF NOT EXISTS idx_events_at ON events(at);",
    """
    CREATE TABLE IF NOT EXISTS settings (
        key TEXT PRIMARY KEY,
        value TEXT,
        updated_at TEXT
    );
    """,
]

CURRENT_VERSION = 2

# ---------------------------------------------------------------------------
# v2: a Telegram channel as a destination alongside Google Drive.
#
# Two changes, both required by the channel copy:
#   * media_items gains the destination columns. `destination_kind` defaults to
#     'drive', so every existing row keeps exactly the meaning it had.
#   * the UNIQUE(source_key) constraint becomes
#     UNIQUE(source_key, destination_kind, destination_chat_id). Without this a
#     lecture could go to Drive OR to a channel, never to both, because the
#     second row would collide on the source key.
#
# SQLite cannot drop an inline UNIQUE, so the table is rebuilt once: create the
# new shape, copy every row by name, swap. Rows are never dropped.
# ---------------------------------------------------------------------------

_MEDIA_COLUMNS_V1 = (
    "id, source_key, chat_id, chat_title, message_id, file_unique_id, "
    "original_name, safe_name, media_type, extension, size_bytes, message_date, "
    "state, download_pct, upload_pct, temp_path, drive_file_id, drive_folder_id, "
    "attempts, last_error_code, last_error_msg, priority, created_at, updated_at"
)

SCHEMA_V2 = [
    """
    CREATE TABLE IF NOT EXISTS media_items_v2 (
        id TEXT PRIMARY KEY,
        source_key TEXT,
        chat_id INTEGER,
        chat_title TEXT,
        message_id INTEGER,
        file_unique_id TEXT,
        original_name TEXT,
        safe_name TEXT,
        media_type TEXT,
        extension TEXT,
        size_bytes INTEGER,
        message_date TEXT,
        state TEXT NOT NULL DEFAULT 'Pending',
        download_pct REAL DEFAULT 0,
        upload_pct REAL DEFAULT 0,
        temp_path TEXT,
        drive_file_id TEXT,
        drive_folder_id TEXT,
        attempts INTEGER DEFAULT 0,
        last_error_code TEXT,
        last_error_msg TEXT,
        priority INTEGER DEFAULT 100,
        created_at TEXT,
        updated_at TEXT,
        destination_kind TEXT NOT NULL DEFAULT 'drive',
        destination_chat_id INTEGER DEFAULT 0,
        destination_title TEXT,
        destination_message_id INTEGER DEFAULT 0,
        dest_seq INTEGER DEFAULT 0,
        sent_kind TEXT
    );
    """,
    f"INSERT OR IGNORE INTO media_items_v2 ({_MEDIA_COLUMNS_V1}) "
    f"SELECT {_MEDIA_COLUMNS_V1} FROM media_items;",
    "DROP TABLE IF EXISTS media_items;",
    "ALTER TABLE media_items_v2 RENAME TO media_items;",
    "CREATE INDEX IF NOT EXISTS idx_media_state ON media_items(state);",
    "CREATE INDEX IF NOT EXISTS idx_media_priority ON media_items(priority);",
    "CREATE UNIQUE INDEX IF NOT EXISTS ux_media_source_destination "
    "ON media_items(source_key, destination_kind, destination_chat_id);",
    "CREATE INDEX IF NOT EXISTS idx_media_destination "
    "ON media_items(destination_kind, destination_chat_id, dest_seq);",
    """
    CREATE TABLE IF NOT EXISTS channel_copy_index (
        destination_chat_id INTEGER PRIMARY KEY,
        pinned_ids TEXT,
        bottom_ids TEXT,
        built_count INTEGER DEFAULT 0,
        built_at TEXT
    );
    """,
]


def apply() -> int:
    from .utils import now_iso
    with cursor() as c:
        c.execute("CREATE TABLE IF NOT EXISTS schema_version (version INTEGER PRIMARY KEY, applied_at TEXT NOT NULL);")
        r = c.execute("SELECT MAX(version) AS v FROM schema_version").fetchone()
        current = r["v"] if r and r["v"] is not None else 0
        if current >= CURRENT_VERSION:
            return current
        if current < 1:
            for stmt in SCHEMA:
                c.execute(stmt)
            c.execute("INSERT OR IGNORE INTO schema_version (version, applied_at) VALUES (?, ?)",
                      (1, now_iso()))
            current = 1
        if current < 2:
            for stmt in SCHEMA_V2:
                c.execute(stmt)
            c.execute("INSERT OR IGNORE INTO schema_version (version, applied_at) VALUES (?, ?)",
                      (2, now_iso()))
            current = 2
        return current
