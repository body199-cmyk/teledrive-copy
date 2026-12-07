"""Telegram-channel destination: copy one channel's files into another channel.

The Drive pipeline downloads from Telegram and uploads to Drive. A channel
destination keeps the same download stage and replaces the upload stage, so
every guarantee the queue already provides (state machine, retries, durable
checkpoints, live progress) still applies.

What this module owns:

* resolving a source channel and a destination channel the account may post in;
* planning a copy (how many files, how many bytes, how many already done);
* the strict source-order gate: downloads run in parallel, posting does not;
* the upload itself: ffprobe the local file, send it as a playable video with
  its real name, or as a document when the file has no video stream;
* verification by reading the posted message back and comparing size and name;
* the lecture index, pinned at the top and refreshed at the bottom;
* progress numbers the dashboards can render as a percentage.

State lives in SQLite keyed on (destination, source channel, source message id)
and never on a file name or size: 54 source pairs share both.
"""
from __future__ import annotations

import asyncio
import json
import os
import shutil
import time
from datetime import datetime, timezone
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, Iterable, Optional

from . import channels
from . import database as db
from .channel_index import IndexEntry, build_index_parts, publish_index
from .config import (
    COPY_KEEP_ORDER,
    COPY_INDEX_REFRESH_EVERY,
    COPY_INDEX_REFRESH_SECONDS,
    COPY_STAGE_MAX_BYTES,
    COPY_STAGE_MIN_FREE_BYTES,
    COPY_STAGE_TTL_SECONDS,
    COPY_STALL_SECONDS,
    COPY_UPLOAD_WORKERS,
    DRIVE_APPDATA_FOLDER,
)
from .errors import NothingSelectedError, TelegramNotReadyError, TeleDriveError
from .logging_config import get_logger
from .media_probe import probe_media
from .models import MediaItem
from .storage_manager import cleanup_item, temp_path_for
from .utils import (
    atomic_write_bytes,
    human_bytes,
    new_id,
    now_iso,
    sanitize_filename,
    source_key,
)

_log = get_logger("teledrive.channel_copy")

DESTINATION_DRIVE = "drive"
DESTINATION_TELEGRAM = "telegram"

#: Durable copy state + a human-readable status file, both in Drive appData.
COPY_STATE_SCHEMA = 1
COPY_STATE_FILENAME = "teledrive_copy_state.json"
COPY_STATUS_FILENAME = "teledrive_copy_status.json"

#: Row states that mean "this source message will never be posted again".
TERMINAL_COPY_STATES = ("Uploaded", "Skipped", "Failed")


@dataclass(frozen=True)
class ChannelRef:
    """One Telegram channel as the copy engine needs to see it."""

    chat_id: int
    title: str
    username: Optional[str] = None
    can_post: bool = False

    def as_dict(self) -> dict[str, Any]:
        return {
            "id": self.chat_id,
            "title": self.title,
            "username": self.username,
            "can_post": self.can_post,
        }


@dataclass
class CopyPlan:
    source: ChannelRef
    destination: ChannelRef
    total: int = 0
    total_bytes: int = 0
    largest_bytes: int = 0
    already_done: int = 0
    pending: int = 0
    pending_bytes: int = 0

    def as_dict(self) -> dict[str, Any]:
        return {
            "source": self.source.as_dict(),
            "destination": self.destination.as_dict(),
            "total": self.total,
            "total_bytes": self.total_bytes,
            "total_human": human_bytes(self.total_bytes),
            "largest_bytes": self.largest_bytes,
            "already_done": self.already_done,
            "pending": self.pending,
            "pending_bytes": self.pending_bytes,
            "pending_human": human_bytes(self.pending_bytes),
        }


class StagingBudget:
    """Cap the bytes that may sit uploaded-but-unposted on the local disk.

    A staged file waits for its turn to post, and at eight workers several
    multi-GB lectures can wait at once. This keeps that pile under a cap and,
    as it fills, hands out fewer upload workers instead of letting the Colab
    disk fill up. Keyed by local path so re-staging one file never counts its
    bytes twice.
    """

    def __init__(
        self,
        max_bytes: int = COPY_STAGE_MAX_BYTES,
        min_free_bytes: int = COPY_STAGE_MIN_FREE_BYTES,
    ) -> None:
        self.max_bytes = max(1, int(max_bytes))
        self.min_free_bytes = max(0, int(min_free_bytes))
        self._sizes: dict[str, int] = {}
        self._staged = 0
        self._room = asyncio.Event()
        self._room.set()

    @property
    def staged_bytes(self) -> int:
        return self._staged

    def workers(self, wanted: int, free_bytes: int | None = None) -> int:
        """How many upload streams to use right now."""
        wanted = max(1, int(wanted))
        if free_bytes is not None and free_bytes < self.min_free_bytes:
            return 1
        used = self._staged / float(self.max_bytes)
        if used >= 0.75:
            return 1
        if used >= 0.5:
            return max(1, wanted // 2)
        return wanted

    def reserve(self, key: str, size: int) -> None:
        size = max(0, int(size))
        previous = self._sizes.get(str(key), 0)
        if size > previous:
            self._staged += size - previous
        self._sizes[str(key)] = max(previous, size)

    def release(self, key: str) -> None:
        size = self._sizes.pop(str(key), 0)
        self._staged = max(0, self._staged - size)
        self._room.set()

    async def wait_for_room(self, size: int, interrupted: Any = None) -> None:
        """Block while staging this file would push the pile past the cap.

        A single file larger than the whole cap is staged anyway (the pile is
        empty by then), so one huge lecture can never deadlock the run.

        ``interrupted`` is checked on every pass of the wait. It raises when the
        operator stopped or paused, so a Stop ends the wait instead of waiting
        for room that may never come.
        """
        size = max(0, int(size))
        while self._staged > 0 and self._staged + size > self.max_bytes:
            if interrupted is not None:
                interrupted()
            self._room.clear()
            try:
                await asyncio.wait_for(self._room.wait(), timeout=0.25)
            except asyncio.TimeoutError:
                continue


def free_disk_bytes(path: Any) -> int | None:
    """Free bytes on the volume holding ``path``; None when it cannot be read."""
    try:
        return int(shutil.disk_usage(str(Path(path).parent)).free)
    except (OSError, ValueError):
        return None


class OrderGate:
    """Strict source-order posting for one destination channel.

    Downloads finish out of order; posting must not. Every item owns the
    sequence number of its source message and waits until all earlier numbers
    are posted. :meth:`skip` releases a number whose item failed permanently, so
    one bad file cannot stall a 600-file run; the gap is visible in the index.
    """

    def __init__(self, next_seq: int = 1, ordered: bool = True) -> None:
        self._next = max(1, int(next_seq or 1))
        #: False: every file posts as soon as it is ready; waits return at once.
        self.ordered = bool(ordered)
        self._cond: Optional[asyncio.Condition] = None

    def _condition(self) -> asyncio.Condition:
        if self._cond is None:
            self._cond = asyncio.Condition()
        return self._cond

    @property
    def next_seq(self) -> int:
        return self._next

    async def wait_turn(self, seq: int) -> None:
        if not self.ordered:
            return
        cond = self._condition()
        async with cond:
            await cond.wait_for(lambda: self._next >= int(seq))

    async def wait_window(self, seq: int, width: int) -> None:
        """Wait until ``seq`` is within ``width`` positions of the next to post.

        This replaces a first-come upload slot pool. With one, later rows could
        hold every slot while waiting on an earlier row that never got one. A
        window anchored on the next position always contains that position.
        """
        if not self.ordered:
            return
        cond = self._condition()
        width = max(1, int(width))
        async with cond:
            await cond.wait_for(lambda: int(seq) < self._next + width)

    async def advance(self, seq: int) -> None:
        cond = self._condition()
        async with cond:
            if int(seq) >= self._next:
                self._next = int(seq) + 1
            cond.notify_all()


def _parse_iso(value: str) -> datetime:
    """Parse a stored timestamp; naive values are read as UTC."""
    parsed = datetime.fromisoformat(str(value).replace("Z", "+00:00"))
    if parsed.tzinfo is None:
        parsed = parsed.replace(tzinfo=timezone.utc)
    return parsed


def _row_int(value: Any, default: int = 0) -> int:
    try:
        return int(value)
    except (TypeError, ValueError):
        return default


def destination_counts(destination_chat_id: int, source_chat_id: Optional[int] = None) -> dict[str, int]:
    """Row counts per state for one destination (optionally one source)."""
    query = (
        "SELECT state, COUNT(*) AS n, COALESCE(SUM(size_bytes), 0) AS b "
        "FROM media_items WHERE destination_kind = ? AND destination_chat_id = ?"
    )
    params: list[Any] = [DESTINATION_TELEGRAM, int(destination_chat_id)]
    if source_chat_id is not None:
        query += " AND chat_id = ?"
        params.append(int(source_chat_id))
    query += " GROUP BY state"
    counts: dict[str, int] = {}
    bytes_by_state: dict[str, int] = {}
    with db.cursor() as cursor:
        for row in cursor.execute(query, params).fetchall():
            state = str(row["state"] or "")
            counts[state] = _row_int(row["n"])
            bytes_by_state[state] = _row_int(row["b"])
    total = sum(counts.values())
    done = sum(counts.get(state, 0) for state in ("Uploaded", "Skipped"))
    failed = counts.get("Failed", 0)
    bytes_total = sum(bytes_by_state.values())
    bytes_done = bytes_by_state.get("Uploaded", 0) + bytes_by_state.get("Skipped", 0)
    return {
        "total": total,
        "done": done,
        "failed": failed,
        "bytes_total": bytes_total,
        "bytes_done": bytes_done,
        "by_state": counts,
    }


def next_sequence(destination_chat_id: int) -> int:
    """The first sequence number that has not reached a terminal state.

    Used when a run resumes: every posted, skipped or permanently failed item
    counts as consumed, so the gate starts where the destination really is.
    """
    placeholders = ",".join("?" for _ in TERMINAL_COPY_STATES)
    params: list[Any] = [DESTINATION_TELEGRAM, int(destination_chat_id), *TERMINAL_COPY_STATES]
    with db.cursor() as cursor:
        # The LOWEST unfinished position, not one past the highest finished one.
        # A row recorded as done with a position that disagrees with its
        # neighbours (an adopted lecture seeded with dest_seq 0) would otherwise
        # leave the gate waiting for a number that no row owns: every file
        # downloads, nothing posts, and the run still looks alive.
        row = cursor.execute(
            "SELECT MIN(dest_seq) AS seq FROM media_items "
            "WHERE destination_kind = ? AND destination_chat_id = ? "
            f"AND dest_seq > 0 AND state NOT IN ({placeholders})",
            params,
        ).fetchone()
        lowest = _row_int(row["seq"] if row is not None else 0, 0)
        if lowest > 0:
            return lowest
        row = cursor.execute(
            "SELECT COALESCE(MAX(dest_seq), 0) AS seq FROM media_items "
            "WHERE destination_kind = ? AND destination_chat_id = ? "
            f"AND state IN ({placeholders})",
            params,
        ).fetchone()
    return _row_int(row["seq"] if row is not None else 0, 0) + 1


def index_entries(destination_chat_id: int, source_chat_id: Optional[int] = None) -> list[IndexEntry]:
    """Every copied (and permanently missed) lecture, in source order."""
    query = (
        "SELECT dest_seq, original_name, size_bytes, message_id, destination_message_id, state "
        "FROM media_items WHERE destination_kind = ? AND destination_chat_id = ?"
    )
    params: list[Any] = [DESTINATION_TELEGRAM, int(destination_chat_id)]
    if source_chat_id is not None:
        query += " AND chat_id = ?"
        params.append(int(source_chat_id))
    query += " ORDER BY dest_seq ASC, message_id ASC"
    entries: list[IndexEntry] = []
    with db.cursor() as cursor:
        for row in cursor.execute(query, params).fetchall():
            state = str(row["state"] or "")
            if state not in TERMINAL_COPY_STATES:
                continue
            copied = state in ("Uploaded", "Skipped") and _row_int(row["destination_message_id"]) > 0
            entries.append(
                IndexEntry(
                    seq=_row_int(row["dest_seq"]),
                    name=str(row["original_name"] or ""),
                    size_bytes=_row_int(row["size_bytes"]),
                    message_id=_row_int(row["destination_message_id"]),
                    kind="video" if copied else "gap",
                )
            )
    return entries


def index_state(destination_chat_id: int) -> dict[str, Any]:
    with db.cursor() as cursor:
        row = cursor.execute(
            "SELECT pinned_ids, bottom_ids, built_count, built_at FROM channel_copy_index "
            "WHERE destination_chat_id = ?",
            (int(destination_chat_id),),
        ).fetchone()
    if row is None:
        return {"pinned_ids": [], "bottom_ids": [], "built_count": 0, "built_at": ""}
    return {
        "pinned_ids": [int(part) for part in str(row["pinned_ids"] or "").split(",") if part],
        "bottom_ids": [int(part) for part in str(row["bottom_ids"] or "").split(",") if part],
        "built_count": _row_int(row["built_count"]),
        "built_at": str(row["built_at"] or ""),
    }


def save_index_state(
    destination_chat_id: int, pinned_ids: Iterable[int], bottom_ids: Iterable[int], built_count: int
) -> None:
    with db.cursor() as cursor:
        cursor.execute(
            "INSERT INTO channel_copy_index "
            "(destination_chat_id, pinned_ids, bottom_ids, built_count, built_at) "
            "VALUES (?, ?, ?, ?, ?) "
            "ON CONFLICT(destination_chat_id) DO UPDATE SET "
            "pinned_ids = excluded.pinned_ids, bottom_ids = excluded.bottom_ids, "
            "built_count = excluded.built_count, built_at = excluded.built_at",
            (
                int(destination_chat_id),
                ",".join(str(int(i)) for i in pinned_ids),
                ",".join(str(int(i)) for i in bottom_ids),
                int(built_count),
                now_iso(),
            ),
        )


def _on_loop_thread(aio: Any) -> bool:
    """Whether the caller is already running on the shared event loop."""
    check = getattr(aio, "on_loop_thread", None)
    if check is None:
        return False
    try:
        return bool(check())
    except Exception:  # noqa: BLE001 - a broken probe must not stop a refresh
        return False


#: How long a refresh waits for a channel's index lock before giving up.
#: The lock is what stops two publishes overlapping; a wedged holder (a
#: FloodWait on the pin, a stuck upload) must not queue every later refresh for
#: that channel behind it for the life of the process.
INDEX_LOCK_WAIT_SECONDS = 120.0


class ChannelCopyService:
    """Application service for the Telegram-channel destination."""

    def __init__(self, ctx: Any) -> None:
        self.ctx = ctx
        self._gates: dict[int, OrderGate] = {}
        self._speed_samples: dict[int, tuple[float, int]] = {}
        self._benchmark: dict[str, Any] = {}
        self._stall_streak = 0
        #: Strikes per destination. A healthy channel must never mask a dead one.
        self._stall_by_destination: dict[int, int] = {}
        #: One index publish at a time per channel (see refresh_index_async).
        self._index_locks: dict[int, asyncio.Lock] = {}
        self.staging_budget = StagingBudget()

    # ---- connection helpers ------------------------------------------------

    def _client(self):
        auth = getattr(self.ctx, "telegram_auth", None)
        if auth is None or not getattr(auth, "authorized", False):
            raise TelegramNotReadyError("telegram is not authorized")
        return auth.client

    def _telegram(self):
        auth = getattr(self.ctx, "telegram_auth", None)
        if auth is None or not getattr(auth, "authorized", False):
            raise TelegramNotReadyError("telegram is not authorized")
        return auth.client

    def _resolve_ref(self, target: Any) -> ChannelRef:
        """Resolve a channel from an invite link, a t.me link or a numeric id."""
        client = self._telegram()
        raw = str(target or "").strip()
        if not raw:
            raise TeleDriveError("destination channel is required", "err.bad_link")
        entity: Any = None
        if raw.lstrip("-").isdigit():
            entity = self.ctx.aio.run(client.get_entity(int(raw)))
        else:
            from .telegram_links import parse_link

            parsed = parse_link(raw)
            if parsed.kind == "invite":
                entity = self.ctx.aio.run(client.resolve_invite(parsed.chat))
            else:
                entity = self.ctx.aio.run(client.get_entity(parsed.chat))
        info = self.ctx.aio.run(client.channel_info(entity))
        return ChannelRef(
            chat_id=int(info["id"]),
            title=str(info["title"] or ""),
            username=info.get("username"),
            can_post=bool(info.get("can_post")),
        )

    # ---- discovery ---------------------------------------------------------

    def list_destinations(self) -> list[dict[str, Any]]:
        """Channels the signed-in account can post in."""
        client = self._telegram()
        try:
            return self.ctx.aio.run(client.list_admin_channels())
        except Exception as exc:  # a listing failure must not break the panel
            _log.warning("channel listing failed: %s", type(exc).__name__)
            return []

    def plan(self, source: str, destination: str) -> dict[str, Any]:
        """Count what a copy would move, without downloading or posting."""
        client = self._telegram()
        source_ref = self._resolve_ref(source)
        dest_ref = self._resolve_ref(destination)
        if not dest_ref.can_post:
            raise TeleDriveError(
                "the signed-in account cannot post in the destination channel",
                "err.channel_no_post",
            )
        total = 0
        total_bytes = 0
        largest = 0
        message_ids: list[int] = []
        for message in self.ctx.aio.run(self._collect_messages(client, source_ref.chat_id)):
            document = getattr(message, "document", None)
            if document is None:
                continue
            size = _row_int(getattr(document, "size", 0))
            total += 1
            total_bytes += size
            largest = max(largest, size)
            message_ids.append(_row_int(getattr(message, "id", 0)))
        counts = destination_counts(dest_ref.chat_id, source_ref.chat_id)
        plan = CopyPlan(
            source=source_ref,
            destination=dest_ref,
            total=total,
            total_bytes=total_bytes,
            largest_bytes=largest,
            already_done=counts["done"],
            pending=max(0, total - counts["done"]),
            pending_bytes=max(0, total_bytes - counts["bytes_done"]),
        )
        return plan.as_dict()

    async def _collect_messages(self, client: Any, chat_id: int) -> list[Any]:
        messages: list[Any] = []
        async for message in client.iter_channel_documents(chat_id):
            messages.append(message)
        return messages

    def _upload_limit(self, client: Any) -> Optional[int]:
        """Telegram's per-file upload limit for the signed-in account.

        Read from the account's own premium flag, never hardcoded. None when
        the flag cannot be read: a failed lookup must never block a file.
        """
        check = getattr(client, "is_premium", None)
        if check is None:
            return None
        try:
            premium = bool(self.ctx.aio.run(check()))
        except Exception as exc:  # noqa: BLE001
            _log.warning("premium lookup failed: %s", type(exc).__name__)
            return None
        return (4 if premium else 2) * 1024 ** 3

    @staticmethod
    def _mark_too_large(item: MediaItem, limit: Optional[int]) -> None:
        if limit and int(item.size_bytes or 0) > limit:
            item.state = "Failed"
            item.last_error_code = "err.too_large"
            item.last_error_msg = (
                f"file is {int(item.size_bytes) / 1024 ** 3:.2f} GB, over the "
                f"{limit // 1024 ** 3} GB Telegram upload limit for this account"
            )

    # ---- enqueue -----------------------------------------------------------

    def enqueue(
        self,
        source: str,
        destination: str,
        message_ids: Optional[Iterable[int]] = None,
    ) -> dict[str, Any]:
        """Create queue rows for every not-yet-copied source file.

        Rows are keyed on (destination, source chat, source message id). A row
        that already reached a terminal state is never created twice, which is
        what makes a re-run after a Colab disconnect safe.
        """
        client = self._telegram()
        source_ref = self._resolve_ref(source)
        dest_ref = self._resolve_ref(destination)
        if not dest_ref.can_post:
            raise TeleDriveError(
                "the signed-in account cannot post in the destination channel",
                "err.channel_no_post",
            )
        wanted = {int(i) for i in message_ids} if message_ids else None
        messages = self.ctx.aio.run(self._collect_messages(client, source_ref.chat_id))
        # Keyed on the PAIR, not on the message id alone: a destination that
        # ever receives two sources would otherwise skip a lecture because a
        # different channel happened to use the same message id.
        existing = {
            (int(item.chat_id), int(item.message_id))
            for item in db.items_for_destination(dest_ref.chat_id)
        }
        items: list[MediaItem] = []
        limit = self._upload_limit(client)
        seq = 0
        skipped = 0
        for message in messages:
            message_id = _row_int(getattr(message, "id", 0))
            if wanted is not None and message_id not in wanted:
                continue
            seq += 1
            if (int(source_ref.chat_id), message_id) in existing:
                skipped += 1
                continue
            document = getattr(message, "document", None)
            if document is None:
                continue
            file_attr = None
            for attribute in getattr(document, "attributes", []) or []:
                if type(attribute).__name__ == "DocumentAttributeFilename":
                    file_attr = attribute
                    break
            name = str(getattr(file_attr, "file_name", "") or f"{source_ref.chat_id}_{message_id}")
            mime = str(getattr(document, "mime_type", "") or "")
            extension = name.rsplit(".", 1)[-1].lower() if "." in name else ""
            items.append(
                MediaItem(
                    id=new_id(),
                    source_key=source_key(source_ref.chat_id, message_id),
                    chat_id=source_ref.chat_id,
                    chat_title=source_ref.title,
                    message_id=message_id,
                    file_unique_id=str(getattr(document, "id", "") or ""),
                    original_name=name,
                    safe_name=sanitize_filename(name),
                    media_type="video" if mime.startswith("video/") or extension in ("mp4", "mkv", "mov", "avi") else "document",
                    extension=extension,
                    size_bytes=_row_int(getattr(document, "size", 0)),
                    message_date=str(getattr(message, "date", "") or ""),
                    priority=seq,
                    destination_kind=DESTINATION_TELEGRAM,
                    destination_chat_id=dest_ref.chat_id,
                    destination_title=dest_ref.title,
                    dest_seq=seq,
                )
            )
        for queued in items:
            self._mark_too_large(queued, limit)
        if items:
            self.ctx.queue_manager.bulk_enqueue(items)
            db.add_event(
                "",
                "copy",
                "enqueued",
                {
                    "destination": dest_ref.chat_id,
                    "source": source_ref.chat_id,
                    "count": len(items),
                    "skipped_existing": skipped,
                },
            )
        return {
            "enqueued": len(items),
            "skipped_existing": skipped,
            "source": source_ref.as_dict(),
            "destination": dest_ref.as_dict(),
            "total_source_files": seq,
        }

    def enqueue_selection(
        self, item_ids: Iterable[str], destination: str
    ) -> dict[str, Any]:
        """Queue the ANALYZE & SELECT selection into a Telegram channel.

        The selection screen already produced exactly the files he wants; this
        turns THOSE rows into channel rows, so the destination is a choice on
        the screen he already uses instead of a second workflow. Rows stay keyed
        on (destination, source chat, source message id): queuing the same
        selection twice adds nothing.
        """
        dest_ref = self._resolve_ref(destination)
        if not dest_ref.can_post:
            raise TeleDriveError(
                "the signed-in account cannot post in the destination channel",
                "err.channel_no_post",
            )
        wanted = [str(i) for i in item_ids if str(i)]
        if not wanted:
            raise TeleDriveError("no files selected", "err.nothing_selected")
        rows = db.items_for_destination(dest_ref.chat_id)
        existing = {(int(row.chat_id), int(row.message_id)) for row in rows}
        seq = max([int(row.dest_seq or 0) for row in rows] or [0])
        items: list[MediaItem] = []
        skipped = 0
        for item_id in wanted:
            source_item = db.get_item(item_id)
            if source_item is None or not int(source_item.message_id or 0):
                continue
            pair = (int(source_item.chat_id), int(source_item.message_id))
            if pair in existing:
                skipped += 1
                continue
            seq += 1
            existing.add(pair)
            label = source_item.original_name or source_item.safe_name or f"{pair[0]}_{pair[1]}"
            items.append(
                MediaItem(
                    id=new_id(),
                    source_key=source_key(pair[0], pair[1]),
                    chat_id=pair[0],
                    chat_title=source_item.chat_title,
                    message_id=pair[1],
                    file_unique_id=source_item.file_unique_id,
                    original_name=label,
                    safe_name=sanitize_filename(label),
                    media_type=source_item.media_type,
                    extension=source_item.extension,
                    size_bytes=int(source_item.size_bytes or 0),
                    message_date=source_item.message_date,
                    priority=seq,
                    destination_kind=DESTINATION_TELEGRAM,
                    destination_chat_id=dest_ref.chat_id,
                    destination_title=dest_ref.title,
                    dest_seq=seq,
                )
            )
        try:
            limit = self._upload_limit(self._telegram())
        except TelegramNotReadyError:
            limit = None
        for queued in items:
            self._mark_too_large(queued, limit)
        if items:
            self.ctx.queue_manager.bulk_enqueue(items)
            db.add_event(
                "",
                "copy",
                "enqueued selection",
                {
                    "destination": dest_ref.chat_id,
                    "count": len(items),
                    "skipped_existing": skipped,
                },
            )
        return {
            "enqueued": len(items),
            "skipped_existing": skipped,
            "selected": len(wanted),
            "destination": dest_ref.as_dict(),
        }

    def seed_done(
        self,
        source: str,
        destination: str,
        source_message_id: int,
        destination_message_id: int,
        dest_seq: int = 0,
        name: str = "",
        size_bytes: int = 0,
    ) -> dict[str, Any]:
        """Record a lecture that is already in the destination as copied.

        A destination channel can already hold an adopted copy of a source
        message. Seeding it as done is the supported way to tell the copy that
        it is there, so enqueue skips it instead of posting a duplicate.
        """
        source_ref = self._resolve_ref(source)
        dest_ref = self._resolve_ref(destination)
        mid = int(source_message_id)
        key = source_key(source_ref.chat_id, mid)
        with db.cursor() as cursor:
            row = cursor.execute(
                "SELECT id FROM media_items WHERE source_key = ?"
                " AND destination_kind = ? AND destination_chat_id = ?",
                (key, DESTINATION_TELEGRAM, dest_ref.chat_id),
            ).fetchone()
        if row is not None:
            return {
                "seeded": False,
                "reason": "a row for this source message already exists",
                "item_id": str(row["id"]),
            }
        label = name or f"{source_ref.chat_id}_{mid}"
        item = MediaItem(
            id=f"seed-{dest_ref.chat_id}-{mid}",
            source_key=key,
            chat_id=source_ref.chat_id,
            chat_title=source_ref.title,
            message_id=mid,
            original_name=label,
            safe_name=sanitize_filename(label),
            size_bytes=int(size_bytes or 0),
            state="Uploaded",
            destination_kind=DESTINATION_TELEGRAM,
            destination_chat_id=dest_ref.chat_id,
            destination_title=dest_ref.title,
            destination_message_id=int(destination_message_id or 0),
            dest_seq=int(dest_seq or 0),
        )
        db.upsert_item(item)
        db.add_event(
            item.id,
            "copy",
            "seeded as done",
            {
                "source_message_id": mid,
                "destination_message_id": int(destination_message_id or 0),
                "seq": int(dest_seq or 0),
            },
        )
        return {
            "seeded": True,
            "item_id": item.id,
            "dest_seq": item.dest_seq,
            "source": source_ref.as_dict(),
            "destination": dest_ref.as_dict(),
        }

    # ---- order gate --------------------------------------------------------

    def gate_for(self, destination_chat_id: int) -> OrderGate:
        gate = self._gates.get(int(destination_chat_id))
        if gate is None:
            gate = OrderGate(next_sequence(int(destination_chat_id)), ordered=COPY_KEEP_ORDER)
            self._gates[int(destination_chat_id)] = gate
        return gate

    def reset_gate(self, destination_chat_id: int) -> OrderGate:
        gate = OrderGate(next_sequence(int(destination_chat_id)), ordered=COPY_KEEP_ORDER)
        self._gates[int(destination_chat_id)] = gate
        return gate

    # ---- upload ------------------------------------------------------------

    def release_staged(self, path: Any) -> None:
        """Stop counting a local file against the staging budget."""
        self.staging_budget.release(str(path))

    async def stage_upload(
        self,
        item: MediaItem,
        path: Path,
        progress_cb: Any = None,
        workers: int | None = None,
        interrupted: Any = None,
    ) -> dict[str, Any]:
        """Push the bytes to Telegram WITHOUT posting a message.

        This is the slow half of a copy, so it runs on as many items at once as
        the queue has workers. The returned handle is what the ordered poster
        later points messages.sendMedia at.
        """
        client = self._telegram()
        probe = probe_media(path)
        name = item.original_name or path.name
        size = path.stat().st_size if path.exists() else int(item.size_bytes or 0)
        await self.staging_budget.wait_for_room(size, interrupted)
        streams = self.staging_budget.workers(
            COPY_UPLOAD_WORKERS if workers is None else workers,
            free_bytes=free_disk_bytes(path),
        )
        handle = await client.upload_bytes(
            str(path), workers=streams, progress_callback=progress_cb
        )
        self.staging_budget.reserve(str(path), size)
        return {
            "file": handle,
            "probe": probe,
            "name": name,
            "kind": "video" if (probe.is_video and probe.width and probe.height) else "document",
            "staged_at": time.monotonic(),
            "size": size,
            "workers": streams,
            "path": str(path),
        }

    @staticmethod
    def staged_is_stale(staged: dict[str, Any]) -> bool:
        """True when a staged file waited so long its handle may be dead."""
        staged_at = float(staged.get("staged_at") or 0.0)
        return (time.monotonic() - staged_at) > COPY_STAGE_TTL_SECONDS

    async def post_staged(
        self, item: MediaItem, path: Path, staged: dict[str, Any]
    ) -> dict[str, Any]:
        """Post an already-uploaded file in its source position, then verify it.

        Called under the order gate, so the destination channel ends up
        oldest-to-newest even though the uploads themselves finished out of
        order. A handle that went stale while waiting is re-uploaded here
        rather than posted, because a dead file reference would post nothing
        usable and would look like a lost lecture.
        """
        client = self._telegram()
        chat_id = int(item.destination_chat_id or 0)
        if not chat_id:
            raise TeleDriveError("row has no destination channel", "err.channel_no_dest")
        probe = staged["probe"]
        name = str(staged["name"])
        # The caption IS the lecture name: a channel of unnamed files is useless
        # to browse, so every posted file carries the name it has in the source.
        caption = name
        existing = await self.already_posted(item, path, name)
        if existing:
            _log.warning(
                "seq=%s is already in the destination as msg %s; not posting again",
                item.dest_seq,
                existing,
            )
            db.add_event(
                item.id,
                "copy",
                "already posted",
                {"destination_message_id": existing},
            )
            return {
                "message_id": existing,
                "kind": "existing",
                "remote_size": int(item.size_bytes or 0),
                "remote_name": name,
                "caption": caption,
                "probe": probe.as_dict(),
            }
        if self.staged_is_stale(staged):
            _log.warning("staged file for seq=%s went stale; re-uploading", item.dest_seq)
            staged = await self.stage_upload(item, path)
            probe = staged["probe"]
            name = str(staged["name"])
            caption = name
        if staged["kind"] == "video":
            message = await client.post_uploaded_video(
                chat_id, staged["file"], name, probe, caption=caption
            )
            kind = "video"
        else:
            message = await client.post_uploaded_document(
                chat_id, staged["file"], name, caption=caption
            )
            kind = "document"
        result = self._verify_posted(item, path, message, kind, caption, probe)
        self.staging_budget.release(str(path))
        return result

    async def already_posted(
        self, item: MediaItem, path: Path, name: str = ""
    ) -> int:
        """The destination message id when this row is already in the channel.

        Matching is per SOURCE MESSAGE, never per name or size alone: if the
        source channel really carries the same file twice, both must appear in
        the destination. A destination message already recorded by ANOTHER row
        belongs to that row and is never adopted here.
        """
        client = self._telegram()
        chat_id = int(item.destination_chat_id or 0)
        if not chat_id:
            return 0
        # The stored destination id of this source message is the key. It is
        # looked up by id, so it works however old the post is.
        stored_id = int(item.destination_message_id or 0)
        if not stored_id:
            stored_id = next(
                (
                    int(row.destination_message_id or 0)
                    for row in db.items_for_destination(chat_id, DESTINATION_TELEGRAM)
                    if row.source_key and row.source_key == item.source_key
                    and int(row.destination_message_id or 0)
                ),
                0,
            )
        if not stored_id:
            return 0
        try:
            message = await client.get_message(chat_id, stored_id)
        except Exception as exc:
            # Only "message not found" (None below) means the copy is gone and
            # may be posted again. A failed lookup must not repost the file.
            _log.warning("destination id check failed: %s", type(exc).__name__)
            raise
        if message is not None and getattr(message, "document", None) is not None:
            return int(getattr(message, "id", 0) or 0)
        return 0

    def _verify_posted(
        self,
        item: MediaItem,
        path: Path,
        message: Any,
        kind: str,
        caption: str,
        probe: Any,
    ) -> dict[str, Any]:
        """Read the posted message back and refuse a size or name mismatch."""
        document = getattr(message, "document", None)
        remote_size = _row_int(getattr(document, "size", 0))
        remote_name = ""
        for attribute in getattr(document, "attributes", []) or []:
            if type(attribute).__name__ == "DocumentAttributeFilename":
                remote_name = str(getattr(attribute, "file_name", "") or "")
                break
        local_size = path.stat().st_size
        name = item.original_name or path.name
        if not _row_int(getattr(message, "id", 0)):
            raise TeleDriveError(
                "destination returned no message id", "err.verify_failed"
            )
        if not remote_size or not remote_name:
            raise TeleDriveError(
                "destination message has no size or name to verify",
                "err.verify_failed",
            )
        if local_size and remote_size != local_size:
            raise TeleDriveError(
                f"destination size mismatch: sent {local_size} got {remote_size}",
                "err.verify_failed",
            )
        if name and remote_name != name:
            raise TeleDriveError(
                f"destination name mismatch: sent {name} got {remote_name}",
                "err.verify_failed",
            )
        return {
            "message_id": _row_int(getattr(message, "id", 0)),
            "kind": kind,
            "remote_size": remote_size,
            "remote_name": remote_name,
            "caption": caption,
            "probe": probe.as_dict(),
        }

    async def upload_item(
        self, item: MediaItem, path: Path, progress_cb: Any = None
    ) -> dict[str, Any]:
        """Upload and post in one step, for callers with no pipeline."""
        staged = await self.stage_upload(item, path, progress_cb=progress_cb)
        return await self.post_staged(item, path, staged)

    # ---- index -------------------------------------------------------------

    def refresh_index(self, destination: str | int) -> dict[str, Any]:
        """Rebuild and publish the index; blocks until it is published.

        Callers already on the shared loop (the copy workers) must await
        :meth:`refresh_index_async` instead.
        """
        return self.ctx.aio.run(self.refresh_index_async(destination))

    async def refresh_index_async(self, destination: str | int) -> dict[str, Any]:
        """Rebuild and publish the lecture index, awaited on the shared loop.

        One publish at a time per channel. Two overlapping refreshes used to read
        the same saved state, both publish, and the second save overwrote the
        first, leaving the first one's messages in the channel as duplicate
        indexes that no state named.
        """
        chat_id = int(destination) if str(destination).lstrip("-").isdigit() else self._resolve_ref(destination).chat_id
        lock = self._index_locks.get(chat_id)
        if lock is None:
            lock = self._index_locks[chat_id] = asyncio.Lock()
        try:
            await asyncio.wait_for(lock.acquire(), timeout=INDEX_LOCK_WAIT_SECONDS)
        except asyncio.TimeoutError:
            # Someone has held this channel's lock past the ceiling. Publishing
            # now would put two indexes in the channel at once, which is the
            # defect the lock exists for, so this refresh stands down instead of
            # waiting for the life of the process. The next refresh tries again.
            _log.warning(
                "index publish for %s skipped: lock held past %.0fs",
                chat_id,
                INDEX_LOCK_WAIT_SECONDS,
            )
            db.add_event(
                "",
                "index",
                "index publish skipped: lock wait timed out",
                {"chat_id": chat_id, "waited_seconds": INDEX_LOCK_WAIT_SECONDS},
            )
            return {"published": False, "reason": "lock-timeout", "chat_id": chat_id}
        try:
            return await self._refresh_index_locked(chat_id)
        finally:
            lock.release()

    async def _refresh_index_locked(self, chat_id: int) -> dict[str, Any]:
        client = self._telegram()
        info = await client.channel_info(chat_id)
        entries = index_entries(chat_id)
        parts = build_index_parts(
            entries,
            chat_id=chat_id,
            username=info.get("username"),
            header=f"{info.get('title') or 'فهرس المحاضرات'} — فهرس المحاضرات ({len(entries)})",
        )
        state = index_state(chat_id)
        result = await publish_index(
            client,
            chat_id,
            parts,
            previous_bottom_ids=state.get("bottom_ids", []),
            previous_pinned_ids=state.get("pinned_ids", []),
            pin=True,
        )
        undeleted = [int(i) for i in result.get("undeleted_ids", [])]
        save_index_state(
            chat_id,
            result.get("pinned_ids", []),
            # Old index messages that could not be deleted ride along in the
            # bottom list, so the next refresh offers them for deletion again.
            list(result.get("bottom_ids", [])) + undeleted,
            built_count=len(entries),
        )
        db.add_event(
            "",
            "copy",
            "index rebuilt",
            {
                "destination": chat_id,
                "entries": len(entries),
                "parts": len(parts),
                "undeleted": len(undeleted),
                "pin_failed": bool(result.get("pin_failed")),
            },
        )
        return {
            "destination": chat_id,
            "entries": len(entries),
            "parts": len(parts),
            "pinned_ids": result.get("pinned_ids", []),
            "bottom_ids": result.get("bottom_ids", []),
            "undeleted_ids": undeleted,
            "pin_failed": bool(result.get("pin_failed")),
        }

    # ---- progress ----------------------------------------------------------

    def status(self) -> dict[str, Any]:
        """Live copy progress for every channel destination."""
        destinations: dict[int, dict[str, Any]] = {}
        with db.cursor() as cursor:
            rows = cursor.execute(
                "SELECT DISTINCT destination_chat_id, destination_title FROM media_items "
                "WHERE destination_kind = ?",
                (DESTINATION_TELEGRAM,),
            ).fetchall()
        for row in rows:
            chat_id = _row_int(row["destination_chat_id"])
            if not chat_id:
                continue
            counts = destination_counts(chat_id)
            total = counts["total"]
            done = counts["done"]
            now = time.monotonic()
            previous = self._speed_samples.get(chat_id)
            speed = 0.0
            if previous is not None:
                elapsed = now - previous[0]
                delta = counts["bytes_done"] - previous[1]
                if elapsed > 0.5 and delta > 0:
                    speed = delta / elapsed
            self._speed_samples[chat_id] = (now, counts["bytes_done"])
            remaining_bytes = max(0, counts["bytes_total"] - counts["bytes_done"])
            eta = int(remaining_bytes / speed) if speed > 0 else None
            gate = self._gates.get(chat_id)
            destinations[chat_id] = {
                "id": chat_id,
                "title": str(row["destination_title"] or ""),
                "total": total,
                "done": done,
                "failed": counts["failed"],
                "percent": round(100.0 * done / total, 1) if total else 0.0,
                "bytes_total": counts["bytes_total"],
                "bytes_done": counts["bytes_done"],
                "speed_bps": int(speed),
                "eta_seconds": eta,
                "next_seq": gate.next_seq if gate is not None else None,
                "index": index_state(chat_id),
                "by_state": counts["by_state"],
            }
        active = [d for d in destinations.values() if d["by_state"].get("Downloading") or d["by_state"].get("Uploading")]
        return {
            "destinations": list(destinations.values()),
            "active": len(active),
            "benchmark": dict(self._benchmark),
        }

    # ---- benchmark ---------------------------------------------------------

    def benchmark(self, size_mb: int = 12, streams: Iterable[int] = (1, 2, 4)) -> dict[str, Any]:
        """Measure raw MTProto upload throughput at 1/2/4 parallel streams.

        Uses ``upload_file`` only: bytes reach Telegram's DC and no message is
        ever posted to his channel, so a benchmark leaves the destination clean.
        """
        client = self._telegram()
        payload_path = Path(temp_path_for("copy-benchmark", "benchmark.bin"))
        payload_path.parent.mkdir(parents=True, exist_ok=True)
        size = max(1, int(size_mb)) * 1024 * 1024
        with open(payload_path, "wb") as handle:
            handle.write(os.urandom(size))
        results: list[dict[str, Any]] = []
        try:
            for workers in streams:
                started = time.monotonic()
                try:
                    if int(workers) > 1:
                        self.ctx.aio.run(
                            client.client.upload_file(str(payload_path), workers=int(workers))
                        )
                    else:
                        self.ctx.aio.run(client.client.upload_file(str(payload_path)))
                except TypeError:
                    self.ctx.aio.run(client.client.upload_file(str(payload_path)))
                elapsed = max(1e-6, time.monotonic() - started)
                results.append(
                    {
                        "streams": int(workers),
                        "seconds": round(elapsed, 2),
                        "mbps": round((size / (1024 * 1024)) / elapsed, 2),
                    }
                )
        finally:
            try:
                payload_path.unlink()
            except OSError:
                pass
        self._benchmark = {"size_mb": size_mb, "results": results, "at": now_iso()}
        return dict(self._benchmark)

    # ---- control -----------------------------------------------------------

    def start(self, destination: str = "") -> dict[str, Any]:
        """Begin every pending copy row, in source order.

        Goes to the channel start, never to the Drive start: a channel copy
        needs no Drive folder and must not drag the same rows into Drive.
        """
        chat_id = 0
        if str(destination or "").strip():
            chat_id = int(self._resolve_ref(str(destination).strip()).chat_id)
        return self.ctx.queue_manager.start_channel_copy(chat_id or None)

    def pause(self) -> dict[str, Any]:
        return self.ctx.queue_manager.pause()

    def resume(self) -> dict[str, Any]:
        return self.ctx.queue_manager.resume()

    def stop(self) -> dict[str, Any]:
        return self.ctx.queue_manager.stop()

    # ---- post-upload bookkeeping -------------------------------------------

    def record_success(self, item: MediaItem, result: dict[str, Any]) -> None:
        """Persist the destination message id, clean the copy, refresh the index.

        Safe from any thread. Called on the shared loop (where every copy
        worker runs) the refresh is queued as a task on that same loop, because
        blocking the loop on its own loop can never finish; the awaited form
        :meth:`record_success_async` is what the worker uses.
        """
        self._record_success_bookkeeping(item, result)
        self.maybe_refresh_index(item.destination_chat_id)

    async def record_success_async(self, item: MediaItem, result: dict[str, Any]) -> None:
        """The copy worker's form: the index refresh is finished when this returns."""
        self._record_success_bookkeeping(item, result)
        await self.maybe_refresh_index_async(item.destination_chat_id)

    def _record_success_bookkeeping(self, item: MediaItem, result: dict[str, Any]) -> None:
        item.destination_message_id = _row_int(result.get("message_id"))
        item.sent_kind = str(result.get("kind") or "")
        db.upsert_item(item)
        cleanup_item(item.id)

    def record_failure(self, item: MediaItem, reason: str) -> None:
        db.add_event(item.id, "copy", "failed", {"reason": str(reason)[:300]})

    def maybe_refresh_index(self, destination_chat_id: int, force: bool = False) -> bool:
        """Refresh the index from any thread; True when it ran or was queued.

        From an ordinary thread this blocks until the refresh is published.
        From the shared loop it is scheduled as a task on that same loop: a
        blocking wait there can never finish, which is exactly how the index
        stopped refreshing during a real copy run.
        """
        coro = self.maybe_refresh_index_async(destination_chat_id, force)
        aio = self.ctx.aio
        if _on_loop_thread(aio):
            aio.schedule(coro)
            return True
        return aio.run(coro)

    async def maybe_refresh_index_async(
        self, destination_chat_id: int, force: bool = False
    ) -> bool:
        """Awaitable form of :meth:`maybe_refresh_index` for loop-thread callers.

        Refreshes on a milestone or on a time boundary: rebuilding on every
        upload would flood the channel with index copies, and never rebuilding
        leaves a stale index at the bottom. Every N files and every N seconds
        keeps both bounded, and completion forces a refresh.
        """
        chat_id = int(destination_chat_id or 0)
        if not chat_id:
            return False
        state = index_state(chat_id)
        counts = destination_counts(chat_id)
        built = _row_int(state.get("built_count"))
        if not force:
            if counts["done"] - built < COPY_INDEX_REFRESH_EVERY:
                built_at = str(state.get("built_at") or "")
                if built_at:
                    try:
                        from datetime import datetime, timezone

                        last = datetime.fromisoformat(built_at)
                        if last.tzinfo is None:
                            last = last.replace(tzinfo=timezone.utc)
                        if (datetime.now(timezone.utc) - last).total_seconds() < COPY_INDEX_REFRESH_SECONDS:
                            return False
                    except (TypeError, ValueError):
                        pass
                else:
                    return False
            elif counts["done"] <= built:
                return False
        try:
            await self.refresh_index_async(chat_id)
            return True
        except Exception as exc:  # the index must never fail a copy run
            _log.warning("index refresh failed: %s", type(exc).__name__)
            db.add_event("", "copy", "index refresh failed", {"error": type(exc).__name__})
            return False

    # ---- durability: survive a hard VM kill --------------------------------

    def state_snapshot(self) -> dict[str, Any]:
        """Everything a fresh VM needs to continue without asking a question.

        Keyed on destination + source channel + source message id only. A file
        name or a size is never an identity here: 54 source pairs share both.
        """
        with db.cursor() as cursor:
            rows = cursor.execute(
                "SELECT id, destination_chat_id, destination_title, chat_id, chat_title, "
                "message_id, original_name, size_bytes, state, destination_message_id, "
                "dest_seq, attempts, last_error_code FROM media_items "
                "WHERE destination_kind = ? ORDER BY destination_chat_id, dest_seq",
                (DESTINATION_TELEGRAM,),
            ).fetchall()
            index_rows = cursor.execute(
                "SELECT destination_chat_id, pinned_ids, bottom_ids, built_count, built_at "
                "FROM channel_copy_index"
            ).fetchall()
        return {
            "schema": COPY_STATE_SCHEMA,
            "generated": now_iso(),
            "rows": [dict(row) for row in rows],
            "index": [dict(row) for row in index_rows],
        }

    def _local_state_path(self) -> Path:
        from .config import CHECKPOINTS_DIR

        CHECKPOINTS_DIR.mkdir(parents=True, exist_ok=True)
        return CHECKPOINTS_DIR / COPY_STATE_FILENAME

    def persist_state(self, force: bool = False) -> dict[str, Any]:
        """Write the copy state locally and to Drive (best effort, never raises).

        Called after every posted item. A hard VM kill can lose at most the item
        that was in flight, and that item is reconciled against the destination
        channel on the next start instead of being posted twice.
        """
        snapshot = self.state_snapshot()
        payload = json.dumps(snapshot, ensure_ascii=False, indent=1).encode("utf-8")
        local = self._local_state_path()
        try:
            atomic_write_bytes(local, payload)
        except OSError as exc:
            _log.warning("copy state local write failed: %s", type(exc).__name__)
        result: dict[str, Any] = {"rows": len(snapshot["rows"]), "drive_file_id": None}
        drive = getattr(self.ctx, "drive_client", None)
        if drive is None:
            return result
        try:
            folder_id = drive.ensure_folder(DRIVE_APPDATA_FOLDER)
            # upsert_bytes replaces the single file of this name or creates it.
            # upload_bytes has no file_id parameter, and passing one raised a
            # TypeError that this except swallowed: the snapshot on Drive then
            # stopped being updated after the first write, which is the state a
            # fresh Colab VM resumes from.
            result["drive_file_id"] = drive.upsert_bytes(
                COPY_STATE_FILENAME, payload, folder_id
            )
            status_payload = json.dumps(
                {
                    "generated": now_iso(),
                    "line": self.status_line(),
                    "status": self.status(),
                },
                ensure_ascii=False,
                indent=1,
            ).encode("utf-8")
            drive.upsert_bytes(COPY_STATUS_FILENAME, status_payload, folder_id)
        except Exception as exc:  # Drive being unreachable must not stop a copy
            _log.warning("copy state drive write failed: %s", type(exc).__name__)
        return result

    def restore_state(self) -> dict[str, Any]:
        """Load the newest copy state when the local database is empty.

        This is the path a brand-new Colab VM takes: no local SQLite, one state
        file on Drive, no questions.
        """
        with db.cursor() as cursor:
            local_rows = cursor.execute(
                "SELECT COUNT(*) AS n FROM media_items WHERE destination_kind = ?",
                (DESTINATION_TELEGRAM,),
            ).fetchone()
        if local_rows is not None and _row_int(local_rows["n"]) > 0:
            return {"restored": 0, "source": "local"}
        snapshot: dict[str, Any] | None = None
        local = self._local_state_path()
        if local.exists():
            try:
                snapshot = json.loads(local.read_text(encoding="utf-8"))
            except (OSError, ValueError):
                snapshot = None
        if snapshot is None:
            drive = getattr(self.ctx, "drive_client", None)
            if drive is None:
                return {"restored": 0, "source": "none"}
            try:
                folder_id = drive.ensure_folder(DRIVE_APPDATA_FOLDER)
                file_id = None
                for child in drive.list_children(folder_id) or []:
                    if str(child.get("name") or "") == COPY_STATE_FILENAME:
                        file_id = child.get("id")
                        break
                if file_id:
                    snapshot = json.loads(drive.download_bytes(file_id).decode("utf-8"))
            except Exception as exc:
                _log.warning("copy state drive read failed: %s", type(exc).__name__)
                return {"restored": 0, "source": "drive-error"}
        if not isinstance(snapshot, dict) or snapshot.get("schema") != COPY_STATE_SCHEMA:
            return {"restored": 0, "source": "none"}
        restored = 0
        for row in snapshot.get("rows") or []:
            if not isinstance(row, dict):
                continue
            item = MediaItem(
                id=str(row.get("id") or new_id()),
                source_key=source_key(row.get("chat_id"), row.get("message_id")),
                chat_id=_row_int(row.get("chat_id")),
                chat_title=str(row.get("chat_title") or ""),
                message_id=_row_int(row.get("message_id")),
                original_name=str(row.get("original_name") or ""),
                safe_name=sanitize_filename(str(row.get("original_name") or "")),
                size_bytes=_row_int(row.get("size_bytes")),
                state=str(row.get("state") or "Pending"),
                destination_kind=DESTINATION_TELEGRAM,
                destination_chat_id=_row_int(row.get("destination_chat_id")),
                destination_title=str(row.get("destination_title") or ""),
                destination_message_id=_row_int(row.get("destination_message_id")),
                dest_seq=_row_int(row.get("dest_seq")),
                attempts=_row_int(row.get("attempts")),
                last_error_code=str(row.get("last_error_code") or ""),
            )
            if item.state in ("Downloading", "Uploading", "Verifying"):
                # A row caught mid-flight by a kill is NOT done: it goes back to
                # Pending and the destination reconcile decides if it landed.
                item.state = "Pending"
            db.upsert_item(item)
            restored += 1
        for row in snapshot.get("index") or []:
            if isinstance(row, dict):
                save_index_state(
                    _row_int(row.get("destination_chat_id")),
                    [int(p) for p in str(row.get("pinned_ids") or "").split(",") if p],
                    [int(p) for p in str(row.get("bottom_ids") or "").split(",") if p],
                    _row_int(row.get("built_count")),
                )
        if restored:
            db.add_event("", "copy", "state restored", {"rows": restored})
        return {"restored": restored, "source": "snapshot"}

    def reconcile_destination(self, destination_chat_id: int) -> dict[str, Any]:
        """Adopt messages that landed before a kill, so nothing is posted twice.

        Walks the destination's documents in posting order and the unfinished
        rows in source order, and adopts a match only when name AND size agree
        and that destination message is not already claimed by another row.
        """
        chat_id = int(destination_chat_id)
        client = self._telegram()
        posted: list[tuple[int, str, int]] = []
        try:
            for message in self.ctx.aio.run(self._collect_messages(client, chat_id)):
                document = getattr(message, "document", None)
                if document is None:
                    continue
                name = ""
                for attribute in getattr(document, "attributes", []) or []:
                    if type(attribute).__name__ == "DocumentAttributeFilename":
                        name = str(getattr(attribute, "file_name", "") or "")
                        break
                posted.append(
                    (
                        _row_int(getattr(message, "id", 0)),
                        name,
                        _row_int(getattr(document, "size", 0)),
                    )
                )
        except Exception as exc:
            _log.warning("destination scan failed: %s", type(exc).__name__)
            return {"adopted": 0, "error": type(exc).__name__}

        with db.cursor() as cursor:
            rows = cursor.execute(
                "SELECT id, message_id, original_name, size_bytes, state, destination_message_id "
                "FROM media_items WHERE destination_kind = ? AND destination_chat_id = ? "
                "ORDER BY dest_seq ASC, message_id ASC",
                (DESTINATION_TELEGRAM, chat_id),
            ).fetchall()
        claimed = {_row_int(row["destination_message_id"]) for row in rows}
        claimed.discard(0)
        adopted = 0
        for row in rows:
            if str(row["state"]) in ("Uploaded", "Skipped"):
                continue
            name = str(row["original_name"] or "")
            size = _row_int(row["size_bytes"])
            # Each unfinished row looks at every unclaimed document on its own,
            # so one row that never reached the channel cannot hide the rest.
            for message_id, posted_name, posted_size in posted:
                if message_id in claimed:
                    continue
                if posted_name == name and (not size or posted_size == size):
                    item = db.get_item(str(row["id"]))
                    if item is not None:
                        item.destination_message_id = message_id
                        item.state = "Uploaded"
                        item.upload_pct = 100.0
                        db.upsert_item(item)
                        claimed.add(message_id)
                        adopted += 1
                    break
        if adopted:
            db.add_event("", "copy", "reconciled after restart", {"adopted": adopted})
        return {"adopted": adopted}

    def status_line(self) -> str:
        """One line a human or a log can read without the dashboard."""
        parts: list[str] = []
        for entry in self.status().get("destinations", []):
            parts.append(
                "{title}: {done}/{total} ({pct}%) bytes {bdone}/{btotal} "
                "speed {speed} eta {eta} next_seq {seq} failed {failed}".format(
                    title=entry.get("title") or entry.get("id"),
                    done=entry.get("done"),
                    total=entry.get("total"),
                    pct=entry.get("percent"),
                    bdone=human_bytes(entry.get("bytes_done")),
                    btotal=human_bytes(entry.get("bytes_total")),
                    speed=f"{human_bytes(entry.get('speed_bps'))}/s",
                    eta=entry.get("eta_seconds"),
                    seq=entry.get("next_seq"),
                    failed=entry.get("failed"),
                )
            )
        if not parts:
            return "copy: no channel destination rows"
        last = self._last_source_message_id()
        return "; ".join(parts) + f"; last source message id {last}"

    def _in_flight_destinations(self) -> list[int]:
        """Destinations holding rows a kill left mid-file (not a pending state)."""
        with db.cursor() as cursor:
            return [
                _row_int(row["destination_chat_id"])
                for row in cursor.execute(
                    "SELECT DISTINCT destination_chat_id FROM media_items "
                    "WHERE destination_kind = ? AND state IN "
                    "('Downloading','Uploading','Verifying')",
                    (DESTINATION_TELEGRAM,),
                ).fetchall()
            ]

    def _last_source_message_id(self) -> int:
        with db.cursor() as cursor:
            row = cursor.execute(
                "SELECT MAX(message_id) AS m FROM media_items "
                "WHERE destination_kind = ? AND state IN ('Uploaded','Skipped')",
                (DESTINATION_TELEGRAM,),
            ).fetchone()
        return _row_int(row["m"] if row is not None else 0)

    def auto_resume(self) -> dict[str, Any]:
        """Restart a copy that a VM kill interrupted, with no question asked.

        Nothing happens when the operator paused the run or when no copy rows
        exist. This is what the notebook's launch cell calls, so re-running the
        cells after a drop continues where the destination really is.
        """
        if not getattr(self.ctx.telegram_auth, "authorized", False):
            return {"resumed": False, "reason": "telegram-not-connected"}
        # The operator's pause holds: re-running the launch cells must not
        # start a copy that was paused on purpose.
        if self.ctx.queue_manager.status_label() == "paused":
            return {"resumed": False, "reason": "operator-paused"}
        restore = self.restore_state()
        # A kill mid-file leaves rows in Downloading/Uploading/Verifying. Those
        # are not pending states, so without this the row is invisible below:
        # the count reads zero, auto_resume answers "nothing-pending", and the
        # lecture is never posted while the supervisor keeps calling back into
        # the same dead end. Reconcile FIRST, so a post that really landed is
        # adopted, then put the rest back in the queue.
        if self.ctx.queue_manager.running():
            return {"resumed": False, "reason": "already-running", **restore}
        in_flight = self._in_flight_destinations()
        blocked: dict[int, str] = {}
        for chat_id in in_flight:
            scan = self.reconcile_destination(chat_id)
            if scan.get("error"):
                blocked[chat_id] = str(scan["error"])
        recovered = 0
        held = 0
        for item in db.items_in_states(["Downloading", "Uploading", "Verifying"]):
            if item.destination_kind != DESTINATION_TELEGRAM:
                continue
            if _row_int(item.destination_chat_id) in blocked:
                # The scan could not say whether this file already landed, and
                # its destination id was never saved, so the post-time check has
                # nothing to look up. Re-queueing it here is how one lecture ends
                # up in the channel twice; it stays where the kill left it and
                # the next resume attempt retries the scan.
                held += 1
                continue
            if self.ctx.queue_manager.try_transition(
                item.id, "NeedsRetry", reason="channel recovered after restart"
            ):
                recovered += 1
        if recovered:
            db.add_event("", "copy", "in-flight rows recovered on resume", {"rows": recovered})
        if blocked:
            db.add_event(
                "",
                "copy",
                "resume held back: destination scan failed",
                {"destinations": sorted(blocked), "rows_held": held},
            )
        with db.cursor() as cursor:
            pending = cursor.execute(
                "SELECT COUNT(*) AS n FROM media_items WHERE destination_kind = ? "
                "AND state IN ('Pending','NeedsRetry','Downloaded','Paused','Failed')",
                (DESTINATION_TELEGRAM,),
            ).fetchone()
        pending_count = _row_int(pending["n"] if pending is not None else 0)
        if blocked:
            # A channel that could not be read is not resumed at all: the next
            # attempt retries the scan rather than risking a second post.
            return {
                "resumed": False,
                "reason": "scan-failed",
                "blocked": blocked,
                "held": held,
                "pending": pending_count,
                **restore,
            }
        if pending_count <= 0:
            return {"resumed": False, "reason": "nothing-pending", **restore}
        with db.cursor() as cursor:
            destinations = [
                _row_int(row["destination_chat_id"])
                for row in cursor.execute(
                    "SELECT DISTINCT destination_chat_id FROM media_items "
                    "WHERE destination_kind = ? AND state IN "
                    "('Pending','NeedsRetry','Downloaded','Paused','Failed')",
                    (DESTINATION_TELEGRAM,),
                ).fetchall()
            ]
        reconciled = set(in_flight)
        for chat_id in destinations:
            if chat_id not in reconciled:
                scan = self.reconcile_destination(chat_id)
                if scan.get("error"):
                    blocked[chat_id] = str(scan["error"])
            self.reset_gate(chat_id)
        # Resume through the CHANNEL start, never through start_selected(): that
        # is the Drive start, it asks drive_folders for a destination folder and
        # refuses with "no destination folder selected" when there is none,
        # which is why a restart could not resume a channel copy at all. A copy
        # into a channel never sends a byte to Drive and needs no folder.
        started: dict[str, Any] = {"status": "idle", "started": 0}
        for chat_id in destinations:
            if chat_id in blocked:
                continue
            try:
                started = self.ctx.queue_manager.start_channel_copy(chat_id)
            except NothingSelectedError:
                continue
            break
        if blocked and started.get("status") != "running":
            return {
                "resumed": False,
                "reason": "scan-failed",
                "blocked": blocked,
                "held": held,
                "pending": pending_count,
                **restore,
            }
        _log.info("copy auto-resume: %s", self.status_line())
        return {
            "resumed": True,
            "pending": pending_count,
            "start": started,
            "blocked": blocked,
            **restore,
        }

    def supervise_once(self) -> dict[str, Any]:
        """Watchdog for a long copy: notice a silent run and restart it.

        A VM kill, a dead MTProto socket or a wedged GetFile leaves the queue
        looking busy while nothing moves. Nothing else notices, so the
        notebook's supervisor cell calls this on a timer. A restart goes
        through auto_resume, which reconciles the destination first, so rows
        that already landed are adopted instead of posted again.
        """
        if not getattr(self.ctx.telegram_auth, "authorized", False):
            return {"state": "telegram-not-connected", "stalled": False, "pending": 0}
        with db.cursor() as cursor:
            rows = cursor.execute(
                # Per destination, not one global maximum: a channel that keeps
                # posting used to hide a channel that had stopped completely.
                # Every unfinished state counts, not a hand-written list: a row a
                # kill left in Verifying used to be invisible here. Stopped stays
                # out, because a stop the operator asked for is final.
                "SELECT destination_chat_id AS chat_id, COUNT(*) AS pending, "
                "MAX(updated_at) AS last_at FROM media_items "
                "WHERE destination_kind = ? AND state NOT IN "
                "('Uploaded','Skipped','Stopped','Deleted') "
                "GROUP BY destination_chat_id",
                (DESTINATION_TELEGRAM,),
            ).fetchall()
        now = datetime.now(timezone.utc)
        pending = 0
        silent_by: dict[int, float] = {}
        for row in rows or []:
            count = _row_int(row["pending"] if row is not None else 0)
            if count <= 0:
                continue
            chat_id = _row_int(row["chat_id"] if row is not None else 0)
            pending += count
            silent = 0.0
            last_at = str(row["last_at"] or "") if row is not None else ""
            if last_at:
                try:
                    silent = max(0.0, (now - _parse_iso(last_at)).total_seconds())
                except (TypeError, ValueError):
                    silent = 0.0
            silent_by[chat_id] = silent
        if pending <= 0:
            self._stall_streak = 0
            self._stall_by_destination.clear()
            return {"state": "idle", "stalled": False, "pending": 0}
        # running is a METHOD on QueueManager: it asks whether a run future is
        # still alive. Testing the bound method itself is always true, which made
        # a killed run look busy forever and left the restart branch below dead.
        running = bool(self.ctx.queue_manager.running())
        silent_now = {chat: value for chat, value in silent_by.items() if value >= COPY_STALL_SECONDS}
        result = {
            "state": "running",
            "stalled": False,
            "pending": pending,
            "running": running,
            "silent_seconds": int(max(silent_by.values())) if silent_by else 0,
            "silent_destinations": {str(chat): int(value) for chat, value in silent_by.items()},
            "stalled_destinations": [],
            "status_line": self.status_line(),
        }
        if not running:
            self._stall_streak = 0
            self._stall_by_destination.clear()
            result["state"] = "restarted"
            result["auto_resume"] = self.auto_resume()
            return result
        for chat in list(self._stall_by_destination):
            if chat not in silent_now:
                self._stall_by_destination[chat] = 0
        if not silent_now:
            self._stall_streak = 0
            return result
        named: list[int] = []
        advanced: list[dict[str, Any]] = []
        for chat in sorted(silent_now):
            strikes = int(self._stall_by_destination.get(chat, 0)) + 1
            self._stall_by_destination[chat] = strikes
            if strikes < 2:
                continue
            named.append(chat)
            if strikes >= 3:
                moved = self._advance_past_stuck(chat)
                if moved:
                    advanced.append(moved)
                    self._stall_by_destination[chat] = 0
        # One silent cycle is already worth saying out loud, which is what the
        # single-destination case has always done. A destination is only NAMED as
        # stalled on its second strike, and only its stuck row is parked on the
        # third, so a healthy channel keeps the run alive in between.
        if silent_now:
            result["stalled"] = True
            result["state"] = "stalled"
            result["stalled_destinations"] = named
            if advanced:
                result["advanced_rows"] = advanced
            print(
                f"copy: {len(silent_now)} destination(s) silent for "
                f"{int(max(silent_now.values())) / 60:.0f} min with {pending} pending "
                f"(strikes {[(c, self._stall_by_destination.get(c, 0)) for c in sorted(silent_now)]})",
                flush=True,
            )
        # The whole run stops only when EVERY destination with work is silent, and
        # only on the second such cycle. One dead channel must never end a run
        # that is still delivering into another.
        if silent_now and len(silent_now) == len(silent_by):
            self._stall_streak += 1
            if self._stall_streak >= 2:
                self.ctx.queue_manager.stop()
                self._stall_streak = 0
                result["state"] = "stopped-stalled"
        else:
            self._stall_streak = 0
        return result

    def _advance_past_stuck(self, destination_chat_id: int) -> dict[str, Any] | None:
        """Park the row holding a destination's order gate, then move past it.

        The row is marked NeedsRetry with a reason, so it stays visible as
        unfinished, appears in the final report and shows as a gap in the index.
        Nothing is deleted and nothing is skipped silently. The advance is handed
        to the runtime loop because that is where the gate's waiters are woken.
        """
        gate = self.gate_for(int(destination_chat_id))
        seq = int(gate.next_seq)
        with db.cursor() as cursor:
            row = cursor.execute(
                "SELECT id FROM media_items WHERE destination_kind = ? AND destination_chat_id = ? "
                "AND state NOT IN ('Uploaded','Skipped','Stopped','Deleted') "
                "AND dest_seq = ? LIMIT 1",
                (DESTINATION_TELEGRAM, int(destination_chat_id), seq),
            ).fetchone()
        if row is None:
            return None
        item_id = str(row["id"])
        reason = f"stalled at position {seq}"
        try:
            self.ctx.queue_manager.transition(
                item_id,
                "NeedsRetry",
                reason=reason,
                last_error=f"no progress at this position for {int(COPY_STALL_SECONDS)}s",
            )
        except Exception as exc:  # noqa: BLE001 - a watchdog must never raise
            _log.warning("watchdog could not park %s: %s", item_id, type(exc).__name__)
            return None
        self._advance_gate_on_loop(gate, seq)
        return {"id": item_id, "destination": int(destination_chat_id), "seq": seq, "reason": reason}

    def _advance_gate_on_loop(self, gate: "OrderGate", seq: int) -> None:
        """Run gate.advance on the shared loop; close the coroutine if there is none."""
        coro = gate.advance(seq)
        aio = getattr(self.ctx, "aio", None)
        for name in ("run", "submit"):
            runner = getattr(aio, name, None)
            if runner is None:
                continue
            try:
                runner(coro)
                return
            except TypeError:
                continue
            except Exception as exc:  # noqa: BLE001
                _log.warning("watchdog gate advance failed: %s", type(exc).__name__)
                break
        close = getattr(coro, "close", None)
        if close:
            close()

    # ---- saved channels and one-off uploads --------------------------------
    #
    # The dashboard shows a channel list instead of asking for a link on every
    # action, and it can put one local file into a channel without a copy run.
    # Resolution lives here because it needs the Telegram client; the list
    # itself is plain settings data in :mod:`teledrive.channels`.

    def resolve_channel(self, target: Any) -> dict[str, Any]:
        """Resolve an invite link, a t.me link, an @username or an id."""
        return self._resolve_ref(target).as_dict()

    def save_channel(self, target: Any, note: str = "") -> dict[str, Any]:
        """Resolve a channel and keep it in the list the panel shows."""
        ref = self._resolve_ref(target)
        entry = channels.add(ref.as_dict(), note)
        db.add_event(
            "",
            "channels",
            "channel saved",
            {"chat_id": entry["id"], "title": entry["title"]},
        )
        return entry

    def list_channels(self) -> list[dict[str, Any]]:
        return channels.list_saved()

    def forget_channel(self, chat_id: Any) -> dict[str, Any]:
        result = channels.remove(chat_id)
        if result.get("removed"):
            db.add_event("", "channels", "channel removed", {"chat_id": result["id"]})
        return result

    def upload_file(self, destination: Any, file_path: str, caption: str = "") -> dict[str, Any]:
        """Post one local file into a channel: video as video, anything else as a file.

        Nothing is queued and no row is created. This is the "put this file in
        that channel now" action, so a failure is reported to the caller rather
        than parked for a retry nobody would watch.
        """
        ref = self._resolve_ref(destination)
        path = Path(str(file_path or "")).expanduser()
        if not path.is_file():
            raise TeleDriveError(
                "file not found: %s" % (path.name or str(file_path or "")), "err.file_missing"
            )
        client = self._telegram()
        probe = probe_media(path)
        as_video = bool(
            getattr(probe, "is_video", False)
            and getattr(probe, "width", 0)
            and getattr(probe, "height", 0)
        )
        if as_video:
            message = self.ctx.aio.run(
                client.send_channel_video(
                    ref.chat_id, str(path), path.name, probe, caption=caption or None
                )
            )
        else:
            message = self.ctx.aio.run(
                client.send_channel_document(
                    ref.chat_id, str(path), path.name, caption=caption or None
                )
            )
        message_id = int(getattr(message, "id", 0) or 0)
        result = {
            "sent": True,
            "chat_id": ref.chat_id,
            "title": ref.title,
            "name": path.name,
            "kind": "video" if as_video else "document",
            "message_id": message_id,
            "size_bytes": path.stat().st_size,
        }
        db.add_event(
            "",
            "channels",
            "file uploaded",
            {"chat_id": ref.chat_id, "name": path.name, "message_id": message_id},
        )
        return result
