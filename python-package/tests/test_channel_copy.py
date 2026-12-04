"""Channel-copy engine: state keys, ordering, index text, probe, resume.

These tests cover the parts that must be right before any byte moves: the
identity of a row (destination + source channel + source message id), the
strict posting order, the index text Telegram will accept, the video/document
decision, and the resume path that must never post a lecture twice.
"""
from __future__ import annotations

import asyncio
import json
import sqlite3
from types import SimpleNamespace

import pytest

from teledrive import database as db
from teledrive.channel_copy import (
    DESTINATION_TELEGRAM,
    ChannelCopyService,
    OrderGate,
    destination_counts,
    index_entries,
    next_sequence,
    save_index_state,
    index_state,
)
from teledrive.channel_index import IndexEntry, build_index_parts, message_link
from teledrive.media_probe import parse_ffprobe_json, probe_from_extension
from teledrive.models import MediaItem


class _FakeAio:
    """Minimal stand-in for AsyncRuntime: run a coroutine to completion."""

    def run(self, coro):
        return asyncio.run(coro)


class DocumentAttributeFilename:  # name matters: the engine matches on it
    def __init__(self, file_name: str) -> None:
        self.file_name = file_name


class _Document:
    def __init__(self, size: int, name: str) -> None:
        self.size = size
        self.attributes = [DocumentAttributeFilename(name)]
        self.id = abs(hash(name)) % 10_000


class _Message:
    def __init__(self, message_id: int, size: int, name: str) -> None:
        self.id = message_id
        self.document = _Document(size, name) if size else None
        self.date = None


class _FakeClient:
    def __init__(self, messages=None) -> None:
        self._messages = list(messages or [])

    async def iter_channel_documents(self, chat, limit=None):
        for message in self._messages:
            yield message


def _service(messages=None) -> ChannelCopyService:
    client = _FakeClient(messages)
    queue_manager = SimpleNamespace(bulk_enqueue=lambda items: list(items), pause=lambda: {}, resume=lambda: {}, stop=lambda: {})
    ctx = SimpleNamespace(
        aio=_FakeAio(),
        telegram_auth=SimpleNamespace(authorized=True, client=client),
        drive_client=None,
        queue_manager=queue_manager,
    )
    queue_manager.ctx = ctx
    service = ChannelCopyService(ctx)
    return service


def _row(message_id: int, seq: int, state: str = "Pending", name: str | None = None,
         size: int = 100, dest: int = 5615924620, dest_message_id: int = 0) -> MediaItem:
    return MediaItem(
        id=f"item-{dest}-{message_id}",
        source_key=f"-1003722562419:{message_id}",
        chat_id=-1003722562419,
        chat_title="Dr.Ta7",
        message_id=message_id,
        original_name=name or f"lecture {message_id}.mp4",
        safe_name=(name or f"lecture {message_id}.mp4"),
        size_bytes=size,
        state=state,
        destination_kind=DESTINATION_TELEGRAM,
        destination_chat_id=dest,
        destination_title="Dr ta7",
        destination_message_id=dest_message_id,
        dest_seq=seq,
    )


# ---- identity ---------------------------------------------------------------


def test_same_source_can_go_to_drive_and_to_a_channel():
    """UNIQUE(source_key) became UNIQUE(source_key, destination, chat id)."""
    drive_row = _row(7, 1)
    drive_row.destination_kind = "drive"
    drive_row.destination_chat_id = 0
    db.upsert_item(drive_row)
    db.upsert_item(_row(7, 1))
    assert destination_counts(5615924620)["total"] == 1


def test_a_second_row_for_the_same_destination_and_message_is_refused():
    db.upsert_item(_row(9, 1))
    duplicate = _row(9, 1)
    duplicate.id = "another-id"
    with pytest.raises(sqlite3.IntegrityError):
        db.upsert_item(duplicate)


def test_state_is_keyed_on_source_channel_and_message_id_only():
    db.upsert_item(_row(11, 1, state="Uploaded", name="a.mp4", dest_message_id=101))
    # Same name and size, different source message: a new row, not a duplicate.
    db.upsert_item(_row(12, 2, state="Pending", name="a.mp4"))
    counts = destination_counts(5615924620)
    assert counts["total"] == 2
    assert counts["done"] == 1


# ---- ordering ---------------------------------------------------------------


def test_order_gate_blocks_a_later_sequence_until_earlier_ones_post():
    async def scenario():
        gate = OrderGate(1)
        posted: list[int] = []

        async def post(seq: int) -> None:
            await gate.wait_turn(seq)
            posted.append(seq)
            await gate.advance(seq)

        later = asyncio.create_task(post(3))
        middle = asyncio.create_task(post(2))
        await asyncio.sleep(0.05)
        assert posted == []
        await post(1)
        await asyncio.gather(later, middle)
        return posted

    assert asyncio.run(scenario()) == [1, 2, 3]


def test_a_skipped_item_releases_the_gate_instead_of_stalling_the_run():
    async def scenario():
        gate = OrderGate(1)
        posted: list[int] = []

        async def post(seq: int) -> None:
            await gate.wait_turn(seq)
            posted.append(seq)
            await gate.advance(seq)

        waiting = asyncio.create_task(post(2))
        await asyncio.sleep(0.05)
        await gate.advance(1)  # item 1 failed permanently
        await waiting
        return posted

    assert asyncio.run(scenario()) == [2]


def test_resume_starts_after_the_last_terminal_sequence():
    db.upsert_item(_row(1, 1, state="Uploaded", dest_message_id=11))
    db.upsert_item(_row(2, 2, state="Failed"))
    db.upsert_item(_row(3, 3, state="Pending"))
    assert next_sequence(5615924620) == 3


# ---- index ------------------------------------------------------------------


def test_index_parts_stay_inside_the_telegram_message_limit():
    entries = [
        IndexEntry(seq=i, name=f"محاضرة رقم {i} — respiratory physiology part {i}.mp4", size_bytes=120_000_000, message_id=1000 + i)
        for i in range(1, 241)
    ]
    parts = build_index_parts(entries, chat_id=-1001234567890, username="drali")
    assert len(parts) > 1
    assert all(len(part) <= 4096 for part in parts)
    assert "(1/" in parts[0]
    assert all("https://t.me/drali/" in part for part in parts)
    # every lecture appears exactly once across the parts
    joined = "\n".join(parts)
    assert joined.count("https://t.me/drali/") == 240


def test_private_channel_links_use_the_internal_form():
    assert message_link(-1001234567890, 42) == "https://t.me/c/1234567890/42"
    assert message_link(-1001234567890, 42, "@chan") == "https://t.me/chan/42"


def test_gap_is_visible_in_the_index():
    db.upsert_item(_row(1, 1, state="Uploaded", dest_message_id=501))
    db.upsert_item(_row(2, 2, state="Failed"))
    entries = index_entries(5615924620)
    assert [entry.seq for entry in entries] == [1, 2]
    assert entries[1].is_gap
    parts = build_index_parts(entries, chat_id=5615924620, username="ta7")
    assert "not copied" in parts[0]


# ---- probe ------------------------------------------------------------------


def test_probe_reads_a_video_stream_into_telegram_attributes():
    probe = parse_ffprobe_json(
        {
            "streams": [{"codec_type": "video", "width": 1280, "height": 720, "duration": "1843.62"}],
            "format": {"duration": "1843.62"},
        }
    )
    assert probe.kind == "video" and probe.is_video
    assert (probe.width, probe.height) == (1280, 720)
    assert probe.duration == 1844


def test_probe_without_a_video_stream_is_a_document():
    probe = parse_ffprobe_json({"streams": [{"codec_type": "audio", "duration": "12"}]})
    assert probe.kind == "document"


def test_probe_without_dimensions_falls_back_to_document():
    probe = parse_ffprobe_json({"streams": [{"codec_type": "video", "duration": "10"}]})
    assert probe.kind == "document"


def test_extension_fallback_only_claims_known_video():
    assert probe_from_extension("lecture.mp4").kind == "video"
    assert probe_from_extension("notes.pdf").kind == "document"


# ---- durability -------------------------------------------------------------


def test_state_snapshot_carries_the_source_identity_and_index():
    db.upsert_item(_row(1, 1, state="Uploaded", dest_message_id=501))
    save_index_state(5615924620, [900], [901], built_count=1)
    service = _service()
    snapshot = service.state_snapshot()
    assert snapshot["schema"] == 1
    row = snapshot["rows"][0]
    assert row["chat_id"] == -1003722562419
    assert row["message_id"] == 1
    assert row["destination_chat_id"] == 5615924620
    assert snapshot["index"][0]["built_count"] == 1


def test_restore_rebuilds_rows_and_requeues_in_flight_items():
    db.upsert_item(_row(1, 1, state="Uploaded", dest_message_id=501))
    db.upsert_item(_row(2, 2, state="Uploading"))
    service = _service()
    service.persist_state()
    with db.cursor() as cursor:
        cursor.execute("DELETE FROM media_items")
    result = service.restore_state()
    assert result["restored"] == 2
    assert db.get_item("item-5615924620-1").state == "Uploaded"
    # An item caught mid-upload by a hard kill is NOT done.
    assert db.get_item("item-5615924620-2").state == "Pending"


def test_reconcile_adopts_a_message_that_landed_before_the_kill():
    db.upsert_item(_row(1, 1, state="Uploaded", dest_message_id=501))
    db.upsert_item(_row(2, 2, state="Pending"))
    db.upsert_item(_row(3, 3, state="Pending"))
    messages = [
        _Message(501, 100, "lecture 1.mp4"),
        _Message(502, 100, "lecture 2.mp4"),  # landed, row never updated
    ]
    service = _service(messages)
    result = service.reconcile_destination(5615924620)
    assert result["adopted"] == 1
    assert db.get_item("item-5615924620-2").destination_message_id == 502
    assert db.get_item("item-5615924620-3").state == "Pending"


def test_reconcile_never_claims_one_message_twice():
    db.upsert_item(_row(1, 1, state="Pending", name="same.mp4"))
    db.upsert_item(_row(2, 2, state="Pending", name="same.mp4"))
    messages = [_Message(700, 100, "same.mp4")]
    service = _service(messages)
    result = service.reconcile_destination(5615924620)
    assert result["adopted"] == 1
    claimed = [
        db.get_item("item-5615924620-1").destination_message_id,
        db.get_item("item-5615924620-2").destination_message_id,
    ]
    assert sorted(claimed) == [0, 700]


def test_status_line_reports_progress_and_last_source_message():
    db.upsert_item(_row(1, 1, state="Uploaded", dest_message_id=501))
    db.upsert_item(_row(2, 2, state="Pending"))
    service = _service()
    line = service.status_line()
    assert "1/2" in line
    assert "50.0%" in line
    assert "last source message id 1" in line


# ---- supervisor (a kill or a wedged socket must not need a human) -----------


def test_supervise_is_idle_when_no_copy_rows_exist():
    out = _service().supervise_once()
    assert out["state"] == "idle"
    assert out["pending"] == 0


def test_supervise_restarts_a_pending_copy_that_is_not_running():
    db.upsert_item(_row(31, 1, state="Pending"))
    service = _service()
    service.ctx.queue_manager.running = False
    calls = {"n": 0}

    def fake_resume():
        calls["n"] += 1
        return {"resumed": True}

    service.auto_resume = fake_resume
    out = service.supervise_once()
    assert out["state"] == "restarted"
    assert calls["n"] == 1


def test_supervise_flags_a_silent_run_and_stops_it_on_the_second_strike():
    item = _row(41, 1, state="Uploading")
    db.upsert_item(item)
    # upsert stamps updated_at=now, so backdate the row the way a wedged run
    # would look: the last thing written to it was long ago.
    with db.cursor() as cursor:
        cursor.execute(
            "UPDATE media_items SET updated_at = ? WHERE id = ?",
            ("2026-12-04T00:00:00+00:00", item.id),
        )
    stops = {"n": 0}
    service = _service()
    service.ctx.queue_manager.running = True
    service.ctx.queue_manager.stop = lambda: stops.__setitem__("n", stops["n"] + 1) or {}
    first = service.supervise_once()
    assert first["stalled"] is True
    assert first["state"] == "stalled"
    assert stops["n"] == 0
    second = service.supervise_once()
    assert second["state"] == "stopped-stalled"
    assert stops["n"] == 1


def test_supervise_does_not_call_a_moving_copy_stalled():
    db.upsert_item(_row(51, 1, state="Uploading"))
    service = _service()
    service.ctx.queue_manager.running = True
    out = service.supervise_once()
    assert out["stalled"] is False
    assert out["state"] == "running"
