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
import time
from types import SimpleNamespace

import pytest

from pathlib import Path

from teledrive import channel_copy
from teledrive import database as db
from teledrive.config import COPY_STAGE_TTL_SECONDS
from teledrive.channel_copy import (
    DESTINATION_TELEGRAM,
    ChannelCopyService,
    OrderGate,
    StagingBudget,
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


def test_reconcile_keeps_matching_after_an_unposted_earlier_row():
    """F-01: one unposted earlier row must not stop later rows being adopted."""
    db.upsert_item(_row(1, 1, state="Uploaded", dest_message_id=501))
    db.upsert_item(_row(2, 2, state="Pending", name="lecture 2.mp4"))  # never reached the channel
    db.upsert_item(_row(3, 3, state="Pending"))
    messages = [
        _Message(501, 100, "lecture 1.mp4"),
        _Message(502, 100, "lecture 3.mp4"),  # landed before the kill, row never updated
    ]
    service = _service(messages)
    result = service.reconcile_destination(5615924620)
    assert result["adopted"] == 1
    assert db.get_item("item-5615924620-3").destination_message_id == 502
    assert db.get_item("item-5615924620-2").destination_message_id == 0


def test_duplicate_check_finds_a_post_older_than_the_scan_window(tmp_path, monkeypatch):
    """F-02: the stored source message id finds the copy even beyond the newest 50."""
    old = _PostedMessage(9, 24, "IMMUNOLOGY 2.mp4")
    newer = [_PostedMessage(10 + i, 24, f"other {i}.mp4") for i in range(60)]
    client = _WindowClient([old, *newer])
    service = _pipeline_service(client)
    monkeypatch.setattr(channel_copy, "probe_media", lambda path: _video_probe())
    # The row for source message 2 already recorded its destination id ...
    db.upsert_item(_row(2, 2, state="Uploaded", name="IMMUNOLOGY 2.mp4", dest_message_id=9))
    # ... but this in-memory copy was loaded before that write.
    item, path = _lecture(tmp_path, 2, 24, "IMMUNOLOGY 2.mp4")

    result = asyncio.run(service.upload_item(item, path))

    assert client.posts == []
    assert result["kind"] == "existing"
    assert result["message_id"] == 9


def test_a_different_file_with_the_same_name_and_size_is_not_skipped(tmp_path, monkeypatch):
    """F-02: name and size alone never prove that a channel message is our file."""
    already = _PostedMessage(9, 24, "IMMUNOLOGY 2.mp4")  # a different source file, no row claims it
    client = _WindowClient([already])
    service = _pipeline_service(client)
    monkeypatch.setattr(channel_copy, "probe_media", lambda path: _video_probe())
    item, path = _lecture(tmp_path, 7, 24, "IMMUNOLOGY 2.mp4")

    result = asyncio.run(service.upload_item(item, path))

    assert client.posts == [("video", 5615924620, "IMMUNOLOGY 2.mp4")]
    assert result["kind"] == "video"


def test_a_failed_lookup_of_the_stored_message_never_reposts(tmp_path, monkeypatch):
    """F-02 review: a lookup that raises must stop the upload, never post a second copy."""
    client = _LostLookupClient([_PostedMessage(9, 24, "OLD.mp4")])
    service = _pipeline_service(client)
    monkeypatch.setattr(channel_copy, "probe_media", lambda path: _video_probe())
    item, path = _lecture(tmp_path, 6, 24, "OLD.mp4")
    item.destination_message_id = 9
    with pytest.raises(Exception):
        asyncio.run(service.upload_item(item, path))
    assert client.posts == []


def test_read_back_refuses_a_destination_message_with_no_size_name_or_id(tmp_path):
    """F-06: a read-back that lacks size, name or message id must not pass."""
    service = _pipeline_service(_PipelineClient(size=24))
    item, path = _lecture(tmp_path, 3, 24, "lecture.mp4")
    probe = _video_probe()

    ok = service._verify_posted(item, path, _PostedMessage(9, 24, "lecture.mp4"), "video", "x", probe)
    assert ok["message_id"] == 9
    for bad in (
        _PostedMessage(9, 0, "lecture.mp4"),
        _PostedMessage(9, 24, ""),
        _PostedMessage(0, 24, "lecture.mp4"),
    ):
        with pytest.raises(Exception):
            service._verify_posted(item, path, bad, "video", "x", probe)


class _IndexTelegram:
    def __init__(self) -> None:
        self.next_id = 100
        self.deleted: list[int] = []

    async def send_channel_text(self, chat, text, reply_to=None):
        self.next_id += 1
        return SimpleNamespace(id=self.next_id)

    async def pin_channel_message(self, chat, message_id):
        return None

    async def delete_channel_messages(self, chat, ids):
        self.deleted.extend(int(i) for i in ids)


def test_a_refresh_removes_every_older_index_part():
    """F-07: a refresh deletes the older pinned parts too, not only the old bottom copies."""
    from teledrive.channel_index import publish_index

    telegram = _IndexTelegram()
    first = asyncio.run(publish_index(telegram, 5, ["part one", "part two"]))
    second = asyncio.run(
        publish_index(
            telegram,
            5,
            ["part one", "part two"],
            previous_bottom_ids=first["bottom_ids"],
            previous_pinned_ids=first["pinned_ids"],
        )
    )

    assert sorted(telegram.deleted) == sorted(first["pinned_ids"] + first["bottom_ids"])
    assert not set(telegram.deleted) & set(second["pinned_ids"] + second["bottom_ids"])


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
    # running is a METHOD on QueueManager; a bool here would be called and fail.
    service.ctx.queue_manager.running = lambda: False
    calls = {"n": 0}

    def fake_resume():
        calls["n"] += 1
        return {"resumed": True}

    service.auto_resume = fake_resume
    out = service.supervise_once()
    assert out["state"] == "restarted"
    assert calls["n"] == 1


def test_auto_resume_while_paused_starts_nothing_and_says_why():
    """F-05: re-running the launch cells must not resume a copy the operator paused."""
    db.upsert_item(_row(41, 1, state="Pending"))
    service = _service()
    queue = service.ctx.queue_manager
    started = []
    queue.start_selected = lambda item_ids=None: started.append(item_ids) or {"status": "running", "started": 1}
    queue.status_label = lambda: "paused"
    out = service.auto_resume()
    assert started == []
    assert out["resumed"] is False
    assert out["reason"] == "operator-paused"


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
    service.ctx.queue_manager.running = lambda: True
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
    service.ctx.queue_manager.running = lambda: True
    out = service.supervise_once()
    assert out["stalled"] is False
    assert out["state"] == "running"


# ---- parallel staging, ordered posting --------------------------------------


class _Handle:
    """What an upload returns: a file reference, not a message."""

    def __init__(self, name: str) -> None:
        self.name = name


class _PipelineClient(_FakeClient):
    """Records the two halves apart: the upload (parallel) and the post (ordered)."""

    def __init__(self, size: int = 24) -> None:
        super().__init__()
        self.uploads: list[dict] = []
        self.posts: list[tuple] = []
        self.captions: list[str] = []
        self._next_id = 500
        self.size = size

    async def upload_bytes(self, file_path, workers=1, progress_callback=None):
        self.uploads.append({"path": str(file_path), "workers": int(workers)})
        if progress_callback is not None:
            progress_callback(self.size, self.size)
        return _Handle(Path(file_path).name)

    async def post_uploaded_video(self, chat, handle, filename, probe, caption=None, reply_to=None):
        self.captions.append(str(caption or ""))
        self.posts.append(("video", int(chat), filename))
        self._next_id += 1
        return _Message(self._next_id, self.size, filename)

    async def post_uploaded_document(self, chat, handle, filename, caption=None, reply_to=None):
        self.captions.append(str(caption or ""))
        self.posts.append(("document", int(chat), filename))
        self._next_id += 1
        return _Message(self._next_id, self.size, filename)


def _video_probe():
    return parse_ffprobe_json(
        {
            "streams": [{"codec_type": "video", "width": 1280, "height": 720, "duration": "1843.62"}],
            "format": {"duration": "1843.62"},
        }
    )


def _pipeline_service(client):
    queue_manager = SimpleNamespace(
        bulk_enqueue=lambda items: list(items), pause=lambda: {}, resume=lambda: {}, stop=lambda: {}
    )
    ctx = SimpleNamespace(
        aio=_FakeAio(),
        telegram_auth=SimpleNamespace(authorized=True, client=client),
        drive_client=None,
        queue_manager=queue_manager,
    )
    queue_manager.ctx = ctx
    return ChannelCopyService(ctx)


def _lecture(tmp_path, seq: int, size: int = 24, name: str = "lecture.mp4"):
    path = tmp_path / f"{seq}-{name}"
    path.write_bytes(b"x" * size)
    item = _row(seq, seq, name=name, size=size)
    item.temp_path = str(path)
    return item, path


def test_a_lecture_is_uploaded_once_then_posted_as_one_playable_video(tmp_path, monkeypatch):
    """uploadMedia plus sendMedia: one message per source message, playable."""
    client = _PipelineClient(size=24)
    service = _pipeline_service(client)
    monkeypatch.setattr(channel_copy, "probe_media", lambda path: _video_probe())
    item, path = _lecture(tmp_path, 1, 24, "lecture 1.mp4")

    result = asyncio.run(service.upload_item(item, path))

    assert len(client.uploads) == 1
    assert client.posts == [("video", 5615924620, "lecture 1.mp4")]
    assert result["kind"] == "video"
    assert result["message_id"] == 501


def test_a_handle_that_went_stale_while_waiting_is_uploaded_again(tmp_path, monkeypatch):
    """A dead file reference is re-uploaded, never posted as a lost lecture."""
    client = _PipelineClient(size=24)
    service = _pipeline_service(client)
    monkeypatch.setattr(channel_copy, "probe_media", lambda path: _video_probe())
    item, path = _lecture(tmp_path, 2, 24, "lecture 2.mp4")

    async def scenario():
        staged = await service.stage_upload(item, path)
        # the post order left it waiting past the handle's lifetime
        staged["staged_at"] = time.monotonic() - (COPY_STAGE_TTL_SECONDS + 60)
        return await service.post_staged(item, path, staged)

    result = asyncio.run(scenario())

    assert len(client.uploads) == 2
    assert client.posts == [("video", 5615924620, "lecture 2.mp4")]
    assert result["message_id"] == 501


def test_uploads_finish_out_of_order_while_posts_stay_in_source_order(tmp_path, monkeypatch):
    monkeypatch.setattr(channel_copy, "COPY_KEEP_ORDER", True)  # strict-order mode
    """The gate must order posts only; uploads run N-wide, not one at a time."""
    client = _PipelineClient(size=24)
    service = _pipeline_service(client)
    monkeypatch.setattr(channel_copy, "probe_media", lambda path: _video_probe())
    items = [_lecture(tmp_path, seq, 24, f"lecture {seq}.mp4") for seq in (1, 2, 3)]

    async def scenario():
        gate = service.gate_for(5615924620)
        upload_order: list[int] = []

        async def run_one(item, path, delay):
            await asyncio.sleep(delay)
            staged = await service.stage_upload(item, path)
            upload_order.append(int(item.dest_seq))
            await gate.wait_turn(int(item.dest_seq))
            await service.post_staged(item, path, staged)
            await gate.advance(int(item.dest_seq))

        await asyncio.gather(
            run_one(*items[0], 0.06),
            run_one(*items[1], 0.03),
            run_one(*items[2], 0.0),
        )
        return upload_order

    upload_order = asyncio.run(scenario())

    assert upload_order == [3, 2, 1]  # newest file uploaded first
    assert [post[2] for post in client.posts] == [
        "lecture 1.mp4",
        "lecture 2.mp4",
        "lecture 3.mp4",
    ]


def test_staged_bytes_are_capped_and_the_fan_out_drops_before_the_disk_fills():
    budget = StagingBudget(max_bytes=1000, min_free_bytes=100)
    assert budget.workers(8) == 8
    budget.reserve("/a", 500)
    assert budget.staged_bytes == 500 and budget.workers(8) == 4
    budget.reserve("/b", 260)
    assert budget.staged_bytes == 760 and budget.workers(8) == 1
    budget.release("/a")
    assert budget.staged_bytes == 260 and budget.workers(8) == 8


def test_a_nearly_full_disk_drops_to_one_upload_stream():
    budget = StagingBudget(max_bytes=1000, min_free_bytes=100)
    assert budget.workers(8, free_bytes=99) == 1
    assert budget.workers(8, free_bytes=100) == 8


def test_staging_the_same_file_again_never_double_counts_its_bytes():
    budget = StagingBudget(max_bytes=1000, min_free_bytes=0)
    budget.reserve("/a", 400)
    budget.reserve("/a", 400)
    assert budget.staged_bytes == 400
    budget.release("/a")
    assert budget.staged_bytes == 0


def test_a_waiter_for_room_resumes_when_staged_bytes_are_released():
    async def scenario():
        budget = StagingBudget(max_bytes=100, min_free_bytes=0)
        budget.reserve("/big", 100)
        waiter = asyncio.create_task(budget.wait_for_room(50))
        await asyncio.sleep(0.05)
        assert not waiter.done()
        budget.release("/big")
        await asyncio.wait_for(waiter, timeout=5)

    asyncio.run(scenario())


def test_a_file_larger_than_the_whole_cap_still_stages_when_nothing_waits():
    async def scenario():
        budget = StagingBudget(max_bytes=100, min_free_bytes=0)
        await asyncio.wait_for(budget.wait_for_room(500), timeout=1)

    asyncio.run(scenario())


def test_the_posted_video_carries_streaming_attributes_and_the_real_name():
    """The client half of the pair: sendMedia with DocumentAttributeVideo."""
    from types import SimpleNamespace

    from teledrive.telegram_client import TelegramService

    recorded: list[dict] = []

    class _SendFile:
        async def send_file(self, chat, file, **kwargs):
            recorded.append({"chat": chat, "file": file, **kwargs})
            return SimpleNamespace(id=777, document=SimpleNamespace(size=24, attributes=[]))

    async def scenario():
        service = object.__new__(TelegramService)
        service.client = _SendFile()
        return await service.post_uploaded_video(
            5615924620, "handle", "lecture 1.mp4", _video_probe()
        )

    asyncio.run(scenario())

    call = recorded[0]
    assert call["chat"] == 5615924620
    assert call["force_document"] is False
    assert call["supports_streaming"] is True
    assert call["mime_type"] == "video/mp4"
    kinds = {type(attribute).__name__: attribute for attribute in call["attributes"]}
    assert "DocumentAttributeVideo" in kinds
    assert kinds["DocumentAttributeVideo"].supports_streaming is True
    assert (kinds["DocumentAttributeVideo"].w, kinds["DocumentAttributeVideo"].h) == (1280, 720)
    assert kinds["DocumentAttributeFilename"].file_name == "lecture 1.mp4"


def test_seeding_a_row_as_done_stops_it_being_copied_again(monkeypatch):
    """Dr ta7 msg 8 already holds src msg 2; seeding it keeps it out of the run."""
    db.upsert_item(_row(1, 1, state="Uploaded", dest_message_id=501))
    service = _service()
    ref = SimpleNamespace(
        chat_id=5615924620,
        title="Dr ta7",
        can_post=True,
        as_dict=lambda: {"chat_id": 5615924620},
    )
    monkeypatch.setattr(service, "_resolve_ref", lambda value: ref)

    seeded = service.seed_done(
        5615924620, 5615924620, 2, 8, dest_seq=1, name="IMMUNOLOGY 1.mp4", size_bytes=100
    )

    assert seeded["seeded"] is True
    assert destination_counts(5615924620)["done"] == 2
    rows = db.items_for_destination(5615924620)
    seeded_row = [row for row in rows if int(row.message_id) == 2][0]
    assert seeded_row.state == "Uploaded"
    assert int(seeded_row.destination_message_id) == 8
    # Seeding the same one twice is refused rather than duplicated.
    assert service.seed_done(5615924620, 5615924620, 2, 8)["seeded"] is False


def test_the_gate_starts_at_the_lowest_unfinished_position():
    """An adopted lecture with no position must not strand the ordered poster."""
    db.upsert_item(_row(2, 0, state="Uploaded", dest_message_id=8, name="IMMUNOLOGY 1.mp4"))
    db.upsert_item(_row(3, 2, state="Downloaded", name="IMMUNOLOGY 2.mp4"))
    assert next_sequence(5615924620) == 2


def test_an_empty_destination_starts_at_one():
    assert next_sequence(5615924620) == 1


def test_every_posted_file_carries_its_lecture_name_as_the_caption(tmp_path, monkeypatch):
    """He asked for it in his own words: no more nameless files in the channel."""
    client = _PipelineClient(size=24)
    service = _pipeline_service(client)
    monkeypatch.setattr(channel_copy, "probe_media", lambda path: _video_probe())
    item, path = _lecture(tmp_path, 4, 24, "IMMUNOLOGY 2.mp4")

    asyncio.run(service.upload_item(item, path))

    assert client.captions == ["IMMUNOLOGY 2.mp4"]


def test_only_one_worker_can_claim_a_row():
    db.upsert_item(_row(5, 5, state="Downloaded", name="lecture 5.mp4"))
    states = ("Pending", "NeedsRetry", "Downloaded")
    assert db.claim_item("item-5615924620-5", states, "Downloading") is True
    # The claim STICKS: the row is in flight, so a second worker is refused.
    assert db.claim_item("item-5615924620-5", states, "Downloading") is False


class _PostedMessage:
    def __init__(self, message_id: int, size: int, name: str) -> None:
        self.id = message_id
        self.document = _Document(size, name)
        self.message = name


class _DedupeClient(_PipelineClient):
    """A destination that already holds one of our lectures."""

    def __init__(self, size: int = 24, posted=None) -> None:
        super().__init__(size)
        self._posted = list(posted or [])

    async def get_message(self, chat, message_id):
        for message in self._posted:
            if int(message.id) == int(message_id):
                return message
        return None

    async def iter_channel_documents(self, chat, limit=None, newest=False):
        for message in self._posted:
            yield message


class _WindowClient(_PipelineClient):
    """A destination whose scan only sees the newest ``limit`` messages, as Telegram does."""

    def __init__(self, posted, size: int = 24) -> None:
        super().__init__(size)
        self._posted = list(posted)

    async def get_message(self, chat, message_id):
        for message in self._posted:
            if int(message.id) == int(message_id):
                return message
        return None

    async def iter_channel_documents(self, chat, limit=None, newest=False):
        window = list(reversed(self._posted)) if newest else list(self._posted)
        for message in window[: int(limit or len(window))]:
            yield message


class _LostLookupClient(_WindowClient):
    async def get_message(self, chat, message_id):
        raise ConnectionError("network dropped")


def test_a_row_already_in_the_channel_is_not_posted_again(tmp_path, monkeypatch):
    """Layer two: the destination itself is checked before a post."""
    already = _PostedMessage(9, 24, "IMMUNOLOGY 2.mp4")
    client = _DedupeClient(size=24, posted=[already])
    service = _pipeline_service(client)
    monkeypatch.setattr(channel_copy, "probe_media", lambda path: _video_probe())
    item, path = _lecture(tmp_path, 6, 24, "IMMUNOLOGY 2.mp4")
    item.destination_message_id = 9

    result = asyncio.run(service.upload_item(item, path))

    assert client.posts == []
    assert result["message_id"] == 9
    assert result["kind"] == "existing"


def test_a_second_source_message_with_the_same_file_still_posts(tmp_path, monkeypatch):
    """Mirror the source: two source messages carrying one file both appear."""
    already = _PostedMessage(9, 24, "IMMUNOLOGY 2.mp4")
    client = _DedupeClient(size=24, posted=[already])
    service = _pipeline_service(client)
    monkeypatch.setattr(channel_copy, "probe_media", lambda path: _video_probe())
    # The message above is already recorded by ANOTHER row (source msg 6).
    other = _row(6, 6, state="Uploaded", name="IMMUNOLOGY 2.mp4", dest_message_id=9)
    db.upsert_item(other)
    item, path = _lecture(tmp_path, 7, 24, "IMMUNOLOGY 2.mp4")

    result = asyncio.run(service.upload_item(item, path))

    assert client.posts == [("video", 5615924620, "IMMUNOLOGY 2.mp4")]
    assert result["kind"] == "video"


def test_the_state_snapshot_is_written_with_upsert_bytes(monkeypatch):
    """upload_bytes has no file_id: the old call raised TypeError and was lost."""
    calls = []

    class FakeDrive:
        def ensure_folder(self, name):
            return "folder-1"

        def upsert_bytes(self, name, data, parent_id):
            calls.append((name, len(data), parent_id))
            return "file-1"

        def upload_bytes(self, *args, **kwargs):
            raise AssertionError("persist_state must not call upload_bytes")

    service = _service()
    service.ctx.drive_client = FakeDrive()

    result = service.persist_state()

    names = [name for name, _, _ in calls]
    assert "teledrive_copy_state.json" in names
    assert result["drive_file_id"] == "file-1"


def test_the_channel_upload_buffer_defaults_to_eight_files():
    from teledrive.config import COPY_MAX_PENDING_FILES

    assert COPY_MAX_PENDING_FILES == 8


def test_a_bookkeeping_error_never_fails_a_posted_lecture(tmp_path, monkeypatch):
    """The post already happened: a bookkeeping TypeError must not un-post it."""
    from teledrive import transfer_manager as tm

    class Gate:
        async def advance(self, seq):
            return None

    class Service:
        async def post_staged(self, item, path, staged):
            return {"message_id": 99, "kind": "video"}

        def record_success(self, item, result):
            return None

        async def record_success_async(self, item, result):
            return None

        def gate_for(self, chat):
            return Gate()

        def persist_state(self):
            raise TypeError("unexpected keyword argument 'file_id'")

        def status_line(self):
            raise TypeError("boom")

    class Queue:
        def __init__(self):
            self.states = []

        def transition(self, item_id, state, **kwargs):
            self.states.append(state)

        try_transition = transition
        force_state = transition

    class Progress:
        def finish_item(self, item_id, ok):
            return None

    item = _row(9, 9, state="Uploading", name="lecture 9.mp4")
    path = tmp_path / "lecture 9.mp4"
    path.write_bytes(b"x" * 24)

    queue = Queue()
    # channel_copy is resolved from the queue's context, not stored on the manager.
    queue.ctx = SimpleNamespace(channel_copy=Service())
    manager = object.__new__(tm.TransferManager)
    manager._queue = queue
    manager._progress_lock = __import__("threading").Lock()
    manager._last_db_write = {}
    monkeypatch.setattr(tm, "PROGRESS", Progress())

    asyncio.run(manager._run_channel_upload(item, {"probe": None}, path))

    assert queue.states[-1] == "Uploaded"


def test_a_row_left_in_pending_still_ends_uploaded_after_a_post(tmp_path, monkeypatch):
    """The live failure: 'illegal transition Pending -> Verifying' after a post."""
    from teledrive import transfer_manager as tm
    from teledrive.state_machine import can_transition

    class Gate:
        async def advance(self, seq):
            return None

    class Service:
        async def post_staged(self, item, path, staged):
            return {"message_id": 99, "kind": "video"}

        def record_success(self, item, result):
            return None

        async def record_success_async(self, item, result):
            return None

        def gate_for(self, chat):
            return Gate()

        def persist_state(self):
            return {}

        def status_line(self):
            return "copy: ok"

    class Queue:
        """Refuses illegal transitions exactly like the real machine."""

        def __init__(self):
            self.states = []
            self.state = "Pending"

        def transition(self, item_id, state, **kwargs):
            if not can_transition(self.state, state):
                raise RuntimeError(f"illegal transition {self.state} -> {state}")
            self.state = state
            self.states.append(state)

        def try_transition(self, item_id, state, **kwargs):
            if not can_transition(self.state, state):
                return None
            self.state = state
            self.states.append(state)
            return True

        def force_state(self, item_id, state, **kwargs):
            self.state = state
            self.states.append(state)
            return True

    class Progress:
        def finish_item(self, item_id, ok):
            return None

    item = _row(10, 10, state="Pending", name="lecture 10.mp4")
    path = tmp_path / "lecture 10.mp4"
    path.write_bytes(b"x" * 24)

    queue = Queue()
    queue.ctx = SimpleNamespace(channel_copy=Service())
    manager = object.__new__(tm.TransferManager)
    manager._queue = queue
    manager._progress_lock = __import__("threading").Lock()
    manager._last_db_write = {}
    monkeypatch.setattr(tm, "PROGRESS", Progress())

    asyncio.run(manager._run_channel_upload(item, {"probe": None}, path))

    assert queue.state == "Uploaded"


def test_window_lets_the_next_row_in_and_holds_later_rows_out():
    async def scenario():
        gate = channel_copy.OrderGate(next_seq=161)
        entered = []

        async def row(seq):
            await gate.wait_window(seq, 8)
            entered.append(seq)

        # Rows 162..169 arrive first and fill the window except 161's place.
        later = [asyncio.create_task(row(s)) for s in range(162, 175)]
        await asyncio.sleep(0.05)
        assert sorted(entered) == list(range(162, 169))  # 169+ are outside 161..168
        # The next-in-order row still gets in even though others hold slots.
        await asyncio.wait_for(row(161), timeout=1)
        assert 161 in entered
        # Posting 161 moves the window and admits the next row.
        await gate.advance(161)
        await asyncio.sleep(0.05)
        assert 169 in entered and 170 not in entered
        for task in later:
            task.cancel()
        await asyncio.gather(*later, return_exceptions=True)

    asyncio.run(scenario())


def test_next_row_stages_even_when_the_staging_budget_is_full(monkeypatch):
    from teledrive.transfer_manager import TransferManager
    from teledrive.queue_manager import QueueManager

    waited = []

    class Budget:
        async def wait_for_room(self, size, interrupted=None):
            waited.append(size)

    class Svc:
        staging_budget = Budget()

        def gate_for(self, _chat):
            return channel_copy.OrderGate(next_seq=161)

        async def stage_upload(self, item, actual, progress_cb=None, interrupted=None):
            return {"ok": True}

    manager = TransferManager(object(), None, "folder", queue=QueueManager())
    for seq, expect_wait in ((161, False), (165, True)):
        waited.clear()
        item = SimpleNamespace(id="x", dest_seq=seq, destination_chat_id=1, size_bytes=10)
        svc = Svc()
        asyncio.run(manager._stage_channel_item(item, svc, Path("/nonexistent/f")))
        assert bool(waited) is expect_wait


def test_unordered_gate_never_waits_and_ordered_gate_still_does():
    async def scenario():
        free = channel_copy.OrderGate(next_seq=1, ordered=False)
        await asyncio.wait_for(free.wait_turn(500), timeout=1)
        await asyncio.wait_for(free.wait_window(500, 8), timeout=1)
        strict = channel_copy.OrderGate(next_seq=1, ordered=True)
        with pytest.raises(asyncio.TimeoutError):
            await asyncio.wait_for(strict.wait_turn(5), timeout=0.1)

    asyncio.run(scenario())


def test_gates_follow_the_keep_order_setting(monkeypatch):
    for keep in (False, True):
        monkeypatch.setattr(channel_copy, "COPY_KEEP_ORDER", keep)
        service = channel_copy.ChannelCopyService.__new__(channel_copy.ChannelCopyService)
        service._gates = {}
        monkeypatch.setattr(channel_copy, "next_sequence", lambda _c: 1)
        assert service.gate_for(77).ordered is keep
        assert service.reset_gate(77).ordered is keep


def test_parallel_part_upload_sends_every_part_once_and_returns_a_big_handle(tmp_path, monkeypatch):
    from teledrive import telegram_client as tc

    data = bytes(range(256)) * (12 * 1024 * 1024 // 256)  # 12 MB -> 24 parts of 512 KB
    path = tmp_path / "lecture.mp4"
    path.write_bytes(data)
    seen = {}
    in_flight = {"now": 0, "max": 0}

    class Client:
        async def __call__(self, request):
            in_flight["now"] += 1
            in_flight["max"] = max(in_flight["max"], in_flight["now"])
            await asyncio.sleep(0.01)
            in_flight["now"] -= 1
            seen[request.file_part] = request.bytes
            assert request.file_total_parts == 24
            return True

    service = object.__new__(tc.TelegramService)
    service.client = Client()
    progress = []
    handle = asyncio.run(
        service.upload_parts_parallel(str(path), 6, lambda cur, tot: progress.append((cur, tot)))
    )
    assert type(handle).__name__ == "InputFileBig"
    assert handle.parts == 24 and handle.name == "lecture.mp4"
    assert sorted(seen) == list(range(24))
    assert b"".join(seen[i] for i in range(24)) == data
    assert 2 <= in_flight["max"] <= 6
    assert progress[-1] == (len(data), len(data))


def test_parallel_part_upload_leaves_small_files_to_the_stock_path(tmp_path):
    from teledrive import telegram_client as tc

    path = tmp_path / "small.bin"
    path.write_bytes(b"x" * 1024)
    service = object.__new__(tc.TelegramService)
    service.client = object()
    assert asyncio.run(service.upload_parts_parallel(str(path), 6)) is None


def test_part_workers_default_is_off():
    from teledrive.config import COPY_PART_WORKERS

    assert COPY_PART_WORKERS == 1


# ---- audit low F-15 (written before the fix) -----------------------------------


def test_a_stop_during_the_wait_for_staging_room_aborts_the_row():
    """F-15: a Stop pressed while the row waits for staging room must end the wait."""
    from teledrive.errors import TransferStopped  # noqa: PLC0415
    from teledrive.queue_manager import QueueManager  # noqa: PLC0415
    from teledrive.transfer_manager import TransferManager  # noqa: PLC0415

    budget = StagingBudget(max_bytes=100, min_free_bytes=0)
    budget.reserve("busy", 90)

    class Svc:
        staging_budget = budget

        def gate_for(self, _chat):
            return channel_copy.OrderGate(next_seq=161)

        async def stage_upload(self, item, actual, progress_cb=None, interrupted=None):
            raise AssertionError("a stopped row must not stage")

    manager = TransferManager(object(), None, "folder", queue=QueueManager())
    manager._stop.set()
    item = SimpleNamespace(id="stop-me", dest_seq=165, destination_chat_id=1, size_bytes=50)
    with pytest.raises(TransferStopped):
        asyncio.run(
            asyncio.wait_for(
                manager._stage_channel_item(item, Svc(), Path("/nonexistent/stop-me")),
                timeout=2,
            )
        )
