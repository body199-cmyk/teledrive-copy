"""Keep-alive: starts with a run, stays only while work is active, stops by itself."""
from __future__ import annotations

import pytest

from teledrive import database as db
from teledrive import keep_alive, run_summary
from teledrive.models import MediaItem

PATHS = {
    "Pending": [],
    "Uploaded": ["Downloading", "Downloaded", "Uploading", "Verifying",
                 "UploadedPendingCheckpoint", "Uploaded"],
}


@pytest.fixture(autouse=True)
def clean_keep_alive():
    keep_alive.reset_for_tests()
    yield
    keep_alive.reset_for_tests()


def _row(ctx, state: str = "Pending", n: int = 0):
    item = ctx.queue_manager.enqueue(
        MediaItem(
            safe_name=f"clip{n}.mp4",
            original_name=f"clip{n}.mp4",
            media_type="video",
            size_bytes=1024,
            source_key=f"keep-{n}",
            chat_id=1,
            message_id=n + 1,
        )
    )
    for step in PATHS[state]:
        ctx.queue_manager.transition(item.id, step)
    return item


class _Done:
    def exception(self):
        return None


def test_an_idle_queue_never_starts_it(ctx):
    result = keep_alive.ensure_running()
    assert result["started"] is False
    assert result["reason"] == "idle"
    assert keep_alive.status()["running"] is False


def test_active_work_starts_the_supervisor(ctx):
    _row(ctx, "Pending")
    result = keep_alive.ensure_running()
    assert result["started"] is True
    assert keep_alive.status()["running"] is True
    events = [e["message"] for e in db.recent_events(20) if e["kind"] == "keepalive"]
    assert "keep-alive started" in events
    keep_alive.stop("test")


def test_starting_twice_does_not_double_it(ctx):
    _row(ctx, "Pending")
    first = keep_alive.ensure_running()
    second = keep_alive.ensure_running()
    assert first["started"] is True
    assert second["started"] is False
    assert second["reason"] == "already-running"
    keep_alive.stop("test")


def test_it_keeps_running_while_work_remains(ctx):
    _row(ctx, "Pending")
    keep_alive.ensure_running()
    tick = keep_alive._tick()
    assert tick["stopped"] is False
    assert tick["reason"] == "active"
    assert keep_alive.status()["running"] is True
    keep_alive.stop("test")


def test_it_stops_itself_when_the_queue_empties(ctx):
    item = _row(ctx, "Pending")
    keep_alive.ensure_running()
    ctx.queue_manager.transition(item.id, "Skipped")
    tick = keep_alive._tick()
    assert tick["stopped"] is True
    assert tick["reason"] == "queue-empty"
    assert keep_alive.status()["running"] is False
    events = [e["message"] for e in db.recent_events(20) if e["kind"] == "keepalive"]
    assert "keep-alive stopped" in events


def test_the_twelve_hour_cap_ends_the_window(ctx):
    _row(ctx, "Pending")
    keep_alive.ensure_running()
    started = keep_alive._STARTED_AT
    assert started is not None
    tick = keep_alive._tick(now=started + keep_alive.MAX_AWAKE_SECONDS + 1)
    assert tick["stopped"] is True
    assert tick["reason"] == "max-window"
    assert keep_alive.status()["running"] is False


def test_a_later_run_opens_a_fresh_window(ctx):
    _row(ctx, "Pending")
    keep_alive.ensure_running()
    keep_alive.stop("test")
    again = keep_alive.ensure_running()
    assert again["started"] is True
    assert keep_alive.status()["elapsed_seconds"] < 5
    keep_alive.stop("test")


def test_stop_is_safe_twice(ctx):
    first = keep_alive.stop("test")
    second = keep_alive.stop("test")
    assert first["stopped"] is False
    assert second["stopped"] is False


def test_the_run_done_callback_stops_it_once_the_queue_is_empty(ctx, monkeypatch):
    item = _row(ctx, "Pending")
    run_summary.next_run_seq()
    keep_alive.ensure_running()
    assert keep_alive.status()["running"] is True

    # Work still queued: the callback must leave the keep-alive alone.
    ctx.queue_manager._on_run_done(_Done())
    assert keep_alive.status()["running"] is True

    for step in PATHS["Uploaded"]:
        ctx.queue_manager.transition(item.id, step)
    sent = []
    monkeypatch.setattr(run_summary, "_default_sender", lambda context: (lambda chat, text: sent.append(text)))
    ctx.queue_manager._on_run_done(_Done())
    assert sent, "the completion message should have gone out"
    assert keep_alive.status()["running"] is False


def test_start_channel_copy_turns_it_on(ctx, monkeypatch):
    calls = []

    class FakeManager:
        def reset_run_flags(self):
            pass

        def set_scope(self, ids):
            pass

        def set_workers(self, workers):
            pass

        async def run(self):
            return {}

    monkeypatch.setattr(
        keep_alive, "ensure_running", lambda *a, **k: calls.append(True) or {"started": True}
    )
    monkeypatch.setattr(ctx, "ensure_transfer_manager", lambda folder=None: FakeManager())
    ctx.queue_manager.enqueue(
        MediaItem(
            safe_name="post.mp4",
            original_name="post.mp4",
            media_type="video",
            size_bytes=10,
            source_key="chan-1",
            chat_id=1,
            message_id=9,
            destination_kind="telegram",
            destination_chat_id=4242,
        )
    )
    result = ctx.queue_manager.start_channel_copy(4242)
    assert result["status"] == "running"
    assert calls, "starting a copy must switch the keep-alive on"


# --- a queue the operator stopped or paused is not active work ---------------
def test_a_fully_stopped_queue_is_not_active_work(ctx):
    """Stop is final: nothing will progress, so the session may sleep."""
    item = _row(ctx, "Pending")
    ctx.queue_manager.transition(item.id, "Stopped")
    assert keep_alive.active_work() is False
    assert keep_alive._tick()["reason"] == "queue-empty"


def test_a_fully_paused_queue_is_not_active_work(ctx):
    """A pause waits for a human, so it must not hold the session awake."""
    item = _row(ctx, "Pending")
    ctx.queue_manager.transition(item.id, "Downloading")
    ctx.queue_manager.transition(item.id, "Paused")
    assert keep_alive.active_work() is False
    assert keep_alive._tick()["reason"] == "queue-empty"


TO_STATE = {
    "Pending": [],
    "Analyzing": ["Analyzing"],
    "Downloading": ["Downloading"],
    "Downloaded": ["Downloading", "Downloaded"],
    "Uploading": ["Downloading", "Downloaded", "Uploading"],
    "Verifying": ["Downloading", "Downloaded", "Uploading", "Verifying"],
    "UploadedPendingCheckpoint": ["Downloading", "Downloaded", "Uploading",
                                  "Verifying", "UploadedPendingCheckpoint"],
    "NeedsRetry": ["Downloading", "NeedsRetry"],
}


@pytest.mark.parametrize("state", list(TO_STATE))
def test_work_the_engine_can_progress_keeps_the_session_awake(ctx, state):
    item = _row(ctx, "Pending")
    for step in TO_STATE[state]:
        ctx.queue_manager.transition(item.id, step)
    assert db.get_item(item.id).state == state
    assert keep_alive.active_work() is True
    assert keep_alive._tick()["stopped"] is False


def test_one_live_row_among_stopped_ones_still_keeps_it_awake(ctx):
    first = _row(ctx, "Pending", n=0)
    _row(ctx, "Pending", n=1)
    ctx.queue_manager.transition(first.id, "Stopped")
    assert keep_alive.active_work() is True


def test_a_stop_during_a_run_lets_the_supervisor_stand_down(ctx):
    _row(ctx, "Pending")
    assert keep_alive.ensure_running()["started"] is True
    assert keep_alive.running() is True
    for item in db.items_in_states(["Pending"]):
        ctx.queue_manager.transition(item.id, "Stopped")
    decision = keep_alive._tick()
    assert decision["stopped"] is True and decision["reason"] == "queue-empty"


def test_resuming_a_paused_run_rearms_the_supervisor(ctx, monkeypatch):
    """Resume starts real work, so the watchdog has to be running again."""
    item = _row(ctx, "Pending")
    ctx.queue_manager.transition(item.id, "Downloading")
    ctx.queue_manager.transition(item.id, "Paused")
    calls = []
    monkeypatch.setattr(keep_alive, "ensure_running", lambda *a, **k: calls.append(1) or {"started": True})
    ctx.queue_manager.resume()
    assert calls == [1]


def test_a_broken_queue_read_keeps_the_session_awake(ctx, monkeypatch):
    """A read that fails says nothing about the queue, so it must not end the
    awake window: stopping on a transient error is how a run dies in its sleep."""
    _row(ctx, "Pending")

    def boom():
        raise RuntimeError("database is locked")

    monkeypatch.setattr(db, "counts_by_state", boom)
    assert keep_alive.active_work() is True
    assert keep_alive._tick()["stopped"] is False
