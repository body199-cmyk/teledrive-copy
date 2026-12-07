"""Finish detection and the one-shot completion notification."""
from __future__ import annotations

from teledrive import database as db
from teledrive import run_summary
from teledrive.models import MediaItem


def _item(n: int = 0, **extra) -> MediaItem:
    base = dict(
        safe_name=f"clip{n}.mp4",
        original_name=f"clip{n}.mp4",
        media_type="video",
        size_bytes=1024,
        source_key=f"src-{n}",
        chat_id=1,
        message_id=n + 1,
    )
    base.update(extra)
    return MediaItem(**base)


PATHS = {
    "Pending": [],
    "Uploaded": ["Downloading", "Downloaded", "Uploading", "Verifying",
                 "UploadedPendingCheckpoint", "Uploaded"],
    "Failed": ["Downloading", "Failed"],
    "Skipped": ["Skipped"],
    "Paused": ["Downloading", "Paused"],
    "Stopped": ["Stopped"],
    "NeedsRetry": ["Downloading", "NeedsRetry"],
}


def _row(ctx, state: str, n: int = 0):
    """Enqueue one row and walk it to ``state`` through legal transitions."""
    item = ctx.queue_manager.enqueue(_item(n))
    for step in PATHS[state]:
        ctx.queue_manager.transition(item.id, step)
    return item


def test_empty_queue_is_not_finished():
    snap = run_summary.summary()
    assert snap["finished"] is False
    assert snap["settled"] == 0


def test_a_pending_row_keeps_the_run_open():
    assert run_summary.summary()["finished"] is False


def test_pending_row_blocks_the_message(ctx):
    _row(ctx, "Uploaded", 0)
    _row(ctx, "Pending", 1)
    run_summary.next_run_seq()
    sent = []
    result = run_summary.notify_if_finished(ctx, sender=lambda chat, text: sent.append(text))
    assert result["sent"] is False
    assert result["reason"] == "not_finished"
    assert sent == []


def test_paused_stopped_and_needs_retry_rows_also_block_the_message(ctx):
    _row(ctx, "Uploaded", 0)
    run_summary.next_run_seq()
    for offset, state in enumerate(("Paused", "Stopped", "NeedsRetry"), start=1):
        _row(ctx, state, offset)
        sent = []
        result = run_summary.notify_if_finished(ctx, sender=lambda chat, text: sent.append(text))
        assert result["sent"] is False, state
        assert result["reason"] == "not_finished", state
        assert sent == [], state


def test_finished_run_sends_one_message_with_the_real_numbers(ctx):
    _row(ctx, "Uploaded", 0)
    _row(ctx, "Uploaded", 1)
    _row(ctx, "Failed", 2)
    _row(ctx, "Skipped", 3)
    run_summary.next_run_seq()
    sent = []
    result = run_summary.notify_if_finished(ctx, chat="me", sender=lambda chat, text: sent.append((chat, text)))
    assert result["sent"] is True
    assert len(sent) == 1
    chat, text = sent[0]
    assert chat == "me"
    assert "2" in text and "1" in text
    assert result["done"] == 2 and result["failed"] == 1 and result["skipped"] == 1
    assert result["settled"] == 4


def test_second_call_for_the_same_run_never_sends_twice(ctx):
    _row(ctx, "Uploaded", 0)
    run_summary.next_run_seq()
    sent = []
    first = run_summary.notify_if_finished(ctx, sender=lambda c, t: sent.append(t))
    second = run_summary.notify_if_finished(ctx, sender=lambda c, t: sent.append(t))
    assert first["sent"] is True
    assert second["sent"] is False
    assert second["reason"] == "already_notified"
    assert len(sent) == 1


def test_a_new_run_notifies_again(ctx):
    _row(ctx, "Uploaded", 0)
    run_summary.next_run_seq()
    sent = []
    run_summary.notify_if_finished(ctx, sender=lambda c, t: sent.append(t))
    run_summary.next_run_seq()
    again = run_summary.notify_if_finished(ctx, sender=lambda c, t: sent.append(t))
    assert again["sent"] is True
    assert len(sent) == 2


def test_without_an_open_run_nothing_is_sent(ctx):
    _row(ctx, "Uploaded", 0)
    sent = []
    result = run_summary.notify_if_finished(ctx, sender=lambda c, t: sent.append(t))
    assert result["sent"] is False
    assert result["reason"] == "no_run"
    assert sent == []


def test_a_failed_send_releases_the_claim_and_records_an_event(ctx):
    _row(ctx, "Uploaded", 0)
    run_summary.next_run_seq()

    def boom(chat, text):
        raise RuntimeError("telegram refused")

    first = run_summary.notify_if_finished(ctx, sender=boom)
    assert first["sent"] is False
    assert first["reason"] == "error"
    assert run_summary.notified_seq() == 0
    events = [e for e in db.recent_events(20) if e["kind"] == "notify"]
    assert any("failed" in e["message"] for e in events)

    sent = []
    retry = run_summary.notify_if_finished(ctx, sender=lambda c, t: sent.append(t))
    assert retry["sent"] is True
    assert len(sent) == 1


def test_message_text_is_localised_in_both_languages(ctx):
    _row(ctx, "Uploaded", 0)
    snap = run_summary.summary()
    english = run_summary.message_text(snap, "en")
    arabic = run_summary.message_text(snap, "ar")
    assert "{done}" not in english and "{total}" not in english
    assert "1" in english and "1" in arabic
    assert english != arabic


class _Done:
    def exception(self):
        return None


def test_run_done_callback_sends_the_completion_message(ctx, monkeypatch):
    _row(ctx, "Uploaded", 0)
    run_summary.next_run_seq()
    sent = []
    monkeypatch.setattr(run_summary, "_default_sender", lambda context: (lambda chat, text: sent.append(text)))
    ctx.queue_manager._on_run_done(_Done())
    assert len(sent) == 1
    assert run_summary.notified_seq() == run_summary.current_run_seq()


def test_run_done_callback_stays_silent_while_work_remains(ctx, monkeypatch):
    _row(ctx, "Uploaded", 0)
    _row(ctx, "Pending", 1)
    run_summary.next_run_seq()
    sent = []
    monkeypatch.setattr(run_summary, "_default_sender", lambda context: (lambda chat, text: sent.append(text)))
    ctx.queue_manager._on_run_done(_Done())
    assert sent == []


def test_a_crashing_sender_never_escapes_the_callback(ctx, monkeypatch):
    _row(ctx, "Uploaded", 0)
    run_summary.next_run_seq()

    def boom(context):
        raise RuntimeError("no telegram")

    monkeypatch.setattr(run_summary, "_default_sender", boom)
    ctx.queue_manager._on_run_done(_Done())


def test_the_callback_sends_even_when_it_runs_on_the_shared_loop_thread(ctx):
    """``_on_run_done`` is a done-callback, so it runs on the runtime loop thread.

    A send that is awaited on that same loop cannot be started from there, so
    the callback has to hand the job to a worker. Without this the notification
    fails on every live run and only ever works in tests that inject a sender.
    """
    import asyncio
    import time
    import types

    from teledrive.async_runtime import AsyncRuntime

    _row(ctx, "Uploaded")
    run_summary.next_run_seq()

    class _Client:
        def __init__(self):
            self.sent = []

        async def send_channel_text(self, chat, text, reply_to=None):
            self.sent.append((chat, text))
            return {"id": 1}

    client = _Client()
    runtime = AsyncRuntime().start()
    try:
        ctx.aio = runtime
        ctx.telegram_auth = types.SimpleNamespace(client=client)
        future = runtime.submit(asyncio.sleep(0))
        future.result(5)
        ctx.queue_manager._future = future

        async def fire():
            assert runtime.on_loop_thread()
            ctx.queue_manager._on_run_done(future)

        runtime.run(fire(), timeout=10)
        deadline = time.monotonic() + 5
        while not client.sent and time.monotonic() < deadline:
            time.sleep(0.02)
        assert client.sent, "the finish message was never sent from the loop thread"
        assert run_summary.notified_seq() >= run_summary.current_run_seq()
    finally:
        runtime.stop()
