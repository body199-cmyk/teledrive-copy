"""A silent destination must be visible, and its stuck row must stay visible.

supervise_once decides "stalled" from MAX(updated_at) over every unfinished
Telegram row, across every destination. The order gate blocks per destination
with no timeout. So with strict order on and two channels, one row that never
finishes blocks a channel forever while the other channel's posting keeps
MAX(updated_at) fresh: no stall, no restart, no skip, no signal. The owner runs
two channels and asked for source order in the index, so this is his shape.

The agreed shape, which these tests pin:
  * staleness is measured per destination, so a healthy channel cannot mask a
    dead one;
  * two strikes on the same destination report it as stalled while the healthy
    channel keeps running, and the whole run is never stopped for one stuck
    destination;
  * a third strike advances past the stuck sequence by marking that one row
    NeedsRetry with a reason, so the file stays visible as unfinished and shows
    as a gap, and the rest of that channel continues. Never a silent skip.
"""
from __future__ import annotations

import asyncio
from datetime import datetime, timedelta, timezone
from types import SimpleNamespace

from teledrive import channel_copy as cc
from teledrive import database as db
from teledrive.channel_copy import ChannelCopyService
from teledrive.drive_folders import DriveFolders
from teledrive.queue_manager import QueueManager

from .test_channel_copy import _row

DEST_A = 1111111111
DEST_B = 2222222222


class _Aio:
    """Stands in for the runtime loop: run() executes, as the real one does."""

    def run(self, coro, timeout=None):
        return asyncio.run(coro)

    def submit(self, coro):
        close = getattr(coro, "close", None)
        if close:
            close()
        return SimpleNamespace(add_done_callback=lambda cb: None)


class _Client:
    async def iter_channel_documents(self, chat, limit=None, newest=False):
        for message in ():
            yield message


def _ctx():
    config = SimpleNamespace(drive_folder_id="", concurrency_value=lambda: 1)
    ctx = SimpleNamespace(
        aio=_Aio(),
        config=config,
        telegram_auth=SimpleNamespace(authorized=True, client=_Client()),
        drive_auth=SimpleNamespace(connected=True),
        drive_client=object(),
        selection=None,
        folder_id="",
    )
    ctx.drive_folders = DriveFolders(ctx)
    ctx.ensure_transfer_manager = lambda folder_id: SimpleNamespace(
        reset_run_flags=lambda: None,
        set_scope=lambda ids: None,
        set_workers=lambda n: None,
        run=None,
    )
    ctx.queue_manager = QueueManager(ctx)
    ctx.queue_manager.running = lambda: True
    stopped = []
    ctx.queue_manager.stop = lambda: stopped.append(True)
    ctx.channel_copy = ChannelCopyService(ctx)
    return ctx, stopped


def _backdate(item_id: str, seconds: int) -> None:
    stamp = (datetime.now(timezone.utc) - timedelta(seconds=seconds)).isoformat()
    with db.cursor() as cursor:
        cursor.execute("UPDATE media_items SET updated_at = ? WHERE id = ?", (stamp, item_id))


def _seed():
    stuck = _row(1, 1, state="Uploading", dest=DEST_A)
    later = _row(2, 2, state="Pending", dest=DEST_A)
    busy = _row(1, 1, state="Uploading", dest=DEST_B)
    for row in (stuck, later, busy):
        db.upsert_item(row)
    # The whole of destination A has been untouched for an hour: nothing in it
    # moved. B is posting, which is exactly what used to mask it.
    _backdate(stuck.id, seconds=3600)
    _backdate(later.id, seconds=3600)
    return stuck, later, busy


def test_two_strikes_name_the_silent_destination_and_leave_the_run_alive(monkeypatch):
    monkeypatch.setattr(cc, "COPY_STALL_SECONDS", 60)
    stuck, _later, _busy = _seed()
    ctx, stopped = _ctx()

    ctx.channel_copy.supervise_once()
    result = ctx.channel_copy.supervise_once()

    assert result.get("stalled_destinations") == [DEST_A], (
        "one destination has been silent for an hour while the other still posts; "
        f"the watchdog must name it: {result!r}"
    )
    assert DEST_B not in (result.get("stalled_destinations") or []), (
        "the healthy destination must not be reported as stalled"
    )
    assert not stopped, "one stuck destination must never stop the whole run"


def test_third_strike_marks_the_stuck_row_needs_retry_and_moves_on(monkeypatch):
    monkeypatch.setattr(cc, "COPY_STALL_SECONDS", 60)
    stuck, later, _busy = _seed()
    ctx, stopped = _ctx()

    for _ in range(3):
        result = ctx.channel_copy.supervise_once()

    assert db.get_item(stuck.id).state == "NeedsRetry", (
        "the stuck row must stay visible as unfinished, not vanish: "
        f"state is {db.get_item(stuck.id).state!r}, result {result!r}"
    )
    assert db.get_item(stuck.id) is not None, "the row must never be deleted"
    assert ctx.channel_copy.gate_for(DEST_A).next_seq >= 2, (
        "the gate must move past the stuck sequence so the rest of that channel continues"
    )
    assert not stopped, "the run must keep going for the healthy destination"
