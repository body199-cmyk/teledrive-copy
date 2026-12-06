"""ADV-10: the supervisor must notice a dead run and restart it.

``supervise_once`` is the notebook's watchdog for a long copy. It read
``queue_manager.running`` without calling it, so it tested a bound method, which
is always true: a run that a VM kill had already ended looked alive forever.
The restart branch was unreachable, and a dead copy sat in "stopped-stalled"
after two stall strikes instead of coming back. On a 30-hour run that is the
difference between "it carries on after a drop" and "it stopped at 3 AM and
nobody knew".
"""
from __future__ import annotations

from types import SimpleNamespace

from teledrive import database as db
from teledrive.channel_copy import ChannelCopyService
from teledrive.drive_folders import DriveFolders
from teledrive.queue_manager import QueueManager

from .test_channel_copy import _row

DEST = 5615924620


class _Future:
    def __init__(self) -> None:
        self._done = False

    def done(self) -> bool:
        return self._done

    def add_done_callback(self, cb) -> None:
        return None


class _Aio:
    def __init__(self) -> None:
        self.submitted: list = []

    def run(self, coro):
        import asyncio

        return asyncio.run(coro)

    def submit(self, coro):
        self.submitted.append(coro)
        close = getattr(coro, "close", None)
        if close:
            close()
        return _Future()


class _Client:
    async def iter_channel_documents(self, chat, limit=None, newest=False):
        for message in ():
            yield message


class _Manager:
    def __init__(self) -> None:
        self.scope = None

    def reset_run_flags(self) -> None:
        return None

    def set_scope(self, ids) -> None:
        self.scope = list(ids)

    def set_workers(self, n) -> None:
        return None

    async def run(self) -> dict:
        return {}


def _ctx():
    config = SimpleNamespace(drive_folder_id="", concurrency_value=lambda: 1)
    ctx = SimpleNamespace(
        aio=_Aio(),
        config=config,
        telegram_auth=SimpleNamespace(authorized=True, client=_Client()),
        drive_auth=SimpleNamespace(connected=True),
        drive_client=object(),
        selection=None,
        folder_id="not-called",
    )
    ctx.drive_folders = DriveFolders(ctx)
    manager = _Manager()
    ctx.ensure_transfer_manager = lambda folder_id: (
        setattr(ctx, "folder_id", folder_id),
        manager,
    )[1]
    ctx.queue_manager = QueueManager(ctx)
    return ctx, manager


def test_a_killed_run_is_restarted_not_reported_as_running():
    """No run is live (no future), one row is pending: the watchdog must restart."""
    db.upsert_item(_row(1, 1, state="Pending"))

    ctx, manager = _ctx()
    service = ChannelCopyService(ctx)
    result = service.supervise_once()

    assert result["running"] is False, "a queue with no live run must not look busy"
    assert result["state"] == "restarted"
    assert result["auto_resume"]["resumed"] is True
    assert manager.scope == [_row(1, 1).id]


def test_a_killed_run_that_died_mid_upload_is_restarted_too():
    """The crash that matters: the row the kill caught is the only work left."""
    db.upsert_item(_row(2, 1, state="Uploading"))

    ctx, manager = _ctx()
    result = ChannelCopyService(ctx).supervise_once()

    assert result["state"] == "restarted"
    assert result["auto_resume"]["resumed"] is True
    assert manager.scope == [_row(2, 1).id]


def test_a_live_run_is_left_alone():
    db.upsert_item(_row(3, 1, state="Uploading"))

    ctx, _manager = _ctx()
    service = ChannelCopyService(ctx)
    service.ctx.queue_manager._future = _Future()  # a run is alive

    result = service.supervise_once()

    assert result["running"] is True
    assert result["state"] == "running"
    assert result["stalled"] is False


def test_an_idle_queue_needs_no_watchdog_action():
    ctx, _manager = _ctx()
    result = ChannelCopyService(ctx).supervise_once()

    assert result["state"] == "idle"
    assert result["pending"] == 0


def test_a_row_a_kill_left_verifying_keeps_the_watchdog_watching():
    """Verifying is unfinished work too: a watchdog that ignores it goes idle."""
    db.upsert_item(_row(5, 1, state="Verifying"))

    ctx, manager = _ctx()
    result = ChannelCopyService(ctx).supervise_once()

    assert result["pending"] == 1
    assert result["state"] == "restarted"
    assert manager.scope == [_row(5, 1).id]


def test_an_operator_stop_is_not_restarted_by_the_watchdog():
    """Stopped is final: a stop the operator asked for must survive the watchdog."""
    db.upsert_item(_row(6, 1, state="Stopped"))

    ctx, _manager = _ctx()
    result = ChannelCopyService(ctx).supervise_once()

    assert result["state"] == "idle"
    assert result["pending"] == 0
