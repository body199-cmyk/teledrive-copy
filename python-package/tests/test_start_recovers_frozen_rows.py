"""A Start press must not refuse because a row was frozen mid-file.

On the live rebuild the queue answered "no pending copy rows to post" while
rows sat in Downloading/Uploading after a kill. Those states are not in
pending(), so start_channel_copy concluded there was nothing to do and the
copy never resumed. The recovery that exists (auto_resume) runs on the
launch-cell path, not on the Start path.
"""
from __future__ import annotations

from types import SimpleNamespace

from teledrive import database as db
from teledrive.channel_copy import ChannelCopyService
from teledrive.drive_folders import DriveFolders
from teledrive.queue_manager import QueueManager

from .test_channel_copy import _row

DEST = 5615924620


class _Aio:
    def __init__(self) -> None:
        self.submitted: list = []

    def run(self, coro):
        # The frozen-row recovery reconciles the destination first, and that scan
        # is awaited through the shared runtime. Without this the fake made the
        # scan fail, which now correctly holds the recovery back.
        import asyncio

        return asyncio.run(coro)

    def submit(self, coro):
        self.submitted.append(coro)
        close = getattr(coro, "close", None)
        if close:
            close()
        return SimpleNamespace(add_done_callback=lambda cb: None)


class _Client:
    """Nothing is posted in the destination yet; reconcile finds nothing to adopt."""

    async def iter_channel_documents(self, chat, limit=None, newest=False):
        for message in ():
            yield message


class _Manager:
    def __init__(self) -> None:
        self.scope = None
        self.workers = None

    def reset_run_flags(self) -> None:
        return None

    def set_scope(self, ids) -> None:
        self.scope = list(ids)

    def set_workers(self, n) -> None:
        self.workers = int(n)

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
    ctx.channel_copy = ChannelCopyService(ctx)
    return ctx, manager


def test_start_recovers_a_row_frozen_mid_upload():
    row = _row(9, 1, state="Uploading")
    db.upsert_item(row)

    ctx, manager = _ctx()
    result = ctx.queue_manager.start_channel_copy()

    assert manager.scope == [row.id], (
        "a row frozen in Uploading must be recovered and started, not treated "
        f"as 'no pending copy rows'; result was {result!r}"
    )
    assert result["status"] == "running"
