"""ADV-08: a restarted app must resume a channel copy on its own.

The live archive job's driver had to bypass auto_resume and start the queue by
hand, because auto_resume resumed through the Drive start path: that path asks
for a selected Drive folder and refuses with "no destination folder selected".
A channel copy never sends a byte to Drive, so a restart with a populated queue
database must resume into its own destination with no selection step.
"""
from __future__ import annotations

from types import SimpleNamespace

import pytest

from teledrive import database as db
from teledrive.channel_copy import ChannelCopyService
from teledrive.drive_folders import DriveFolders
from teledrive.errors import TeleDriveError
from teledrive.queue_manager import QueueManager

from .test_channel_copy import _row

DEST = 5615924620


class _Aio:
    def __init__(self) -> None:
        self.submitted: list = []

    def run(self, coro):
        # The destination scan is awaited through the shared runtime; a fake
        # without it made reconcile_destination fail on an AttributeError, which
        # used to be swallowed and now correctly holds the resume back.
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
    """A restarted app: Telegram authorized, queue rows on disk, no Drive folder."""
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


def test_a_restart_resumes_a_channel_copy_without_a_drive_folder():
    db.upsert_item(_row(1, 1, state="Pending"))

    ctx, manager = _ctx()
    result = ChannelCopyService(ctx).auto_resume()

    assert result["resumed"] is True
    assert result["pending"] == 1
    assert ctx.folder_id is None, "a channel copy must not need a Drive folder"
    assert manager.scope == [_row(1, 1).id]


def test_a_restart_leaves_drive_rows_alone():
    """auto_resume is the channel-copy resume; Drive work still needs its folder."""
    row = _row(2, 1, state="Pending")
    row.destination_kind = "drive"
    db.upsert_item(row)

    ctx, _manager = _ctx()
    result = ChannelCopyService(ctx).auto_resume()

    assert result["resumed"] is False
    assert result["reason"] == "nothing-pending"
    assert ctx.folder_id == "not-called"
