"""Two destinations at once: a Start for one channel must not touch the other.

Nothing in the suite ran a copy that targets two channels in the same queue.
The failure would be silent and expensive: a run scoped to one destination that
also picked up rows for another would post files into the wrong channel, and a
recovery meant for one channel could restart work in the other.
"""
from __future__ import annotations

from types import SimpleNamespace

import pytest

from teledrive import database as db
from teledrive.channel_copy import ChannelCopyService
from teledrive.drive_folders import DriveFolders
from teledrive.errors import NothingSelectedError
from teledrive.queue_manager import QueueManager

from .test_channel_copy import _row

DEST_A = 1111111111
DEST_B = 2222222222


class _Aio:
    def __init__(self) -> None:
        self.submitted: list = []

    def submit(self, coro):
        self.submitted.append(coro)
        close = getattr(coro, "close", None)
        if close:
            close()
        return SimpleNamespace(add_done_callback=lambda cb: None)


class _Client:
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


def test_start_for_one_destination_does_not_scope_the_other():
    a1 = _row(1, 1, dest=DEST_A)
    a2 = _row(2, 2, dest=DEST_A)
    b1 = _row(1, 1, dest=DEST_B)
    for row in (a1, a2, b1):
        db.upsert_item(row)

    ctx, manager = _ctx()
    result = ctx.queue_manager.start_channel_copy(DEST_A)

    assert set(manager.scope or []) == {a1.id, a2.id}, (
        "a Start for one destination must scope exactly that destination's rows; "
        f"scope was {manager.scope!r}"
    )
    assert b1.id not in (manager.scope or []), "a row for the other channel was started"
    assert result["started"] == 2 and result["destination"] == DEST_A


def test_start_for_one_destination_does_not_recover_a_frozen_row_for_the_other():
    """The frozen-row recovery must not cross destinations either."""
    db.upsert_item(_row(1, 1, state="Uploading", dest=DEST_B))

    ctx, manager = _ctx()
    with pytest.raises(NothingSelectedError):
        ctx.queue_manager.start_channel_copy(DEST_A)

    assert manager.scope is None, (
        "Start for a channel with nothing to do must not start the other channel's "
        f"frozen work; scope was {manager.scope!r}"
    )
