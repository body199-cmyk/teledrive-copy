"""A destination scan that fails must never send a lecture a second time.

After a runtime kill the only thing standing between a lecture and a duplicate
post is the scan of the destination that adopts a message which landed before
the kill but whose id was never saved. That scan's failure used to be swallowed:
``auto_resume`` put the in-flight rows straight back in the queue, and the file
was posted again because the post-time check only looks up a stored id.
"""
from __future__ import annotations

from types import SimpleNamespace

from teledrive import database as db
from teledrive.channel_copy import ChannelCopyService
from teledrive.drive_folders import DriveFolders
from teledrive.queue_manager import QueueManager

from .test_auto_resume_in_flight import DEST, _Aio, _Client, _Manager, _Posted
from .test_channel_copy import _row


class _BrokenClient:
    """A destination whose read fails: the scan cannot say what landed."""

    async def iter_channel_documents(self, chat, limit=None, newest=False):
        raise RuntimeError("channel read failed")
        yield None  # pragma: no cover - keeps this an async generator


def _ctx(client):
    config = SimpleNamespace(drive_folder_id="", concurrency_value=lambda: 1)
    ctx = SimpleNamespace(
        aio=_Aio(),
        config=config,
        telegram_auth=SimpleNamespace(authorized=True, client=client),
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


def test_a_failed_scan_keeps_the_row_out_of_the_queue():
    row = _row(1, 1, state="Uploading")
    db.upsert_item(row)
    ctx, manager = _ctx(_BrokenClient())

    result = ChannelCopyService(ctx).auto_resume()

    assert db.get_item(row.id).state == "Uploading", (
        "the row must stay where the kill left it: its post may already be in the channel"
    )
    assert manager.scope is None, "a channel that could not be read must not be resumed"
    assert result["resumed"] is False
    assert result["reason"] == "scan-failed"
    assert DEST in result["blocked"]
    assert any(
        "scan failed" in (event.get("message") or "") for event in db.recent_events(30)
    ), "the hold has to leave a trace someone can find"


def test_a_scan_that_works_still_adopts_the_post_that_landed():
    row = _row(1, 1, state="Uploading")
    db.upsert_item(row)
    ctx, manager = _ctx(_Client([_Posted(501, 100, "lecture 1.mp4")]))

    result = ChannelCopyService(ctx).auto_resume()

    stored = db.get_item(row.id)
    assert stored.state == "Uploaded"
    assert stored.destination_message_id == 501
    assert not result.get("blocked")
