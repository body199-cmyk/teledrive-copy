"""ADV-09: a kill mid-file must not orphan the row it was working on.

``auto_resume`` is what the notebook calls after a runtime restart. It counted
only Pending/NeedsRetry/Downloaded/Paused/Failed rows, so a row a kill left in
Downloading, Uploading or Verifying was invisible to it. When that row was the
only unfinished one, auto_resume answered "nothing-pending" and the lecture was
never posted, while the supervisor kept restarting into the same dead end. When
other rows were pending, the crashed row stayed in Uploading for good and the
destination silently missed one lecture.

The snapshot path does not cover this: ``restore_state`` returns early whenever
the local database already holds channel rows, which is exactly the case after
a Colab runtime restart on the same VM.
"""
from __future__ import annotations

from types import SimpleNamespace

from teledrive import database as db
from teledrive.channel_copy import ChannelCopyService
from teledrive.drive_folders import DriveFolders
from teledrive.queue_manager import QueueManager

from .test_channel_copy import DocumentAttributeFilename, _row

DEST = 5615924620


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
        return SimpleNamespace(add_done_callback=lambda cb: None)


class _Document:
    def __init__(self, size: int, name: str) -> None:
        self.size = size
        self.attributes = [DocumentAttributeFilename(name)]


class _Posted:
    def __init__(self, message_id: int, size: int, name: str) -> None:
        self.id = message_id
        self.document = _Document(size, name) if size else None


class _Client:
    """A destination that holds whatever the test says already landed."""

    def __init__(self, posted=None) -> None:
        self._posted = list(posted or [])

    async def iter_channel_documents(self, chat, limit=None, newest=False):
        for message in self._posted:
            yield message


class _Manager:
    def __init__(self) -> None:
        self.scope = None
        self.workers = None
        self.started = 0

    def reset_run_flags(self) -> None:
        return None

    def set_scope(self, ids) -> None:
        self.scope = list(ids)

    def set_workers(self, n) -> None:
        self.workers = int(n)

    async def run(self) -> dict:
        return {}


def _ctx(posted=None):
    config = SimpleNamespace(drive_folder_id="", concurrency_value=lambda: 1)
    ctx = SimpleNamespace(
        aio=_Aio(),
        config=config,
        telegram_auth=SimpleNamespace(authorized=True, client=_Client(posted)),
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


def test_a_kill_mid_upload_is_recovered_and_posted():
    """The one row a kill left Uploading is the only work left: it must resume."""
    row = _row(1, 1, state="Uploading")
    db.upsert_item(row)

    ctx, manager = _ctx()
    result = ChannelCopyService(ctx).auto_resume()

    assert result["resumed"] is True, "a row caught mid-upload is still pending work"
    assert manager.scope == [row.id]
    assert db.get_item(row.id).state in ("NeedsRetry", "Downloading")


def test_a_kill_mid_download_is_recovered():
    row = _row(2, 1, state="Downloading")
    db.upsert_item(row)

    ctx, manager = _ctx()
    result = ChannelCopyService(ctx).auto_resume()

    assert result["resumed"] is True
    assert manager.scope == [row.id]


def test_a_lecture_that_landed_before_the_kill_is_adopted_not_reposted():
    """Reconcile runs first, so the recovery never posts a second copy."""
    row = _row(3, 1, state="Uploading", name="IMMUNOLOGY 3.mp4", size=24)
    db.upsert_item(row)

    ctx, manager = _ctx(posted=[_Posted(77, 24, "IMMUNOLOGY 3.mp4")])
    result = ChannelCopyService(ctx).auto_resume()

    stored = db.get_item(row.id)
    assert stored.state == "Uploaded"
    assert stored.destination_message_id == 77
    assert result["resumed"] is False
    assert result["reason"] == "nothing-pending"
    assert manager.scope is None, "nothing left to post, so no run starts"


def test_a_drive_row_caught_mid_upload_is_left_to_the_drive_start():
    """The channel resume must not re-queue Drive work behind the operator's back."""
    row = _row(4, 1, state="Uploading")
    row.destination_kind = "drive"
    db.upsert_item(row)

    ctx, _manager = _ctx()
    result = ChannelCopyService(ctx).auto_resume()

    assert result["resumed"] is False
    assert result["reason"] == "nothing-pending"
    assert db.get_item(row.id).state == "Uploading"
    assert ctx.folder_id == "not-called"
