"""ADV-11: a failed checkpoint restore must never look like "no checkpoint".

On a fresh runtime the app restored 0 rows although a valid checkpoint
database existed. The cause is that restore_from_drive swallows every
exception and returns None, which is the same value it returns when there
genuinely is no checkpoint. The caller therefore cannot tell "nothing to
restore" from "restore failed", and continues with an empty queue.
"""

from __future__ import annotations

import pytest

from teledrive import checkpoint_manager


class _DriveWithCheckpoint:
    """A Drive that has a checkpoint file, but whose download fails."""

    def __init__(self, fail_download: bool = True, children=None):
        self.fail_download = fail_download
        self._children = children

    def find_folder(self, name):
        return "folder-1"

    def list_children(self, folder_id):
        if self._children is not None:
            return self._children
        return [{"id": "ck-1", "name": "teledrive_checkpoint_2026-12-06.json", "modifiedTime": "2026-12-06T00:00:00Z"}]

    def download_bytes(self, file_id):
        if self.fail_download:
            raise RuntimeError("drive download failed")
        return b'{"items": []}'


class _DriveWithNoCheckpoint:
    def find_folder(self, name):
        return "folder-1"

    def list_children(self, folder_id):
        return []

    def download_bytes(self, file_id):  # pragma: no cover - must not be called
        raise AssertionError("no download expected when there is no checkpoint")


def test_a_failed_restore_is_not_reported_as_no_checkpoint():
    drive = _DriveWithCheckpoint(fail_download=True)

    try:
        result = checkpoint_manager.restore_from_drive(drive)
    except Exception:
        # Raising is an acceptable way to surface the failure.
        return

    assert result is not None, (
        "a restore that failed on a real checkpoint must not return None: "
        "None is what 'no checkpoint exists' returns, so the caller silently "
        "continues with an empty queue and the copy never resumes"
    )
    assert isinstance(result, dict) and result.get("error"), (
        "a failed restore must be distinguishable from an absent checkpoint, "
        f"got {result!r}"
    )


def test_an_absent_checkpoint_is_still_reported_as_absent():
    drive = _DriveWithNoCheckpoint()

    assert checkpoint_manager.restore_from_drive(drive) is None
