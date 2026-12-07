"""A pause must survive a restart.

The audit's finding: pausing a copy and then re-running the launch cells started
the copy again, because the paused state lived only in memory. The rows came back
from the checkpoint and nothing remembered that the operator had stopped them.

The fix records the engine state in the checkpoint and re-applies it on restore,
so auto_resume answers operator-paused instead of starting work nobody asked for.
"""
import pytest

from teledrive import checkpoint_manager


def test_a_snapshot_carries_the_engine_state_when_asked():
    paused = checkpoint_manager.make_snapshot(engine_status="paused")
    assert checkpoint_manager.snapshot_engine_status(paused) == "paused"
    # A snapshot taken without a state says nothing, rather than guessing one.
    assert checkpoint_manager.snapshot_engine_status(checkpoint_manager.make_snapshot()) is None


def test_the_pause_is_written_to_disk_and_reads_back(tmp_path, monkeypatch):
    monkeypatch.setattr(checkpoint_manager, "CHECKPOINTS_DIR", tmp_path)
    checkpoint_manager.persist_local("paused")
    restored = checkpoint_manager.restore_latest_local()
    assert checkpoint_manager.snapshot_engine_status(restored) == "paused"


def test_restore_brings_the_queue_back_paused(ctx, tmp_path, monkeypatch):
    """The real path: the launch cell calls restore, and the queue stays paused."""
    monkeypatch.setattr(checkpoint_manager, "CHECKPOINTS_DIR", tmp_path)
    assert ctx.queue_manager.status_label() != "paused"
    checkpoint_manager.persist_local("paused")

    result = ctx.checkpoints.restore_and_reconcile()

    assert result["engine_status"] == "paused"
    assert ctx.queue_manager.status_label() == "paused"


def test_a_snapshot_without_a_state_leaves_the_queue_alone(ctx, tmp_path, monkeypatch):
    monkeypatch.setattr(checkpoint_manager, "CHECKPOINTS_DIR", tmp_path)
    checkpoint_manager.persist_local()

    result = ctx.checkpoints.restore_and_reconcile()

    assert result["engine_status"] is None
    assert ctx.queue_manager.status_label() != "paused"
