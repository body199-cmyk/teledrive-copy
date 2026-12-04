"""Proof tests for the ten copy.* controls.

Each test names the action it proves and asserts the handler reaches exactly
the service path declared in ACTION_SPECS. The panel is allowed to render a
copy number only because the engine produced it.
"""
from __future__ import annotations

import pytest


class Recorder:
    """Stand-in for Handlers.call: records the declared service path."""

    def __init__(self, results=None):
        self.calls = []
        self.results = results or {}

    def __call__(self, action_id, *args, **kwargs):
        self.calls.append((action_id, args))
        return self.results.get(action_id, {})


def _wire(ctx, monkeypatch, results=None):
    recorder = Recorder(results)
    monkeypatch.setattr(ctx.handlers, "call", recorder)
    return recorder


def test_copy_list_destinations_lists_postable_channels(ctx, monkeypatch):
    recorder = _wire(
        ctx,
        monkeypatch,
        {"copy.list_destinations": [{"id": 5615924620, "title": "Dr ta7"}]},
    )
    source_update, dest_update, status = ctx.handlers.h_copy_list_destinations()
    assert recorder.calls[0][0] == "copy.list_destinations"
    assert source_update["choices"] == ["Dr ta7 :: 5615924620"]
    assert dest_update["choices"] == ["Dr ta7 :: 5615924620"]
    assert "1" in status


def test_copy_plan_reports_files_and_bytes_before_any_byte_moves(ctx, monkeypatch):
    plan = {
        "source": {"title": "Dr.Ta7", "chat_id": -1003722562419},
        "destination": {"title": "Dr ta7", "chat_id": 5615924620},
        "total": 619,
        "total_bytes": 130_862_000_000,
        "total_human": "121.9 GB",
        "largest_bytes": 1_860_000_000,
        "already_done": 3,
        "pending": 616,
        "pending_human": "121.4 GB",
    }
    recorder = _wire(ctx, monkeypatch, {"copy.plan": plan})
    text, rows = ctx.handlers.h_copy_plan("-1003722562419", "5615924620")
    action_id, args = recorder.calls[0]
    assert action_id == "copy.plan"
    assert args == ("-1003722562419", "5615924620")
    assert "619" in text and "616" in text and "Dr ta7" in text
    assert isinstance(rows, list)


def test_copy_enqueue_creates_rows_keyed_on_the_source_message(ctx, monkeypatch):
    recorder = _wire(ctx, monkeypatch, {"copy.enqueue": {"enqueued": 5, "skipped_existing": 1}})
    text, rows = ctx.handlers.h_copy_enqueue("-1003877160788", "5865703163")
    assert recorder.calls[0][0] == "copy.enqueue"
    assert recorder.calls[0][1] == ("-1003877160788", "5865703163")
    assert "5" in text and "1" in text
    assert isinstance(rows, list)


def test_copy_start_begins_the_pending_rows(ctx, monkeypatch):
    recorder = _wire(ctx, monkeypatch)
    ctx.handlers.h_copy_start()
    assert recorder.calls[0][0] == "copy.start"


def test_copy_pause_stops_taking_new_rows_without_losing_any(ctx, monkeypatch):
    recorder = _wire(ctx, monkeypatch)
    text, rows = ctx.handlers.h_copy_pause()
    assert recorder.calls[0][0] == "copy.pause"
    assert text.startswith("✅")
    assert isinstance(rows, list)


def test_copy_resume_continues_from_the_same_sequence(ctx, monkeypatch):
    recorder = _wire(ctx, monkeypatch)
    ctx.handlers.h_copy_resume()
    assert recorder.calls[0][0] == "copy.resume"


def test_copy_stop_leaves_a_resumable_state(ctx, monkeypatch):
    recorder = _wire(ctx, monkeypatch)
    ctx.handlers.h_copy_stop()
    assert recorder.calls[0][0] == "copy.stop"


def test_copy_status_reads_progress_without_the_dashboard(ctx, monkeypatch):
    status = {
        "destinations": [
            {
                "id": 5615924620,
                "title": "Dr ta7",
                "total": 619,
                "done": 12,
                "percent": 1.9,
                "bytes_done": 3_000_000_000,
                "bytes_total": 130_862_000_000,
                "speed_bps": 1_200_000,
                "failed": 0,
            }
        ]
    }
    recorder = _wire(ctx, monkeypatch, {"copy.status": status})
    text, rows = ctx.handlers.h_copy_status()
    assert recorder.calls[0][0] == "copy.status"
    assert "12/619" in text and "1.9%" in text
    assert isinstance(rows, list)


def test_copy_refresh_index_republishes_the_pinned_index(ctx, monkeypatch):
    recorder = _wire(ctx, monkeypatch, {"copy.refresh_index": {"entries": 12, "parts": 2}})
    text, rows = ctx.handlers.h_copy_refresh_index("5615924620")
    assert recorder.calls[0][0] == "copy.refresh_index"
    assert recorder.calls[0][1] == ("5615924620",)
    assert "12" in text
    assert isinstance(rows, list)


def test_copy_benchmark_reports_the_measured_throughput(ctx, monkeypatch):
    result = {
        "size_mb": 12,
        "results": [
            {"streams": 1, "seconds": 10.0, "mbps": 1.2},
            {"streams": 2, "seconds": 9.0, "mbps": 1.33},
            {"streams": 4, "seconds": 8.5, "mbps": 1.41},
        ],
    }
    recorder = _wire(ctx, monkeypatch, {"copy.benchmark": result})
    text, rows = ctx.handlers.h_copy_benchmark()
    assert recorder.calls[0][0] == "copy.benchmark"
    assert "1x 1.2 MB/s" in text and "4x 1.41 MB/s" in text
    assert isinstance(rows, list)
