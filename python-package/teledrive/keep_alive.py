"""Keep the Colab session awake only while the queue still has work.

The failure this exists for: a copy died mid-run on 6 Dec because nothing was
holding the session awake. Starting the keep-alive by hand was easy to forget,
so the engine now starts it with the run and stops it by itself.

Rules, all enforced here rather than in the notebook:

* it starts when a run starts (``ensure_running`` is called by every Start);
* it stays awake only while the engine still has work it can progress, and
  stops on the first tick that finds none, so an idle notebook is allowed to
  sleep again. A queue the operator paused or stopped is not active work;
* it stops after :data:`MAX_AWAKE_SECONDS` (12 hours) even if work remains,
  because a longer session is not something this code can honestly promise;
* it never raises into a run: every failure is logged and recorded as an event.
"""
from __future__ import annotations

import threading
import time
from typing import Any, Optional

from . import database as db
from . import run_summary, session_vault
from .logging_config import get_logger

_log = get_logger("teledrive.keep_alive")

#: How often the supervisor re-checks whether work is still active.
CHECK_SECONDS = 30

#: Hard ceiling for one awake window, measured from the moment it started.
MAX_AWAKE_SECONDS = 12 * 60 * 60

_LOCK = threading.Lock()
_STOP = threading.Event()
_THREAD: Optional[threading.Thread] = None
_STARTED_AT: Optional[float] = None


#: States the engine will move on its own. ``Paused`` is excluded because a
#: pause waits for a human, and ``Stopped`` is final: a queue the operator
#: stopped has no work left to protect, so the session is allowed to sleep.
ACTIVE_STATES = (
    "Pending",
    "Analyzing",
    "Downloading",
    "Downloaded",
    "Uploading",
    "Verifying",
    "UploadedPendingCheckpoint",
    "NeedsRetry",
)


def active_work() -> bool:
    """True while any row is queued, in flight, or waiting to be retried."""
    try:
        counts_now = db.counts_by_state()
        return any(int(counts_now.get(state, 0)) > 0 for state in ACTIVE_STATES)
    except Exception as exc:  # noqa: BLE001 - an unreadable queue is not an idle one
        # A failed read says nothing about the queue. Standing down on a
        # transient SQLite error is how a live run dies in its sleep, so the
        # unknown case keeps the session awake and the 12-hour ceiling bounds it.
        _log.warning("keep-alive could not read the queue, staying awake: %s", exc)
        return True


def running() -> bool:
    thread = _THREAD
    return thread is not None and thread.is_alive()


def status() -> dict[str, Any]:
    started = _STARTED_AT
    return {
        "running": running(),
        "elapsed_seconds": None if started is None else round(time.monotonic() - started, 1),
        "max_awake_seconds": MAX_AWAKE_SECONDS,
        "check_seconds": CHECK_SECONDS,
        "active_work": active_work(),
    }


def _tick(now: Optional[float] = None) -> dict[str, Any]:
    """One supervisor decision. Exposed so tests need no real sleeping."""
    now = time.monotonic() if now is None else now
    started = _STARTED_AT
    if started is not None and now - started >= MAX_AWAKE_SECONDS:
        return stop("max-window")
    if not active_work():
        return stop("queue-empty")
    return {"stopped": False, "reason": "active"}


def _loop(stop_event: threading.Event, interval: float) -> None:
    while not stop_event.wait(interval):
        try:
            result = _tick()
        except Exception as exc:  # noqa: BLE001 - the supervisor must survive
            _log.warning("keep-alive tick failed: %s", exc)
            continue
        if result.get("stopped"):
            return


def ensure_running(interval_seconds: int = CHECK_SECONDS) -> dict[str, Any]:
    """Start the supervisor when work is active. Idempotent."""
    global _THREAD, _STOP, _STARTED_AT
    with _LOCK:
        if running():
            return {"started": False, "reason": "already-running", "status": status()}
        if not active_work():
            return {"started": False, "reason": "idle", "status": status()}
        interval = max(5.0, float(interval_seconds or CHECK_SECONDS))
        _STOP = threading.Event()
        _STARTED_AT = time.monotonic()
        thread = threading.Thread(
            target=_loop, args=(_STOP, interval), name="td-keepalive-supervisor", daemon=True
        )
        _THREAD = thread
    thread.start()
    heartbeat: dict[str, Any]
    try:
        heartbeat = session_vault.start_keepalive(interval_seconds=int(interval))
    except Exception as exc:  # noqa: BLE001 - heartbeat is best effort
        heartbeat = {"started": False, "reason": f"{type(exc).__name__}: {exc}"[:200]}
    db.add_event("", "keepalive", "keep-alive started", {"interval": int(interval)})
    return {"started": True, "reason": "ok", "keepalive": heartbeat, "status": status()}


def stop(reason: str = "stopped") -> dict[str, Any]:
    """Stop the supervisor and the heartbeat. Safe to call twice."""
    global _THREAD, _STARTED_AT
    with _LOCK:
        was_running = running()
        _STOP.set()
        _THREAD = None
        _STARTED_AT = None
    try:
        heartbeat = session_vault.stop_keepalive()
    except Exception as exc:  # noqa: BLE001
        heartbeat = {"stopped": False, "reason": f"{type(exc).__name__}: {exc}"[:200]}
    if was_running:
        db.add_event("", "keepalive", "keep-alive stopped", {"reason": reason})
    return {"stopped": was_running, "reason": reason, "keepalive": heartbeat}


def stop_if_idle() -> dict[str, Any]:
    """Stop when the queue is empty; leave an active run alone."""
    if active_work():
        return {"stopped": False, "reason": "active"}
    return stop("queue-empty")


def reset_for_tests() -> None:
    global _THREAD, _STARTED_AT
    with _LOCK:
        _STOP.set()
        _THREAD = None
        _STARTED_AT = None
    session_vault.reset_keepalive_for_tests()
