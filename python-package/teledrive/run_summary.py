"""Run finish detection and the one-shot completion notification.

Two jobs, neither of which touches Telegram content:

* :func:`summary` answers whether the queue is finished. Any row still in a
  live state (pending, in flight, paused, needs-retry, stopped) means the run
  is not over, so no completion message may be sent.
* :func:`notify_if_finished` sends ONE message per run when the last row
  settles. The run counter is the idempotency key: the notification is claimed
  in settings before the send, so two concurrent callbacks cannot both send,
  and a failed send releases the claim so a later call can retry.

A finished run with nothing settled (an empty queue) never notifies.
"""
from __future__ import annotations

from typing import Any, Callable, Optional

from . import database as db
from .logging_config import get_logger

_log = get_logger("teledrive.run_summary")

#: States in which work is still expected. A row in any of these means the run
#: is not finished, including ``Paused`` and ``Stopped`` (an operator stop is
#: not a completion).
LIVE_STATES = (
    "Pending",
    "Analyzing",
    "Downloading",
    "Downloaded",
    "Uploading",
    "Verifying",
    "UploadedPendingCheckpoint",
    "Paused",
    "NeedsRetry",
    "Stopped",
)

#: States a row can rest in once the engine is done with it.
SETTLED_STATES = ("Uploaded", "Failed", "Skipped", "Deleted")

RUN_SEQ_SETTING = "run_seq"
NOTIFY_SEQ_SETTING = "run_notify_seq"


def counts() -> dict[str, int]:
    return db.counts_by_state()


def summary() -> dict[str, Any]:
    """Current queue state, with a single ``finished`` verdict."""
    counts_now = counts()
    remaining = sum(int(counts_now.get(state, 0)) for state in LIVE_STATES)
    done = int(counts_now.get("Uploaded", 0))
    failed = int(counts_now.get("Failed", 0))
    skipped = int(counts_now.get("Skipped", 0))
    deleted = int(counts_now.get("Deleted", 0))
    settled = done + failed + skipped + deleted
    return {
        "done": done,
        "failed": failed,
        "skipped": skipped,
        "deleted": deleted,
        "settled": settled,
        "remaining": remaining,
        "finished": remaining == 0 and settled > 0,
    }


def _as_int(value: Any, default: int = 0) -> int:
    try:
        return int(str(value).strip())
    except (TypeError, ValueError):
        return default


def current_run_seq() -> int:
    return _as_int(db.get_setting(RUN_SEQ_SETTING, "0"))


def next_run_seq() -> int:
    """Open a new run and return its number. Called when a run starts."""
    nxt = current_run_seq() + 1
    db.set_setting(RUN_SEQ_SETTING, str(nxt))
    return nxt


def notified_seq() -> int:
    return _as_int(db.get_setting(NOTIFY_SEQ_SETTING, "0"))


def message_text(snap: dict[str, Any], lang: Optional[str] = None) -> str:
    from . import i18n

    template = i18n.t("msg.run_finished", lang)
    try:
        return template.format(
            done=snap["done"],
            failed=snap["failed"],
            skipped=snap["skipped"],
            total=snap["settled"],
        )
    except (KeyError, IndexError, ValueError):
        return template


def _default_sender(ctx: Any) -> Callable[[Any, str], Any]:
    """Send through the connected Telegram account, synchronously for callers."""

    def send(chat: Any, text: str) -> Any:
        auth = getattr(ctx, "telegram_auth", None)
        client = getattr(auth, "client", None)
        if client is None:
            raise RuntimeError("telegram client is not connected")
        coro = client.send_channel_text(chat if chat is not None else "me", text)
        aio = getattr(ctx, "aio", None)
        if aio is None:
            raise RuntimeError("no async runtime")
        future = aio.submit(coro)
        return future.result(timeout=20)

    return send


def notify_if_finished(
    ctx: Any = None,
    chat: Any = None,
    sender: Optional[Callable[[Any, str], Any]] = None,
) -> dict[str, Any]:
    """Send the completion message for the current run, at most once.

    Never raises: a failure is logged, recorded as an event, and returned.
    """
    snap = summary()
    if not snap["finished"]:
        return {"sent": False, "reason": "not_finished", **snap}
    seq = current_run_seq()
    if seq <= 0:
        return {"sent": False, "reason": "no_run", **snap}
    if notified_seq() >= seq:
        return {"sent": False, "reason": "already_notified", **snap}
    # Claim before sending: a crash between claim and send loses the message
    # rather than sending it twice, and a send failure releases the claim.
    db.set_setting(NOTIFY_SEQ_SETTING, str(seq))
    text = message_text(snap)
    try:
        send = sender or _default_sender(ctx)
        send(chat, text)
    except Exception as exc:  # noqa: BLE001 - notification must never break a run
        db.set_setting(NOTIFY_SEQ_SETTING, str(seq - 1))
        _log.warning("finish notification failed: %s", exc)
        db.add_event(
            "",
            "notify",
            "finish notification failed",
            {"error": f"{type(exc).__name__}: {exc}"[:300], "run": seq},
        )
        return {
            "sent": False,
            "reason": "error",
            "error": f"{type(exc).__name__}: {exc}"[:300],
            **snap,
        }
    db.add_event(
        "",
        "notify",
        "finish notification sent",
        {
            "run": seq,
            "done": snap["done"],
            "failed": snap["failed"],
            "skipped": snap["skipped"],
            "total": snap["settled"],
        },
    )
    return {"sent": True, "reason": "sent", "run": seq, **snap}
