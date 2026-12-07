"""The saved channel list the dashboard keeps, and nothing else.

A channel is added once and then reused: the copy panel and the upload panel
both pick from this list instead of asking him to paste a link every time.
The list is stored in settings as JSON, so it survives a restart, a Colab
reconnect and a package update, and it needs no schema migration.

Only ids, titles and an optional note are kept here. Resolving a link to a
channel needs the Telegram client, so that lives in ``channel_copy``; this
module is deliberately free of network calls so it can be tested directly.
"""
from __future__ import annotations

import json
import time
from typing import Any, Optional

from . import database as db
from .logging_config import get_logger

_log = get_logger("teledrive.channels")

#: Settings key holding the JSON list.
SAVED_CHANNELS_SETTING = "saved_channels"

#: Enough for anyone's working set, small enough that the setting stays cheap.
MAX_SAVED_CHANNELS = 50

#: A note is a reminder for him, not a place to store data.
MAX_NOTE_CHARS = 80


def _clean_note(note: Any) -> str:
    return " ".join(str(note or "").split())[:MAX_NOTE_CHARS]


def list_saved() -> list[dict[str, Any]]:
    """Every saved channel, newest first. An unreadable list reads as empty."""
    raw = db.get_setting(SAVED_CHANNELS_SETTING, "[]") or "[]"
    try:
        items = json.loads(raw)
    except (TypeError, ValueError):
        _log.warning("saved channel list is unreadable; treating it as empty")
        return []
    if not isinstance(items, list):
        return []
    return [
        item
        for item in items
        if isinstance(item, dict) and str(item.get("id", "")).lstrip("-").isdigit()
    ]


def _save(items: list[dict[str, Any]]) -> None:
    db.set_setting(
        SAVED_CHANNELS_SETTING,
        json.dumps(items[:MAX_SAVED_CHANNELS], ensure_ascii=False),
    )


def add(ref: dict[str, Any], note: Any = "") -> dict[str, Any]:
    """Save one resolved channel. Adding the same id again updates it."""
    chat_id = int(ref["id"])
    entry = {
        "id": chat_id,
        "title": str(ref.get("title") or ""),
        "username": ref.get("username") or None,
        "can_post": bool(ref.get("can_post")),
        "note": _clean_note(note),
        "added_at": int(time.time()),
    }
    kept = [item for item in list_saved() if int(item.get("id", 0)) != chat_id]
    kept.insert(0, entry)
    _save(kept)
    return entry


def remove(chat_id: Any) -> dict[str, Any]:
    """Forget one channel. Removing what is not there is not an error."""
    try:
        target = int(str(chat_id).strip())
    except (TypeError, ValueError):
        return {"removed": False, "reason": "bad-id"}
    items = list_saved()
    kept = [item for item in items if int(item.get("id", 0)) != target]
    if len(kept) == len(items):
        return {"removed": False, "reason": "not-found"}
    _save(kept)
    return {"removed": True, "id": target}


def find(chat_id: Any) -> Optional[dict[str, Any]]:
    """One saved channel by id, or None."""
    try:
        target = int(str(chat_id).strip())
    except (TypeError, ValueError):
        return None
    for item in list_saved():
        if int(item.get("id", 0)) == target:
            return item
    return None
