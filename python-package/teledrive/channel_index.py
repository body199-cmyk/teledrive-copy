"""Index message for a Telegram-channel copy destination.

Every copied lecture needs one clickable link, in source order, in two places:
pinned at the top of the destination channel and refreshed as the newest
message at the bottom. Telegram caps a message at 4096 characters, so a
600-lecture index is several numbered parts. Part 1 is pinned; the remaining
parts are sent as replies to it so the set stays together.

The text building is pure (no Telegram import) so it can be unit-tested; only
:func:`publish_index` talks to the client.
"""
from __future__ import annotations

from dataclasses import dataclass
from typing import Any, Iterable, Sequence

from .logging_config import get_logger
from .utils import human_bytes

_log = get_logger("teledrive.channel_index")

#: Telegram's hard limit is 4096 characters per message. Stay well under it so
#: an emoji-heavy name or a long link can never push a part over the edge.
MAX_PART_CHARS = 3500

#: Longest file name kept in the index before the middle is elided.
MAX_NAME_CHARS = 70

DEFAULT_HEADER = "فهرس المحاضرات — Lectures index"
DEFAULT_FOOTER = ""


@dataclass(frozen=True)
class IndexEntry:
    """One copied lecture as it appears in the index."""

    seq: int
    name: str
    size_bytes: int
    message_id: int
    kind: str = "video"  # "video" | "document" | "gap"

    @property
    def is_gap(self) -> bool:
        return self.kind == "gap"


def _short_name(name: str, limit: int = MAX_NAME_CHARS) -> str:
    text = " ".join(str(name or "").split())
    if len(text) <= limit:
        return text
    head = max(1, (limit - 3) // 2)
    tail = max(1, limit - 3 - head)
    return f"{text[:head]}...{text[-tail:]}"


def message_link(chat_id: int, message_id: int, username: str | None = None) -> str:
    """Public link to one message, for a public channel or a private one."""
    handle = str(username or "").strip().lstrip("@")
    if handle:
        return f"https://t.me/{handle}/{int(message_id)}"
    text = str(int(chat_id))
    # Only a -100 supergroup or channel id carries the 100 marker to strip.
    internal = text[4:] if text.startswith("-100") and len(text) > 4 else text.lstrip("-")
    return f"https://t.me/c/{internal}/{int(message_id)}"


def format_entry(entry: IndexEntry, chat_id: int, username: str | None = None) -> str:
    """One index line: number, name, size and the clickable link."""
    if entry.is_gap:
        return f"{entry.seq}. {_short_name(entry.name)} — (لم يُنقل / not copied)"
    link = message_link(chat_id, entry.message_id, username)
    size = human_bytes(entry.size_bytes) if entry.size_bytes else ""
    suffix = f" — {size}" if size else ""
    return f"{entry.seq}. {_short_name(entry.name)}{suffix} — {link}"


def _split_lines(lines: Sequence[str], header: str, footer: str, max_chars: int) -> list[str]:
    """Pack lines into message-sized parts, numbering them once the count is known.

    Two passes: pack raw lines first (so the count is exact), then prepend a
    ``(i/n)`` marker to every part. The marker is short and fixed, so the
    packing decision from pass one stays valid.
    """
    parts: list[list[str]] = []
    current: list[str] = []
    used = len(header) + 1
    for line in lines:
        # +1 for the newline that joins it to the part
        if current and used + len(line) + 1 > max_chars:
            parts.append(current)
            current = []
            used = 1
        current.append(line)
        used += len(line) + 1
    if current:
        parts.append(current)
    if not parts:
        return []

    total = len(parts)
    rendered: list[str] = []
    for index, chunk in enumerate(parts, start=1):
        head = header if index == 1 else f"{header} ({index}/{total})"
        if index == 1 and total > 1:
            head = f"{header} (1/{total})"
        body = "\n".join(chunk)
        text = f"{head}\n{body}"
        if index == total and footer:
            text = f"{text}\n{footer}"
        rendered.append(text)
    return rendered


def build_index_parts(
    entries: Iterable[IndexEntry],
    *,
    chat_id: int,
    username: str | None = None,
    header: str = DEFAULT_HEADER,
    footer: str = DEFAULT_FOOTER,
    max_chars: int = MAX_PART_CHARS,
) -> list[str]:
    """Render the whole index as one or more Telegram message bodies."""
    ordered = sorted(entries, key=lambda item: (item.seq, item.message_id))
    lines = [format_entry(entry, chat_id, username) for entry in ordered]
    if not lines:
        return [header]
    return _split_lines(lines, header, footer, max_chars)


async def publish_index(
    telegram: Any,
    chat: Any,
    parts: Sequence[str],
    *,
    previous_bottom_ids: Sequence[int] = (),
    previous_pinned_ids: Sequence[int] = (),
    pin: bool = True,
) -> dict[str, Any]:
    """Send the index to the destination, pinned at the top and copied at the bottom.

    Returns the ids the caller must remember: ``pinned_ids`` (the top copy, only
    the first part is pinned) and ``bottom_ids`` (the newest-message copy, which
    is deleted and re-sent on the next refresh).
    """
    if not parts:
        return {"pinned_ids": [], "bottom_ids": [], "undeleted_ids": [], "pin_failed": False}

    pinned_ids: list[int] = []
    bottom_ids: list[int] = []
    pin_failed = False
    try:
        first = await telegram.send_channel_text(chat, parts[0])
        first_id = int(getattr(first, "id", 0) or 0)
        pinned_ids.append(first_id)
        if pin and first_id:
            try:
                await telegram.pin_channel_message(chat, first_id)
            except Exception as exc:  # a pin failure must not lose the index itself
                _log.warning("index pin failed: %s", type(exc).__name__)
                pin_failed = True
        for part in parts[1:]:
            sent = await telegram.send_channel_text(chat, part, reply_to=first_id or None)
            pinned_ids.append(int(getattr(sent, "id", 0) or 0))

        for part in parts:
            sent = await telegram.send_channel_text(chat, part)
            bottom_ids.append(int(getattr(sent, "id", 0) or 0))
    except Exception:
        # A send failed halfway. The parts already sent were never recorded, so
        # they would sit in the channel as duplicate indexes forever. Remove
        # them, and leave the OLD index alone until a complete one exists.
        partial = sorted({i for i in pinned_ids + bottom_ids if i})
        if partial:
            try:
                await telegram.delete_channel_messages(chat, partial)
            except Exception as exc:  # noqa: BLE001 - never mask the real failure
                _log.warning("half-sent index cleanup failed: %s", type(exc).__name__)
        raise

    fresh = set(pinned_ids) | set(bottom_ids)
    # Every older index part goes, the top copies as well as the bottom ones,
    # so refreshes never pile up old indexes in the channel.
    stale = sorted(
        {int(i) for i in list(previous_bottom_ids) + list(previous_pinned_ids) if i}
        - fresh
    )
    undeleted: list[int] = []
    if pin_failed:
        # The new top copy is not pinned. The previously pinned copy is then the
        # only pinned index the channel has, so it must not be deleted. It stays
        # on record (like an undeleted id) and is replaced once a pin succeeds.
        kept = [i for i in stale if i in {int(x) for x in previous_pinned_ids if x}]
        stale = [i for i in stale if i not in kept]
        undeleted.extend(kept)
    if stale:
        try:
            await telegram.delete_channel_messages(chat, stale)
        except Exception as exc:
            # An admin who is not the creator can be refused. The old ids must
            # stay on record so the next refresh retries them, otherwise every
            # refresh leaves one more index behind and nobody ever knows.
            _log.warning("stale index cleanup failed: %s", type(exc).__name__)
            undeleted.extend(stale)

    return {
        "pinned_ids": pinned_ids,
        "bottom_ids": bottom_ids,
        "undeleted_ids": undeleted,
        "pin_failed": pin_failed,
    }
