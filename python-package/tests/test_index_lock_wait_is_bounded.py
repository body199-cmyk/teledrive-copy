"""A refresh must not wait forever for the channel's index lock.

The lock is what stops two publishes for one channel from overlapping. If the
holder wedges (a FloodWait on the pin, a stuck upload), an unbounded wait puts
every later refresh for that channel behind it for the life of the process.
The wait is bounded instead: the late refresh gives up, records an event, and
leaves the channel untouched.
"""
from __future__ import annotations

import asyncio
from types import SimpleNamespace

from teledrive import channel_copy
from teledrive import database as db
from teledrive.channel_copy import ChannelCopyService, index_state

from .test_channel_copy import _row

DEST = 5615924620


class _Channel:
    def __init__(self) -> None:
        self.next_id = 500
        self.messages: dict[int, str] = {}

    async def channel_info(self, chat):
        await asyncio.sleep(0)
        return {"chat_id": int(chat), "title": "Dr ta7", "username": "drta7", "can_post": True}

    async def send_channel_text(self, chat, text, reply_to=None):
        await asyncio.sleep(0)
        self.next_id += 1
        self.messages[self.next_id] = text
        return SimpleNamespace(id=self.next_id, text=text)

    async def pin_channel_message(self, chat, message_id):
        await asyncio.sleep(0)

    async def delete_channel_messages(self, chat, ids):
        await asyncio.sleep(0)
        for i in ids:
            self.messages.pop(int(i), None)


def _service(client):
    queue_manager = SimpleNamespace(
        bulk_enqueue=lambda items: list(items), pause=lambda: {}, stop=lambda: {}, resume=lambda: {}
    )
    ctx = SimpleNamespace(
        aio=None,
        telegram_auth=SimpleNamespace(authorized=True, client=client),
        drive_client=None,
        queue_manager=queue_manager,
    )
    queue_manager.ctx = ctx
    return ChannelCopyService(ctx)


def test_a_refresh_gives_up_when_the_lock_is_held_too_long(monkeypatch):
    monkeypatch.setattr(channel_copy, "INDEX_LOCK_WAIT_SECONDS", 0.05)
    db.upsert_item(_row(1, 1, state="Uploaded", dest_message_id=501, name="lecture 1.mp4"))
    client = _Channel()
    service = _service(client)

    async def go():
        lock = service._index_locks.setdefault(DEST, asyncio.Lock())
        async with lock:  # a wedged holder
            return await service.refresh_index_async(DEST)

    result = asyncio.run(go())

    assert result.get("published") is False, result
    assert result.get("reason") == "lock-timeout", result
    assert client.messages == {}, "a refresh that never got the lock must not touch the channel"
    assert any(
        "lock wait timed out" in (event.get("message") or "")
        for event in db.recent_events(30)
    ), "the give-up has to leave a trace someone can find"


def test_the_lock_is_free_again_after_a_publish(monkeypatch):
    db.upsert_item(_row(1, 1, state="Uploaded", dest_message_id=501, name="lecture 1.mp4"))
    client = _Channel()
    service = _service(client)

    async def go():
        first = await service.refresh_index_async(DEST)
        second = await service.refresh_index_async(DEST)
        return first, second

    first, second = asyncio.run(go())
    assert first.get("published") is not False and second.get("published") is not False
    lock = service._index_locks.get(DEST)
    assert lock is not None and lock.locked() is False
    state = index_state(DEST)
    recorded = set(state["pinned_ids"]) | set(state["bottom_ids"])
    assert set(client.messages) == recorded
