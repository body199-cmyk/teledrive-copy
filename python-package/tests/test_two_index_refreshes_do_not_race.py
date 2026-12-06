"""Two index refreshes for the same channel must not run at the same time.

Both used to read the same saved index state, both published a new index, and
the second save overwrote the first. The first refresh's messages were then
unknown to the state and stayed in the channel as duplicate indexes forever.
After any number of overlapping refreshes the channel must hold exactly the
messages the saved state names.
"""
from __future__ import annotations

import asyncio
from types import SimpleNamespace

from teledrive import database as db
from teledrive.channel_copy import ChannelCopyService, index_state

from .test_channel_copy import _row

DEST = 5615924620


class _Channel:
    """A channel that really keeps what is sent and really deletes."""

    def __init__(self) -> None:
        self.next_id = 500
        self.messages: dict[int, str] = {}

    async def channel_info(self, chat):
        await asyncio.sleep(0)
        return {"chat_id": int(chat), "title": "Dr ta7", "username": "drta7", "can_post": True}

    async def send_channel_text(self, chat, text, reply_to=None):
        await asyncio.sleep(0.01)  # yield, so overlapping refreshes interleave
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


def test_overlapping_refreshes_leave_exactly_the_recorded_index_in_the_channel():
    db.upsert_item(_row(1, 1, state="Uploaded", dest_message_id=501, name="lecture 1.mp4"))
    client = _Channel()
    service = _service(client)

    async def go():
        await asyncio.gather(*(service.refresh_index_async(DEST) for _ in range(4)))
        await service.refresh_index_async(DEST)

    asyncio.run(go())

    state = index_state(DEST)
    recorded = set(state["pinned_ids"]) | set(state["bottom_ids"])
    assert set(client.messages) == recorded, (
        f"channel holds {sorted(client.messages)} but the state names {sorted(recorded)}: "
        "the difference is duplicate indexes nobody can find"
    )
