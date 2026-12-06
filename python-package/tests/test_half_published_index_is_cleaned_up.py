"""A send that fails halfway through publishing the index must not leave strays.

publish_index sends the top copy, pins it, then the bottom copy, then deletes the
old index. If a later part fails to send (flood-wait, network), the parts already
sent were never recorded, so they stayed in the channel forever as duplicate
indexes, and the next refresh could not know about them. The old index must stay
untouched and the half-sent parts must be removed.
"""
from __future__ import annotations

import asyncio
from types import SimpleNamespace

import pytest

from teledrive.channel_index import publish_index


class _Tg:
    def __init__(self, fail_on_send: int) -> None:
        self.fail_on_send = fail_on_send
        self.sent = 0
        self.next_id = 100
        self.deleted: list[int] = []

    async def send_channel_text(self, chat, text, reply_to=None):
        self.sent += 1
        if self.sent == self.fail_on_send:
            raise RuntimeError("flood wait")
        self.next_id += 1
        return SimpleNamespace(id=self.next_id)

    async def pin_channel_message(self, chat, message_id):
        return None

    async def delete_channel_messages(self, chat, ids):
        self.deleted.extend(ids)


def test_a_failure_halfway_removes_the_parts_already_sent_and_keeps_the_old_index():
    tg = _Tg(fail_on_send=3)  # part 1 top ok, part 2 top ok, part 1 bottom fails
    with pytest.raises(RuntimeError):
        asyncio.run(
            publish_index(
                tg, 5, ["part one", "part two"],
                previous_bottom_ids=[7], previous_pinned_ids=[3],
            )
        )
    assert {101, 102} <= set(tg.deleted), "half-sent index parts were left in the channel"
    assert 3 not in tg.deleted and 7 not in tg.deleted, "the old index must stay until the new one is complete"


def test_a_complete_publish_is_unchanged():
    tg = _Tg(fail_on_send=0)
    result = asyncio.run(
        publish_index(tg, 5, ["only"], previous_bottom_ids=[7], previous_pinned_ids=[3])
    )
    assert set(tg.deleted) == {3, 7}
    assert len(result["pinned_ids"]) == 1 and len(result["bottom_ids"]) == 1
