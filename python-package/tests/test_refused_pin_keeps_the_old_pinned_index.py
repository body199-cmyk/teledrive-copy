"""A pin that fails must not leave the channel with no pinned index.

publish_index sends the new top copy, tries to pin it, and then deletes every
older index message, including the previously pinned one. If the pin fails
(flood-wait, missing right) the old pinned copy used to be deleted anyway, so
the channel ended with nothing pinned, and the failure was only a log line.
"""
from __future__ import annotations

import asyncio
from types import SimpleNamespace

from teledrive.channel_index import publish_index


class _Tg:
    def __init__(self, pin_works: bool) -> None:
        self.pin_works = pin_works
        self.next_id = 100
        self.deleted: list[int] = []

    async def send_channel_text(self, chat, text, reply_to=None):
        self.next_id += 1
        return SimpleNamespace(id=self.next_id)

    async def pin_channel_message(self, chat, message_id):
        if not self.pin_works:
            raise RuntimeError("flood wait")

    async def delete_channel_messages(self, chat, ids):
        self.deleted.extend(ids)


def test_a_failed_pin_is_reported_and_the_old_pinned_copy_survives():
    tg = _Tg(pin_works=False)
    result = asyncio.run(
        publish_index(tg, 5, ["index"], previous_bottom_ids=[7], previous_pinned_ids=[3])
    )
    assert result["pin_failed"] is True
    assert 3 not in tg.deleted, "the only pinned index was deleted although the new pin failed"
    assert 3 in result["undeleted_ids"], "the kept pinned copy is not on record for the next refresh"
    assert 7 in tg.deleted, "an unpinned old bottom copy should still be cleaned up"


def test_a_working_pin_replaces_the_old_pinned_copy_as_before():
    tg = _Tg(pin_works=True)
    result = asyncio.run(
        publish_index(tg, 5, ["index"], previous_bottom_ids=[7], previous_pinned_ids=[3])
    )
    assert result["pin_failed"] is False
    assert set(tg.deleted) == {3, 7}
    assert result["undeleted_ids"] == []
