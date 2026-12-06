"""Telegram can accept a delete call and keep the message without raising.

For a channel admin without the delete right, or for messages that are not the
account's own, the call can return normally while nothing was removed. The index
refresh then believed the old index was gone. After a delete, the service must
read the ids back and raise if any of them still exist, so the refresh keeps
them on record and retries.
"""
from __future__ import annotations

import asyncio
from types import SimpleNamespace

import pytest

from teledrive.telegram_client import TelegramService


class _FakeTelethon:
    def __init__(self, really_delete: bool) -> None:
        self.messages = {10: "old index", 11: "old index 2", 12: "a lecture"}
        self.really_delete = really_delete
        self.fail_readback = False

    async def delete_messages(self, chat, ids):
        if self.really_delete:
            for i in ids:
                self.messages.pop(i, None)
        return [SimpleNamespace(pts_count=0)]  # accepted, nothing removed

    async def get_messages(self, chat, ids=None):
        if self.fail_readback:
            raise RuntimeError("read-back failed")
        return [SimpleNamespace(id=i) if i in self.messages else None for i in ids]


def _service(fake):
    service = TelegramService.__new__(TelegramService)
    service.client = fake
    return service


def test_a_delete_that_removed_nothing_raises():
    fake = _FakeTelethon(really_delete=False)
    with pytest.raises(PermissionError):
        asyncio.run(_service(fake).delete_channel_messages(5, [10, 11]))
    assert 12 in fake.messages


def test_a_delete_that_worked_passes_and_touches_only_the_asked_ids():
    fake = _FakeTelethon(really_delete=True)
    asyncio.run(_service(fake).delete_channel_messages(5, [10, 11]))
    assert set(fake.messages) == {12}


def test_ids_already_gone_are_not_an_error():
    fake = _FakeTelethon(really_delete=True)
    fake.messages.pop(10)
    asyncio.run(_service(fake).delete_channel_messages(5, [10, 11]))


def test_a_failed_readback_does_not_turn_a_good_delete_into_an_error():
    fake = _FakeTelethon(really_delete=True)
    fake.fail_readback = True
    asyncio.run(_service(fake).delete_channel_messages(5, [10, 11]))
