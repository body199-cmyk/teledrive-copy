"""ADV-05: a source file over Telegram's upload limit is refused at enqueue,
before any download. The limit comes from the account's own premium flag."""
from __future__ import annotations

from types import SimpleNamespace

from teledrive import database as db
from teledrive.channel_copy import ChannelCopyService

from .test_channel_copy import _FakeAio, _Message

GB = 1024 ** 3
DEST = 5615924620


class _Client:
    def __init__(self, messages, premium=False, fail=False):
        self._messages = messages
        self.premium = premium
        self.fail = fail

    async def iter_channel_documents(self, chat, limit=None):
        for m in self._messages:
            yield m

    async def is_premium(self):
        if self.fail:
            raise RuntimeError("lookup failed")
        return self.premium


def _run(monkeypatch, client):
    qm = SimpleNamespace(bulk_enqueue=lambda items: [db.upsert_item(i) for i in items], pause=lambda: {}, resume=lambda: {}, stop=lambda: {})
    ctx = SimpleNamespace(aio=_FakeAio(), telegram_auth=SimpleNamespace(authorized=True, client=client),
                          drive_client=None, queue_manager=qm)
    service = ChannelCopyService(ctx)
    ref = SimpleNamespace(chat_id=DEST, title="d", can_post=True, as_dict=lambda: {"chat_id": DEST})
    monkeypatch.setattr(service, "_resolve_ref", lambda value: ref)
    service.enqueue("src", "dst")
    return {int(r.message_id): r for r in db.items_for_destination(DEST)}


def _msgs():
    return [_Message(1, 100, "small.mp4"), _Message(2, int(2.5 * GB), "big.mkv"), _Message(3, int(4.5 * GB), "huge.mkv")]


def test_non_premium_refuses_over_2gb_without_download(monkeypatch):
    rows = _run(monkeypatch, _Client(_msgs(), premium=False))
    assert rows[1].state == "Pending"
    assert rows[2].state == "Failed" and rows[2].last_error_code == "err.too_large"
    assert rows[3].state == "Failed"
    assert "2" in rows[2].last_error_msg and "GB" in rows[2].last_error_msg


def test_premium_allows_up_to_4gb(monkeypatch):
    rows = _run(monkeypatch, _Client(_msgs(), premium=True))
    assert rows[2].state == "Pending"
    assert rows[3].state == "Failed" and rows[3].last_error_code == "err.too_large"


def test_exact_limit_is_allowed(monkeypatch):
    rows = _run(monkeypatch, _Client([_Message(1, 2 * GB, "edge.mp4")], premium=False))
    assert rows[1].state == "Pending"


def test_failed_premium_lookup_never_blocks_a_file(monkeypatch):
    rows = _run(monkeypatch, _Client(_msgs(), fail=True))
    assert all(r.state == "Pending" for r in rows.values())
