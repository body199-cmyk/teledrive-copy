"""An index refresh where the account may not delete the old index messages.

On a channel where the account is an admin but not the creator, deleting
messages can be refused. The refresh used to log a warning and then forget the
old ids, so every refresh left one more index in the channel and nothing ever
tried to remove them again. The old ids must stay on record and be retried.
"""
from __future__ import annotations

from types import SimpleNamespace

import asyncio

from teledrive import database as db
from teledrive.channel_copy import ChannelCopyService, index_state

from .test_channel_copy import _row
from .test_index_refresh_worker import DEST, _IndexClient, _worker_service


class _Refusing(_IndexClient):
    def __init__(self) -> None:
        super().__init__()
        self.allow = False
        self.deleted: list[int] = []

    async def delete_channel_messages(self, chat, ids):
        if not self.allow:
            raise PermissionError("not allowed to delete these messages")
        self.deleted.extend(ids)


def _service(client):
    runtime = SimpleNamespace(
        run=lambda coro, timeout=None: asyncio.run(coro),
        on_loop_thread=lambda: False,
    )
    return _worker_service(client, runtime)


def test_refused_delete_keeps_the_old_index_ids_for_a_retry():
    db.upsert_item(_row(1, 1, state="Uploaded", dest_message_id=501, name="lecture 1.mp4"))
    client = _Refusing()
    service = _service(client)

    first = service.refresh_index(DEST)
    first_ids = set(first["pinned_ids"]) | set(first["bottom_ids"])
    second = service.refresh_index(DEST)

    assert second["undeleted_ids"], "a refused delete was swallowed without a trace"
    assert first_ids <= set(second["undeleted_ids"])
    remembered = set(index_state(DEST)["bottom_ids"]) | set(index_state(DEST)["pinned_ids"])
    assert first_ids <= remembered, "the old index ids were forgotten, so nobody retries the delete"

    client.allow = True
    third = service.refresh_index(DEST)
    assert first_ids <= set(client.deleted), "the retry never deleted the old index"
    assert third["undeleted_ids"] == []
