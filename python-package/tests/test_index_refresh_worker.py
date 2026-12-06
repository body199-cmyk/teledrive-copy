"""The index refresh must work from the thread that actually triggers it.

In the running app every copy runs as a coroutine on the one shared event loop
(`ctx.aio.submit(manager.run())`), so `record_success` and the index refresh
execute ON the loop thread. The refresh used to call `ctx.aio.run(...)` from
there, which raises AsyncRuntimeError by design, the failure was swallowed, and
the index silently never refreshed during a real run (the live archive job at
5:26 AM is the evidence: "index refresh failed" with AsyncRuntimeError and 0
entries published).
"""
from __future__ import annotations

import asyncio
from types import SimpleNamespace

from teledrive import database as db
from teledrive.async_runtime import AsyncRuntime
from teledrive.channel_copy import ChannelCopyService, index_state, save_index_state

from .test_channel_copy import _row

DEST = 5615924620


class _IndexClient:
    """A destination channel that really keeps the messages it is sent."""

    def __init__(self) -> None:
        self.next_id = 500
        self.texts: list[str] = []
        self.text_ids: list[int] = []

    async def channel_info(self, chat):
        return {"chat_id": int(chat), "title": "Dr ta7", "username": "drta7", "can_post": True}

    async def send_channel_text(self, chat, text, reply_to=None):
        self.next_id += 1
        self.texts.append(text)
        self.text_ids.append(self.next_id)
        return SimpleNamespace(id=self.next_id, text=text)

    async def pin_channel_message(self, chat, message_id):
        return None

    async def delete_channel_messages(self, chat, ids):
        return None

    async def get_message(self, chat, message_id):
        if message_id in self.text_ids:
            return SimpleNamespace(id=message_id, message="index")
        return None


def _worker_service(client, runtime):
    queue_manager = SimpleNamespace(
        bulk_enqueue=lambda items: list(items), pause=lambda: {}, stop=lambda: {}, resume=lambda: {}
    )
    ctx = SimpleNamespace(
        aio=runtime,
        telegram_auth=SimpleNamespace(authorized=True, client=client),
        drive_client=None,
        queue_manager=queue_manager,
    )
    queue_manager.ctx = ctx
    return ChannelCopyService(ctx)


def _seed_stale_index() -> None:
    """One copied lecture, and an index state old enough to be due again."""
    db.upsert_item(_row(1, 1, state="Uploaded", dest_message_id=501, name="lecture 1.mp4"))
    save_index_state(DEST, [], [], built_count=0)
    with db.cursor() as cursor:
        cursor.execute(
            "UPDATE channel_copy_index SET built_at = ? WHERE destination_chat_id = ?",
            ("2020-01-01T00:00:00+00:00", DEST),
        )


async def _worker_sync_record(service, item):
    """Exactly what the copy worker does today: a sync call from the loop."""
    service.record_success(item, {"message_id": 501})
    await asyncio.sleep(0.2)  # let anything scheduled on this loop run


async def _worker_await_record(service, item):
    """The worker's awaited form: the refresh is finished when this returns."""
    await service.record_success_async(item, {"message_id": 501})


def test_the_index_publishes_when_the_worker_refreshes_from_the_loop():
    runtime = AsyncRuntime().start()
    try:
        client = _IndexClient()
        service = _worker_service(client, runtime)
        _seed_stale_index()
        item = db.get_item(_row(1, 1).id)
        runtime.run(_worker_sync_record(service, item))
    finally:
        runtime.stop()

    state = index_state(DEST)
    assert client.texts, "the index was never published from the worker thread"
    assert state["built_count"] == 1
    assert state["bottom_ids"], "the published index ids were not recorded"


def test_the_awaited_worker_refresh_publishes_and_reads_back_before_it_returns():
    runtime = AsyncRuntime().start()
    try:
        client = _IndexClient()
        service = _worker_service(client, runtime)
        _seed_stale_index()
        item = db.get_item(_row(1, 1).id)
        runtime.run(_worker_await_record(service, item))
        state = index_state(DEST)
        assert client.texts
        published = set(state["pinned_ids"]) | set(state["bottom_ids"])
        assert published == set(client.text_ids), "the recorded ids are not what the channel got"
        # Read-back: every id the state claims is a message the channel really has.
        for message_id in state["bottom_ids"] + state["pinned_ids"]:
            assert runtime.run(client.get_message(DEST, message_id)) is not None
    finally:
        runtime.stop()


def test_a_refresh_from_the_main_thread_still_works():
    runtime = AsyncRuntime().start()
    try:
        client = _IndexClient()
        service = _worker_service(client, runtime)
        _seed_stale_index()
        result = service.refresh_index(DEST)  # main/UI thread, blocking form
        assert result["entries"] == 1
        assert client.texts
        assert index_state(DEST)["built_count"] == 1
    finally:
        runtime.stop()
