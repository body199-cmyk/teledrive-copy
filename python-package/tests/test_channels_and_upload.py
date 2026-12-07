"""Saved channels and the one-file upload, the two things the panel adds.

A channel is added once and reused by both the copy panel and the upload
panel, so the list has to survive restarts, deduplicate on re-add, and never
lose the rest of the list when one entry is removed. The upload posts exactly
one local file: a video as a playable video, anything else as a document,
and a missing file is an error the caller sees rather than a silent no-op.
"""
from __future__ import annotations

import asyncio
from pathlib import Path
from types import SimpleNamespace

import pytest

from teledrive import channels
from teledrive.channel_copy import ChannelRef
from teledrive.errors import TeleDriveError


# ---- the list -------------------------------------------------------------


def test_channel_add_resolves_and_saves_the_channel(ctx, monkeypatch):
    saved = {"id": -1001234567890, "title": "قناة تجريبية", "can_post": True}
    seen: list = []

    def fake_save(source="", note=""):
        seen.append((source, note))
        return saved

    monkeypatch.setattr(ctx.channel_copy, "save_channel", fake_save)
    monkeypatch.setattr(ctx.channel_copy, "list_channels", lambda: [saved])
    result = ctx.handlers.h_channel_add("https://t.me/test_ch", "دكتور طه")
    assert seen == [("https://t.me/test_ch", "دكتور طه")]
    assert result["added"] == saved
    assert result["channels"] == [saved]


def test_channel_list_returns_what_was_saved(ctx):
    channels.add({"id": -1001111111111, "title": "One", "can_post": True})
    channels.add({"id": -1002222222222, "title": "Two", "can_post": False})
    saved = channels.list_saved()
    assert [c["id"] for c in saved] == [-1002222222222, -1001111111111]
    assert saved[0]["title"] == "Two"


def test_adding_the_same_channel_twice_updates_it_instead_of_duplicating(ctx):
    channels.add({"id": -1001111111111, "title": "Old name"}, note="first")
    channels.add({"id": -1001111111111, "title": "New name"}, note="second")
    saved = channels.list_saved()
    assert len(saved) == 1
    assert saved[0]["title"] == "New name"
    assert saved[0]["note"] == "second"


def test_channel_remove_forgets_only_that_channel(ctx):
    channels.add({"id": -1001111111111, "title": "Keep"})
    channels.add({"id": -1002222222222, "title": "Drop"})
    result = channels.remove(-1002222222222)
    assert result["removed"] is True
    assert [c["id"] for c in channels.list_saved()] == [-1001111111111]
    assert channels.remove(-1002222222222) == {"removed": False, "reason": "not-found"}


def test_a_note_is_trimmed_and_cannot_grow_without_limit(ctx):
    entry = channels.add({"id": -1001111111111, "title": "x"}, note="  a " * 200)
    assert len(entry["note"]) <= channels.MAX_NOTE_CHARS


# ---- the upload -----------------------------------------------------------


class FakeClient:
    def __init__(self):
        self.calls: list = []

    async def send_channel_video(self, chat, path, filename, probe, caption=None, **kw):
        self.calls.append(("video", chat, filename, caption))
        return SimpleNamespace(id=777)

    async def send_channel_document(self, chat, path, filename, caption=None, **kw):
        self.calls.append(("document", chat, filename, caption))
        return SimpleNamespace(id=888)


def _wire_upload(ctx, monkeypatch, *, is_video: bool):
    client = FakeClient()
    monkeypatch.setattr(
        ctx.channel_copy,
        "_resolve_ref",
        lambda target: ChannelRef(
            chat_id=-1001234567890, title="قناة الوجهة", username="dest", can_post=True
        ),
    )
    monkeypatch.setattr(ctx.channel_copy, "_telegram", lambda: client)
    monkeypatch.setattr(
        "teledrive.channel_copy.probe_media",
        lambda path: SimpleNamespace(
            is_video=is_video,
            width=1920 if is_video else 0,
            height=1080 if is_video else 0,
        ),
    )
    monkeypatch.setattr(ctx.aio, "run", lambda coro: asyncio.run(coro), raising=False)
    return client


def test_channel_upload_sends_a_video_as_a_video(ctx, monkeypatch, tmp_path):
    client = _wire_upload(ctx, monkeypatch, is_video=True)
    media = tmp_path / "lecture.mp4"
    media.write_bytes(b"not really a video, the probe is stubbed")
    result = ctx.channel_copy.upload_file("-1001234567890", str(media), caption="محاضرة 1")
    assert client.calls == [("video", -1001234567890, "lecture.mp4", "محاضرة 1")]
    assert result["sent"] is True
    assert result["kind"] == "video"
    assert result["message_id"] == 777
    assert result["title"] == "قناة الوجهة"


def test_channel_upload_sends_anything_else_as_a_document(ctx, monkeypatch, tmp_path):
    client = _wire_upload(ctx, monkeypatch, is_video=False)
    media = tmp_path / "notes.pdf"
    media.write_bytes(b"%PDF-1.4")
    result = ctx.channel_copy.upload_file("-1001234567890", str(media))
    assert client.calls == [("document", -1001234567890, "notes.pdf", None)]
    assert result["kind"] == "document"
    assert result["message_id"] == 888


def test_channel_upload_refuses_a_file_that_is_not_there(ctx, monkeypatch, tmp_path):
    _wire_upload(ctx, monkeypatch, is_video=False)
    with pytest.raises(TeleDriveError):
        ctx.channel_copy.upload_file("-1001234567890", str(tmp_path / "missing.mp4"))


def test_the_upload_uses_the_saved_channel_by_id(ctx, monkeypatch, tmp_path):
    """A saved channel is enough: the panel passes its id, not a fresh link."""
    client = _wire_upload(ctx, monkeypatch, is_video=False)
    channels.add({"id": -1001234567890, "title": "قناة الوجهة"})
    media = tmp_path / "file.txt"
    media.write_bytes(b"hello")
    ctx.channel_copy.upload_file(str(channels.list_saved()[0]["id"]), str(media))
    assert client.calls[0][1] == -1001234567890


# ---- the dashboard surface ------------------------------------------------


def _dashboard_client(ctx):
    pytest.importorskip("fastapi")
    pytest.importorskip("httpx")
    from fastapi.testclient import TestClient

    from teledrive.web_dashboard import create_web_app

    app = create_web_app(ctx)
    client = TestClient(app)
    client.headers.update({"Authorization": f"Bearer {ctx.remote_control_token}"})
    return client


def test_the_page_carries_the_channel_panel_and_a_file_picker(ctx):
    from teledrive.web_dashboard import HTML_PAGE

    for marker in (
        'id="channelSource"',
        'id="btnChannelAdd"',
        'id="channelBody"',
        'id="uploadDestination"',
        'id="uploadFile"',
        'id="btnChannelUpload"',
        "api/channel-upload",
    ):
        assert marker in HTML_PAGE, marker


def test_the_dashboard_lists_saved_channels(ctx):
    channels.add({"id": -1001234567890, "title": "قناة الوجهة", "can_post": True})
    client = _dashboard_client(ctx)
    response = client.post("/api/channels", json={"op": "list"})
    assert response.status_code == 200
    body = response.json()
    assert body["ok"] is True
    assert [c["id"] for c in body["channels"]] == [-1001234567890]


def test_the_dashboard_adds_and_removes_a_channel(ctx, monkeypatch):
    saved = {"id": -1001234567890, "title": "قناة الوجهة", "can_post": True}
    seen: list = []

    def fake_add(source="", note=""):
        seen.append(("add", source, note))
        return {"added": saved, "channels": [saved]}

    def fake_remove(chat_id=""):
        seen.append(("remove", chat_id))
        return {"result": {"removed": True, "id": int(chat_id)}, "channels": []}

    monkeypatch.setattr(ctx.handlers, "h_channel_add", fake_add)
    monkeypatch.setattr(ctx.handlers, "h_channel_remove", fake_remove)
    client = _dashboard_client(ctx)

    added = client.post(
        "/api/channels",
        json={"op": "add", "source": "https://t.me/test_ch", "note": "دكتور طه"},
    )
    assert added.status_code == 200
    assert added.json()["added"] == saved
    assert seen[0] == ("add", "https://t.me/test_ch", "دكتور طه")

    removed = client.post("/api/channels", json={"op": "remove", "chat_id": "-1001234567890"})
    assert removed.status_code == 200
    assert removed.json()["result"]["removed"] is True
    assert seen[1] == ("remove", "-1001234567890")


def test_a_failed_channel_action_reports_the_reason_instead_of_a_500(ctx, monkeypatch):
    def explode(source="", note=""):
        raise TeleDriveError("الرابط غير صالح", "err.bad_link")

    monkeypatch.setattr(ctx.handlers, "h_channel_add", explode)
    client = _dashboard_client(ctx)
    response = client.post("/api/channels", json={"op": "add", "source": "خربان"})
    assert response.status_code == 400
    assert response.json()["ok"] is False
    assert "الرابط غير صالح" in response.json()["message"]


def test_the_dashboard_upload_writes_the_file_then_posts_it(ctx, monkeypatch, tmp_path):
    from teledrive import web_dashboard

    monkeypatch.setattr(web_dashboard.tempfile, "gettempdir", lambda: str(tmp_path))
    seen: dict = {}

    def fake_upload(destination="", path="", caption=""):
        landed = Path(path)
        seen["destination"] = destination
        seen["caption"] = caption
        seen["name"] = landed.name
        seen["bytes"] = landed.read_bytes()
        return {
            "result": {
                "sent": True,
                "chat_id": int(destination),
                "title": "قناة الوجهة",
                "name": landed.name,
                "kind": "video",
                "message_id": 777,
            }
        }

    monkeypatch.setattr(ctx.handlers, "h_channel_upload", fake_upload)
    client = _dashboard_client(ctx)
    response = client.post(
        "/api/channel-upload?destination=-1001234567890&caption=%D9%85%D8%AD%D8%A7%D8%B6%D8%B1%D8%A9&filename=lecture.mp4",
        content=b"pretend this is a video",
        headers={"Content-Type": "application/octet-stream"},
    )
    assert response.status_code == 200, response.text
    body = response.json()
    assert body["ok"] is True
    assert body["bytes"] == len(b"pretend this is a video")
    assert seen["destination"] == "-1001234567890"
    assert seen["caption"] == "محاضرة"
    assert seen["name"] == "lecture.mp4"
    assert seen["bytes"] == b"pretend this is a video"
    assert body["result"]["message_id"] == 777


def test_two_uploads_with_the_same_name_never_overwrite_each_other(ctx, monkeypatch, tmp_path):
    from teledrive import web_dashboard

    monkeypatch.setattr(web_dashboard.tempfile, "gettempdir", lambda: str(tmp_path))
    kept: list = []

    def fake_upload(destination="", path="", caption=""):
        kept.append(Path(path).read_bytes())
        return {"result": {"sent": True, "message_id": len(kept)}}

    monkeypatch.setattr(ctx.handlers, "h_channel_upload", fake_upload)
    client = _dashboard_client(ctx)
    for payload in (b"first", b"second"):
        response = client.post(
            "/api/channel-upload?destination=-1001234567890&filename=clip.mp4",
            content=payload,
            headers={"Content-Type": "application/octet-stream"},
        )
        assert response.status_code == 200, response.text
    assert kept == [b"first", b"second"]


def test_an_upload_that_cannot_be_posted_keeps_the_file_and_says_why(ctx, monkeypatch, tmp_path):
    from teledrive import web_dashboard

    monkeypatch.setattr(web_dashboard.tempfile, "gettempdir", lambda: str(tmp_path))

    def refuse(destination="", path="", caption=""):
        raise TeleDriveError("القناة لا تسمح بالرفع", "err.no_post_rights")

    monkeypatch.setattr(ctx.handlers, "h_channel_upload", refuse)
    client = _dashboard_client(ctx)
    response = client.post(
        "/api/channel-upload?destination=-1001234567890&filename=clip.mp4",
        content=b"keep me",
        headers={"Content-Type": "application/octet-stream"},
    )
    assert response.status_code == 400
    assert "القناة لا تسمح بالرفع" in response.json()["message"]
    assert Path(response.json()["saved_as"]).read_bytes() == b"keep me"
