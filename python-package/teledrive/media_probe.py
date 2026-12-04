"""Local media probing for the Telegram-channel destination.

The source channels carry documents with only a file-name attribute, so a file
re-sent with the source attributes lands as a generic document. A playable video
needs a real ``DocumentAttributeVideo`` built from the file itself, which means
probing the downloaded bytes with ``ffprobe`` before the send.

This module is deliberately small and import-light: the parsing is pure and the
subprocess call is the only I/O, so both halves are unit-testable without
Telegram, ffmpeg or a network.
"""
from __future__ import annotations

import json
import math
import shutil
import subprocess
from dataclasses import dataclass
from pathlib import Path
from typing import Any

from .logging_config import get_logger

_log = get_logger("teledrive.probe")

#: Every upload is sent as MP4 video; the container is what the destination
#: plays, and the copy path never re-encodes (the bytes are moved as-is).
VIDEO_MIME = "video/mp4"

#: Extensions we will never guess a video for when ffprobe is unavailable.
DOCUMENT_EXTENSIONS = frozenset(
    {
        "pdf", "doc", "docx", "ppt", "pptx", "xls", "xlsx", "txt", "rtf",
        "zip", "rar", "7z", "epub", "apk", "exe", "dmg", "iso", "csv", "json",
        "srt", "vtt", "png", "jpg", "jpeg", "gif", "webp", "heic",
    }
)

#: Extensions treated as video when ffprobe cannot answer at all.
VIDEO_EXTENSIONS = frozenset(
    {"mp4", "mkv", "avi", "mov", "webm", "flv", "wmv", "m4v", "mpg", "mpeg", "ts", "3gp"}
)

PROBE_TIMEOUT_SECONDS = 60


@dataclass(frozen=True)
class MediaProbe:
    """What the sender needs to know about one local file."""

    kind: str = "document"  # "video" | "document"
    duration: int = 0
    width: int = 0
    height: int = 0
    has_video: bool = False
    probed: bool = False

    @property
    def is_video(self) -> bool:
        return self.kind == "video"

    def as_dict(self) -> dict[str, Any]:
        return {
            "kind": self.kind,
            "duration": self.duration,
            "width": self.width,
            "height": self.height,
            "has_video": self.has_video,
            "probed": self.probed,
        }


def _as_int(value: Any, default: int = 0) -> int:
    try:
        if value is None or value == "":
            return default
        if isinstance(value, str) and value.strip().upper() in {"N/A", "UNKNOWN"}:
            return default
        return int(float(value))
    except (TypeError, ValueError):
        return default


def _as_seconds(value: Any, default: float = 0.0) -> float:
    """ffprobe reports durations as strings like ``1843.62``.

    Parsing them as int first would silently truncate, and a 1843.62 s lecture
    would be reported as 1843 s. Round up to whole seconds when building the
    Telegram attribute.
    """
    try:
        if value is None or value == "":
            return default
        if isinstance(value, str) and value.strip().upper() in {"N/A", "UNKNOWN"}:
            return default
        return float(value)
    except (TypeError, ValueError):
        return default


def parse_ffprobe_json(payload: Any) -> MediaProbe:
    """Turn ``ffprobe -print_format json`` output into a :class:`MediaProbe`.

    Only the first video stream decides the shape, because that is what a player
    renders. Duration falls back to the container's ``format.duration`` when the
    stream does not report one, and is rounded up to whole seconds with a floor
    of 1: Telegram rejects a zero-duration video attribute for real files.
    """
    if not isinstance(payload, dict):
        return MediaProbe()
    streams = payload.get("streams")
    if not isinstance(streams, list):
        streams = []
    video_stream = None
    for stream in streams:
        if isinstance(stream, dict) and stream.get("codec_type") == "video":
            video_stream = stream
            break
    if video_stream is None:
        return MediaProbe(kind="document", probed=True)

    duration_seconds = _as_seconds(video_stream.get("duration"), 0.0)
    if duration_seconds <= 0:
        container = payload.get("format")
        if isinstance(container, dict):
            duration_seconds = _as_seconds(container.get("duration"), 0.0)
    width = _as_int(video_stream.get("width"), 0)
    height = _as_int(video_stream.get("height"), 0)
    if width <= 0 or height <= 0:
        # A video stream without dimensions cannot produce a valid attribute;
        # send it as a document rather than a broken "video".
        return MediaProbe(kind="document", probed=True)
    return MediaProbe(
        kind="video",
        duration=max(1, int(math.ceil(duration_seconds))) if duration_seconds else 1,
        width=width,
        height=height,
        has_video=True,
        probed=True,
    )


def probe_from_extension(name: str) -> MediaProbe:
    """Best-effort answer used only when ffprobe cannot run at all.

    A known video extension keeps the file sendable as a video (duration 1, no
    dimensions means the sender must fall back to a document), everything else
    is a document. Nothing here claims a successful probe.
    """
    suffix = str(name or "").rsplit(".", 1)[-1].lower() if "." in str(name or "") else ""
    if suffix in VIDEO_EXTENSIONS and suffix not in DOCUMENT_EXTENSIONS:
        return MediaProbe(kind="video", duration=1, width=0, height=0, has_video=True)
    return MediaProbe(kind="document")


def ffprobe_path() -> str | None:
    return shutil.which("ffprobe")


def probe_media(path: str | Path) -> MediaProbe:
    """Probe one local file. Never raises; a failure degrades to a document."""
    target = Path(path)
    binary = ffprobe_path()
    if binary is None:
        _log.warning("ffprobe not available; falling back to extension for %s", target.name)
        return probe_from_extension(target.name)
    command = [
        binary,
        "-v", "error",
        "-print_format", "json",
        "-show_format",
        "-show_streams",
        str(target),
    ]
    try:
        completed = subprocess.run(  # noqa: S603 - fixed argv, no shell
            command,
            capture_output=True,
            text=True,
            timeout=PROBE_TIMEOUT_SECONDS,
            check=False,
        )
    except (OSError, subprocess.SubprocessError) as exc:
        _log.warning("ffprobe failed for %s: %s", target.name, type(exc).__name__)
        return probe_from_extension(target.name)
    if completed.returncode != 0:
        _log.warning(
            "ffprobe exit=%s for %s", completed.returncode, target.name
        )
        return probe_from_extension(target.name)
    try:
        payload = json.loads(completed.stdout or "{}")
    except ValueError:
        return probe_from_extension(target.name)
    return parse_ffprobe_json(payload)
