"""Hostile and awkward file names: every one must become a safe name that the
filesystem accepts (Linux limit: 255 bytes per name, Colab adds a .part suffix)."""
from __future__ import annotations

import tempfile
from pathlib import Path

import pytest

from teledrive.utils import sanitize_filename

AWKWARD = [
    "../../etc/passwd",
    "a\x00b.mp4",
    "あ" * 130 + ".mp4",  # 3-byte characters: 120 chars used to be 360 bytes
    "😀" * 100 + ".mp4",  # 4-byte characters
    "ع" * 200 + ".pdf",
    "x" * 300 + ".mp4",
    "\u202eexe.4pm",  # right-to-left override shows "mp4.exe"
    "lecture\u202d.mp4",
    "..",
    "   ",
]


@pytest.mark.parametrize("raw", AWKWARD)
def test_sanitized_name_is_accepted_by_the_filesystem(raw):
    name = sanitize_filename(raw)
    assert name and "/" not in name and "\x00" not in name and name not in (".", "..")
    assert len((name + ".part").encode("utf-8")) <= 255
    with tempfile.TemporaryDirectory() as folder:
        path = Path(folder) / (name + ".part")
        path.write_bytes(b"x")  # the real check: the OS must accept it
        assert path.exists()


def test_bidi_override_characters_are_removed():
    name = sanitize_filename("\u202eexe.4pm")
    assert not any(ch in name for ch in "\u202a\u202b\u202c\u202d\u202e\u2066\u2067\u2068\u2069")


def test_long_name_keeps_its_extension_when_cut_by_bytes():
    name = sanitize_filename("あ" * 130 + ".mp4")
    assert name.endswith(".mp4")


def test_arabic_and_normal_names_are_unchanged():
    assert sanitize_filename("محاضرة ١.mp4") == "محاضرة ١.mp4"
    assert sanitize_filename("IMMUNOLOGY 2.mp4") == "IMMUNOLOGY 2.mp4"
