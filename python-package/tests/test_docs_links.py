"""Colab and release links in the live docs and the web app name the repo that ships the package.

F-09: the Colab and release links still pointed at the old repository while the
notebook and the update manifest use teledrive-copy. Only the live links are
checked here. Historical reports keep their original links on purpose.
"""
from __future__ import annotations

import re
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
SHIPPING_REPO = "body199-cmyk/teledrive-copy"
LIVE_FILES = [
    "README.md",
    "docs/AI_HANDOFF.md",
    "src/routes/index.tsx",
    "src/components/teleDrive/TeleDriveNext.tsx",
]
COLAB_LINK = re.compile(r"colab\.research\.google\.com/github/([\w.-]+/[\w.-]+)")
RELEASE_OR_NOTEBOOK_LINK = re.compile(r"github\.com/([\w.-]+/[\w.-]+)/(?:releases|blob/main/public)")


def test_live_colab_and_release_links_point_at_teledrive_copy():
    checked = 0
    wrong = []
    for relative in LIVE_FILES:
        text = (ROOT / relative).read_text(encoding="utf-8")
        for pattern in (COLAB_LINK, RELEASE_OR_NOTEBOOK_LINK):
            for match in pattern.finditer(text):
                checked += 1
                if match.group(1) != SHIPPING_REPO:
                    line_no = text.count("\n", 0, match.start()) + 1
                    wrong.append(f"{relative}:{line_no} -> {match.group(1)}")
    assert checked >= 10, "the link check must actually see the links"
    assert wrong == []
