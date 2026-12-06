"""F-16: an unknown size must not make a file count as a duplicate."""

from __future__ import annotations

from teledrive.duplicate_detector import check


class _Drive:
    def __init__(self, size):
        self._size = size

    def find_by_source_key(self, key):
        return {"id": "drive-1", "size": self._size}


def test_unknown_size_on_the_drive_side_is_not_a_duplicate():
    report = check(_Drive(0), "source-key", 123)
    assert report.is_duplicate is False


def test_unknown_size_on_the_source_side_is_not_a_duplicate():
    report = check(_Drive(123), "source-key", 0)
    assert report.is_duplicate is False


def test_matching_known_size_is_still_a_duplicate():
    report = check(_Drive(123), "source-key", 123)
    assert report.is_duplicate is True
    assert report.drive_file_id == "drive-1"
