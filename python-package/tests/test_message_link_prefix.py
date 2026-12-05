"""F-17: only a -100 supergroup or channel id carries the 100 marker to strip."""

from __future__ import annotations

from teledrive.channel_index import message_link


def test_supergroup_id_drops_the_marker():
    assert message_link(-1001234567890, 5) == "https://t.me/c/1234567890/5"


def test_positive_id_that_starts_with_100_keeps_every_digit():
    assert message_link(1000123456, 5) == "https://t.me/c/1000123456/5"


def test_basic_group_id_keeps_its_digits():
    assert message_link(-12345, 5) == "https://t.me/c/12345/5"
