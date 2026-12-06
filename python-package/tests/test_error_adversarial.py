"""Failure modes of a long unattended copy: rate limits, dead peers, full disk, drops."""
from __future__ import annotations

import asyncio
import errno

import pytest

from teledrive import retry_policy
from teledrive.error_handler import classify
from teledrive.retry_policy import should_retry

telethon_errors = pytest.importorskip("telethon.errors")


def _rpc(cls, **kw):
    try:
        return cls(request=None, **kw)
    except TypeError:
        return cls(None, **kw)


def test_a_long_flood_wait_is_waited_out_not_cut_short(monkeypatch):
    """ADV-02: a 1 hour FloodWait used to sleep 180 s and burn an attempt, so
    five tries failed the row after about 15 minutes instead of waiting."""
    err = classify(_rpc(telethon_errors.FloodWaitError, capture=3600))
    slept = []

    async def fake_sleep(seconds):
        slept.append(seconds)

    monkeypatch.setattr(retry_policy.asyncio, "sleep", fake_sleep)
    asyncio.run(retry_policy.sleep_for_error(err, 1))
    assert slept and slept[0] >= 3600


def test_flood_wait_does_not_consume_the_normal_retry_budget():
    err = classify(_rpc(telethon_errors.FloodWaitError, capture=60))
    assert should_retry(err, 5) is True


def test_slow_mode_is_waited_not_hammered():
    slow = classify(_rpc(telethon_errors.SlowModeWaitError, capture=45))
    assert slow.suggested_action.startswith("wait_")


def test_a_peer_flood_is_not_a_timed_wait():
    """ADV-02 follow-up: PeerFloodError is the account spam limit, not a
    FloodWait. Sleeping and retrying the same send makes the limit worse and it
    can last hours, so the row must stop and surface it."""
    err = classify(_rpc(telethon_errors.PeerFloodError))
    assert err.code == "TG_PEER_FLOOD"
    assert err.code != "TG_FLOOD_WAIT"
    assert err.retryable is False
    assert err.is_transient is False
    assert not err.suggested_action.startswith("wait_")


def test_a_peer_flood_ends_the_row_instead_of_retrying():
    """The transfer loop fails the row the moment should_retry says no."""
    err = classify(_rpc(telethon_errors.PeerFloodError))
    assert [should_retry(err, n) for n in range(1, 6)] == [False] * 5


def test_a_real_flood_wait_is_still_waited_in_full():
    """The guard on the fix: a genuine FloodWait keeps its full wait."""
    err = classify(_rpc(telethon_errors.FloodWaitError, capture=900))
    assert err.code == "TG_FLOOD_WAIT"
    assert err.suggested_action == "wait_900s"
    assert should_retry(err, 5) is True


@pytest.mark.parametrize(
    "exc",
    [
        _rpc(telethon_errors.ChannelPrivateError),
        _rpc(telethon_errors.UserDeactivatedError),
        OSError(errno.ENOSPC, "No space left on device"),
    ],
)
def test_errors_that_cannot_heal_are_not_retried_five_times(exc):
    """ADV-03: these used to be UNKNOWN and retried with backoff for minutes."""
    err = classify(exc)
    assert err.retryable is False
    assert should_retry(err, 1) is False


@pytest.mark.parametrize("exc", [ConnectionResetError("x"), BrokenPipeError("x"), TimeoutError("x")])
def test_network_drops_are_transient_whatever_their_text(exc):
    err = classify(exc)
    assert err.is_transient and err.retryable
    assert should_retry(err, 1) is True
