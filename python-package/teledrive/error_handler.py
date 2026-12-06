"""Central error taxonomy per Constitution D6."""
from __future__ import annotations

from dataclasses import dataclass
from typing import Any


@dataclass
class ClassifiedError:
    code: str
    category: str  # transient | permanent | reauth
    user_message_key: str
    is_transient: bool
    retryable: bool
    suggested_action: str
    raw: str = ""

    def to_dict(self) -> dict[str, Any]:
        return {
            "code": self.code,
            "category": self.category,
            "user_message_key": self.user_message_key,
            "is_transient": self.is_transient,
            "retryable": self.retryable,
            "suggested_action": self.suggested_action,
        }


TRANSIENT_MARKERS = (
    "timeout", "timed out", "temporarily", "reset by peer", "connection aborted",
    "connection reset", "connection error", "eof", "ssl", "broken pipe",
    "429", "500", "502", "503", "504", "floodwait", "flood wait",
    # Telethon's own wording when a saturated MTProto socket drops a GetFile
    # request. Retrying with backoff is correct; the old UNKNOWN default made
    # this look identical to a real protocol error. "serverresent" is the
    # DOC M45-T01 literal marker for Telethon server-side resend wording.
    "request was unsuccessful", "internal server error", "server error",
    "serverresent",
    "readonly database", "database is locked", "disk i/o error",
)

PERMANENT_MARKERS = (
    "invalid link", "not found", "no access", "no permission", "forbidden",
    "insufficient storage", "quota exceeded", "invalid credential", "no media",
    "unsupported", "too large",
    # Telegram rejects a GetFile range that crosses a 1 MiB window with
    # LimitInvalidError("An invalid limit was provided"). Retrying the exact
    # same range forever cannot help; the offset alignment has to change.
    "invalid limit",
    # A row whose local file vanished is not a transport failure; retrying the
    # download five times only hides the real state.
    "downloaded file missing",
    # A dead or unreachable peer or a full disk does not heal by retrying the
    # same call five times; fail the row loudly so the operator sees why.
    "channelprivateerror", "channelinvaliderror", "userdeactivated",
    "chatadminrequired", "no space left on device",
)

REAUTH_MARKERS = (
    "unauthorized", "invalid_grant", "authuserrequired", "session expired",
    "expired token", "revoked", "authkey", "auth key",
)


def classify(exc: BaseException) -> ClassifiedError:
    text = f"{type(exc).__name__}: {exc}".lower()

    # PeerFloodError is Telegram's account-level spam limit ("you can only send
    # messages to mutual contacts"). It is not a timed wait: the wait it implies
    # is hours, and every extra send makes the limit worse. Stop the row so the
    # operator sees it instead of sleeping and hammering the same account.
    if "peerflood" in text:
        return ClassifiedError(
            code="TG_PEER_FLOOD",
            category="permanent",
            user_message_key="err.permanent",
            is_transient=False,
            retryable=False,
            suggested_action="stop_and_check_account_limit",
            raw=str(exc),
        )

    # Telethon FloodWait — respect the wait seconds if attached.
    if (
        "floodwait" in text
        or "flood wait" in text
        or "slowmodewait" in text
    ):
        seconds = getattr(exc, "seconds", None)
        return ClassifiedError(
            code="TG_FLOOD_WAIT",
            category="transient",
            user_message_key="err.floodwait",
            is_transient=True,
            retryable=True,
            suggested_action=f"wait_{int(seconds) if seconds else 30}s",
            raw=str(exc),
        )

    # A cold entity cache is not a permission problem: the next attempt warms
    # the dialogs and resolves. Bounded by the normal retry limit.
    if "privatechannelunresolvederror" in text:
        return ClassifiedError(
            code="TG_ENTITY_UNRESOLVED",
            category="transient",
            user_message_key="err.private_channel_unresolved",
            is_transient=True,
            retryable=True,
            suggested_action="retry_after_dialog_warm",
            raw=str(exc),
        )

    for m in REAUTH_MARKERS:
        if m in text:
            return ClassifiedError(
                code="AUTH_REQUIRED",
                category="reauth",
                user_message_key="err.reauth",
                is_transient=False,
                retryable=False,
                suggested_action="login_again",
                raw=str(exc),
            )

    for m in PERMANENT_MARKERS:
        if m in text:
            return ClassifiedError(
                code="PERMANENT",
                category="permanent",
                user_message_key="err.permanent",
                is_transient=False,
                retryable=False,
                suggested_action="fix_input_or_permissions",
                raw=str(exc),
            )

    for m in TRANSIENT_MARKERS:
        if m in text:
            return ClassifiedError(
                code="TRANSIENT",
                category="transient",
                user_message_key="err.transient",
                is_transient=True,
                retryable=True,
                suggested_action="auto_retry",
                raw=str(exc),
            )

    # Default: treat as transient once, then it'll drop out via retry cap.
    return ClassifiedError(
        code="UNKNOWN",
        category="transient",
        user_message_key="err.unknown",
        is_transient=True,
        retryable=True,
        suggested_action="auto_retry",
        raw=str(exc),
    )
