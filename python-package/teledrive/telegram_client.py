"""Telethon user-account client wrapper."""
from __future__ import annotations

import asyncio
import time
from pathlib import Path
from typing import Any, Callable, Optional

from .config import (
    DOWNLOAD_REQUEST_SIZE,
    PARALLEL_DOWNLOAD_MIN_BYTES,
    PARALLEL_DOWNLOAD_STREAMS,
    PARALLEL_DOWNLOAD_WINDOW_CHUNKS,
    TELEGRAM_SESSION,
    TG_INFLIGHT_REQUESTS,
    COPY_PART_WORKERS,
)
from .logging_config import get_logger
from .telegram_request_pool import TelegramRequestPool

_log = get_logger("teledrive.telegram")

try:
    from telethon import TelegramClient
    from telethon.errors import (
        SessionPasswordNeededError,
        PhoneCodeInvalidError,
        FloodWaitError,
    )
    _TELETHON_AVAILABLE = True
except Exception:  # pragma: no cover
    TelegramClient = None  # type: ignore
    SessionPasswordNeededError = Exception  # type: ignore
    PhoneCodeInvalidError = Exception  # type: ignore
    FloodWaitError = Exception  # type: ignore
    _TELETHON_AVAILABLE = False


def crypto_backend() -> str:
    """Report which AES-IGE implementation Telethon will use.

    Telethon decrypts every MTProto media chunk. It prefers ``cryptg`` when
    installed, then the system libssl binding, and only then pure Python
    ``pyaes``. Exposing the answer in the log makes a slow transfer
    diagnosable without guessing. Never raises.
    """
    try:
        import cryptg  # noqa: F401
        return "cryptg"
    except Exception:
        pass
    try:
        from telethon.crypto import libssl

        if getattr(libssl, "decrypt_ige", None) and getattr(libssl, "encrypt_ige", None):
            return "libssl"
    except Exception:
        pass
    return "pyaes"


class TelegramService:
    #: A bounded, one-shot dialog read fills Telethon's local entity cache.
    ENTITY_CACHE_WARM_LIMIT = 200
    #: Minimum seconds between dialog warms (a retry may warm again after this).
    ENTITY_WARM_COOLDOWN = 20.0
    #: Telethon download offsets must align to this boundary.
    DOWNLOAD_ALIGN = 4096

    def __init__(self, api_id: int, api_hash: str, session_path=str(TELEGRAM_SESSION)):
        if not _TELETHON_AVAILABLE:
            raise RuntimeError("telethon is not installed")
        self.api_id = int(api_id)
        self.api_hash = api_hash
        self.session_path = session_path
        self.client: Optional[TelegramClient] = None
        self._connected = False
        self._entity_cache_warmed = False
        self._warm_lock: Optional[asyncio.Lock] = None
        self._last_warm_at = 0.0
        # The whole context shares one Telegram client. Cap outstanding media
        # requests globally even when several queue workers are active.
        # M45-T01: the cap is TG_INFLIGHT_REQUESTS (not the per-file stream
        # count). Before this, only the striped readers respected a bound and
        # every small file opened its own unbounded GetFile stream, which is
        # exactly the "Request was unsuccessful 6 time(s)" flood.
        self._download_request_slots = TelegramRequestPool(TG_INFLIGHT_REQUESTS)
        self._media_clients: list[Any] = []
        self._media_pool_lock: Optional[asyncio.Lock] = None
        self._batch_file_count = 1

    def set_batch_file_count(self, count: int) -> None:
        """Set the current queue batch size for fair striped reader allocation."""
        self._batch_file_count = max(1, int(count or 1))

    def _request_slots(self) -> TelegramRequestPool:
        """Return the context-wide adaptive GetFile request budget."""
        slots = getattr(self, "_download_request_slots", None)
        if slots is None:
            slots = TelegramRequestPool(TG_INFLIGHT_REQUESTS)
            self._download_request_slots = slots
        return slots

    async def _get_lane_client(self, lane: int) -> Any:
        """Return an independent MTProto client for ``lane`` when possible.

        M45-T03: a single TelegramClient multiplexes all GetFile requests over
        one TCP socket, which caps Colab throughput at ~1-2 MB/s. Lane 0 uses
        the primary client; lanes >= 1 use a lazily connected pool of in-memory
        MemorySession clients sharing the authorized DC auth_key (with
        ``receive_updates=False`` so neither the SQLite session file nor update
        state is touched). If the session is a test double or secondary
        connection setup fails, falls back transparently to ``self.client``.
        """
        if lane <= 0 or self.client is None:
            return self.client
        pool = getattr(self, "_media_clients", None)
        if pool is None:
            pool = []
            self._media_clients = pool
        idx = lane - 1
        if idx < len(pool) and pool[idx] is not None:
            return pool[idx]

        session = getattr(self.client, "session", None)
        auth_key = getattr(session, "auth_key", None)
        dc_id = getattr(session, "dc_id", None)
        server_address = getattr(session, "server_address", None)
        port = getattr(session, "port", None)
        if not (auth_key and getattr(auth_key, "key", None) and dc_id and server_address and port):
            return self.client
        if TelegramClient is None or not getattr(self, "api_id", None) or not getattr(self, "api_hash", None):
            return self.client

        lock = getattr(self, "_media_pool_lock", None)
        if lock is None:
            lock = asyncio.Lock()
            self._media_pool_lock = lock

        async with lock:
            if idx < len(pool) and pool[idx] is not None:
                return pool[idx]
            try:
                from telethon.sessions import MemorySession

                while len(pool) <= idx:
                    mem = MemorySession()
                    mem.set_dc(dc_id, server_address, port)
                    mem.auth_key = auth_key
                    try:
                        worker = TelegramClient(
                            mem,
                            self.api_id,
                            self.api_hash,
                            receive_updates=False,
                            request_retries=5,
                            connection_retries=5,
                            retry_delay=1,
                            flood_sleep_threshold=60,
                            auto_reconnect=True,
                        )
                    except TypeError:
                        worker = TelegramClient(mem, self.api_id, self.api_hash)
                    await worker.connect()
                    pool.append(worker)
                _log.info("connected MTProto media worker lane=%s pool_size=%s", lane, len(pool))
                return pool[idx]
            except Exception as exc:
                _log.debug("media worker lane=%s unavailable (%s); using primary client", lane, type(exc).__name__)
                return self.client

    async def _close_media_pool(self) -> None:
        pool = list(getattr(self, "_media_clients", None) or [])
        if hasattr(self, "_media_clients") and self._media_clients is not None:
            self._media_clients.clear()
        for worker in pool:
            if worker is not None:
                try:
                    await worker.disconnect()
                except Exception:
                    pass

    async def _create_one_dc_sender(self, dc: Any, auth_key: Any) -> Any:
        from telethon.network import MTProtoSender

        sender = MTProtoSender(auth_key, loggers=self.client._log)
        await sender.connect(
            self.client._connection(
                dc.ip_address,
                dc.port,
                dc.id,
                loggers=self.client._log,
                proxy=self.client._proxy,
            )
        )
        return sender

    async def _open_fast_senders(
        self, media: Any, count: int
    ) -> Optional[tuple[Any, list[Any], int]]:
        """Open ``count`` dedicated MTProtoSender TCP sockets to the file's DC.

        M45-T04 (FastTelethon direct-DC engine): ``iter_download`` shares a
        single ``MTProtoSender`` across all streams (``self.client._sender`` on
        the home DC or ``self.client._borrowed_senders[dc_id]`` on a foreign
        DC). Opening ``count`` independent ``MTProtoSender`` connections
        directly to ``dc_id`` (exporting/importing authorization once when
        ``dc_id != session.dc_id``) multiplies TCP throughput by ``count``.
        Returns ``(location, senders, dc_id)`` or ``None`` on test doubles /
        fallback.
        """
        if not _TELETHON_AVAILABLE or self.client is None or count < 1:
            return None
        for req_attr in ("_get_dc", "_call", "_connection", "_init_request", "session", "_log"):
            if not hasattr(self.client, req_attr):
                return None
        try:
            import copy
            from telethon import utils
            from telethon.tl.alltlobjects import LAYER
            from telethon.tl.functions import InvokeWithLayerRequest
            from telethon.tl.functions.auth import (
                ExportAuthorizationRequest,
                ImportAuthorizationRequest,
            )

            dc_id, location = utils.get_input_location(media)
            if not dc_id or location is None:
                return None

            dc = await self.client._get_dc(dc_id)
            home_dc = getattr(self.client.session, "dc_id", None)
            dc_keys = getattr(self, "_dc_auth_keys", None)
            if dc_keys is None:
                dc_keys = {}
                self._dc_auth_keys = dc_keys

            auth_key = (
                self.client.session.auth_key
                if dc_id == home_dc
                else dc_keys.get(dc_id)
            )

            senders: list[Any] = []
            try:
                if auth_key is None or not getattr(auth_key, "key", None):
                    first = await self._create_one_dc_sender(dc, None)
                    senders.append(first)
                    auth = await self.client(ExportAuthorizationRequest(dc_id))
                    init_req = copy.copy(self.client._init_request)
                    init_req.query = ImportAuthorizationRequest(
                        id=auth.id, bytes=auth.bytes
                    )
                    req = InvokeWithLayerRequest(LAYER, init_req)
                    await self.client._call(first, req)
                    auth_key = first.auth_key
                    dc_keys[dc_id] = auth_key

                remaining = count - len(senders)
                if remaining > 0:
                    more = await asyncio.gather(
                        *(self._create_one_dc_sender(dc, auth_key) for _ in range(remaining))
                    )
                    senders.extend(more)
                _log.info(
                    "opened %s direct MTProtoSender connections to dc=%s",
                    len(senders),
                    dc_id,
                )
                return location, senders, int(dc_id)
            except BaseException:
                await asyncio.gather(
                    *(s.disconnect() for s in senders if s is not None),
                    return_exceptions=True,
                )
                raise
        except Exception as exc:
            _log.debug(
                "fast MTProtoSender pool unavailable (%s); using iter_download",
                type(exc).__name__,
            )
            return None

    async def connect(self) -> None:
        # M45-T01: retrying a timed-out GetFile is what turns one slow socket
        # into a stalled queue. Telethon accepts these resiliency options, but
        # a test double / older Telethon build may not; fall back safely.
        try:
            self.client = TelegramClient(
                self.session_path,
                self.api_id,
                self.api_hash,
                request_retries=10,
                connection_retries=10,
                retry_delay=1,
                flood_sleep_threshold=60,
                auto_reconnect=True,
            )
        except TypeError:
            self.client = TelegramClient(self.session_path, self.api_id, self.api_hash)
        await self.client.connect()
        self._connected = True
        _log.info(
            "telethon crypto backend=%s inflight_cap=%s",
            crypto_backend(),
            TG_INFLIGHT_REQUESTS,
        )

    async def is_authorized(self) -> bool:
        if not self.client:
            return False
        return await self.client.is_user_authorized()

    async def start_login(self, phone: str) -> str:
        assert self.client
        sent = await self.client.send_code_request(phone)
        return sent.phone_code_hash

    async def sign_in_code(self, phone: str, code: str, phone_code_hash: str):
        """Sign in reusing the EXACT phone_code_hash from send_code_request."""
        assert self.client
        return await self.client.sign_in(
            phone=phone, code=code, phone_code_hash=phone_code_hash
        )

    async def sign_in_password(self, password: str):
        """Second factor on the SAME client; never requests a new code."""
        assert self.client
        return await self.client.sign_in(password=password)

    async def complete_login(self, phone: str, code: str, password: Optional[str] = None) -> bool:
        assert self.client
        try:
            await self.client.sign_in(phone=phone, code=code)
        except SessionPasswordNeededError:
            if not password:
                raise
            await self.client.sign_in(password=password)
        return await self.client.is_user_authorized()

    async def logout(self) -> None:
        await self._close_media_pool()
        if self.client:
            try:
                await self.client.log_out()
            except Exception:
                pass
            await self.client.disconnect()
        self._connected = False

    async def get_entity(self, chat: Any):
        assert self.client
        return await self.client.get_entity(chat)

    async def resolve_entity(self, chat: Any):
        """Return an InputPeer, warming the bounded local dialog cache once.

        A restored session can be authorized while its in-memory entity cache
        lacks an internal private-channel id. The warm-up reads only the
        account's own dialog metadata and never fetches messages.
        """

        assert self.client
        try:
            return await self.client.get_input_entity(chat)
        except ValueError as first:
            _log.info("entity cache miss (%s); warming dialogs once", type(first).__name__)
        # One warm at a time. Concurrent workers used to see the flag already set
        # and fail at once while the first worker's dialog read was still running;
        # now they wait for it. A later retry may warm again after a cooldown.
        if getattr(self, "_warm_lock", None) is None:
            self._warm_lock = asyncio.Lock()
        async with self._warm_lock:
            now = time.monotonic()
            if not self._entity_cache_warmed or now - getattr(self, "_last_warm_at", 0.0) >= self.ENTITY_WARM_COOLDOWN:
                self._entity_cache_warmed = True
                try:
                    async for _dialog in self.client.iter_dialogs(
                        limit=self.ENTITY_CACHE_WARM_LIMIT
                    ):
                        pass
                except Exception as warm_exc:  # best effort; final resolution decides
                    _log.warning("dialog warm failed: %s", type(warm_exc).__name__)
                self._last_warm_at = time.monotonic()
        try:
            return await self.client.get_input_entity(chat)
        except ValueError as second:
            from .errors import PrivateChannelUnresolvedError

            raise PrivateChannelUnresolvedError(
                "no access to this Telegram chat from the signed-in account "
                f"({type(second).__name__})"
            ) from second

    async def resolve_invite(self, invite_hash: str):
        """Resolve an already-authorized private invite without joining it.

        ``CheckChatInviteRequest`` returns ``chat`` only when this user is
        already a participant. An invite that would require joining stays a
        refusal, so Analyze never changes Telegram membership as a side effect.
        """
        assert self.client
        from telethon.tl.functions.messages import CheckChatInviteRequest

        checked = await self.client(CheckChatInviteRequest(str(invite_hash)))
        chat = getattr(checked, "chat", None)
        if chat is None:
            from .errors import PrivateChannelUnresolvedError

            raise PrivateChannelUnresolvedError(
                "private invite requires membership from the signed-in account"
            )
        return await self.resolve_entity(chat)

    async def is_premium(self) -> bool:
        assert self.client
        me = await self.client.get_me()
        return bool(getattr(me, "premium", False))

    async def get_message(self, chat: Any, message_id: int):
        assert self.client
        return await self.client.get_messages(chat, ids=message_id)

    async def iter_messages(self, chat: Any, **kw):
        assert self.client
        async for m in self.client.iter_messages(chat, **kw):
            yield m

    async def download_media(
        self,
        message: Any,
        file_path: str,
        progress_cb: Optional[Callable[[int, int], None]] = None,
    ) -> str:
        assert self.client
        path = await self.client.download_media(
            message, file=file_path, progress_callback=progress_cb
        )
        return path or file_path

    async def _download_media_parallel(
        self,
        media: Any,
        path: Path,
        total: int,
        progress_cb: Optional[Callable[[int, int], None]],
        start_at: int = 0,
    ) -> str:
        """Fetch a large file with bounded interleaved MTProto range readers.

        Each reader requests disjoint 512 KiB stripes. A bounded reorder window
        writes only the contiguous prefix to the .part file, so pause/stop (and
        a dropped socket) leaves a normal resumable prefix rather than
        sparse/out-of-order bytes. ``start_at`` must be 512 KiB aligned; the
        caller (download_partial) guarantees that.

        Any transport/validation error propagates to the retry path, which
        resumes from the prefix on disk instead of discarding it.
        """
        request_size = DOWNLOAD_REQUEST_SIZE
        start_at = max(0, int(start_at))
        started_at = time.monotonic()
        remaining = max(0, total - start_at)
        # Two GetFile calls are pipelined per direct sender lane. Share the
        # global request budget across the known batch while retaining all
        # configured lanes for one or a few concurrent files.
        batch_files = max(1, int(getattr(self, "_batch_file_count", 1) or 1))
        fair_stream_cap = max(1, TG_INFLIGHT_REQUESTS // (2 * batch_files))
        streams = min(
            PARALLEL_DOWNLOAD_STREAMS,
            fair_stream_cap,
            (remaining + request_size - 1) // request_size,
        )
        if streams < 2:
            return await self._download_media_sequential(
                media, path, total, progress_cb, start_at=start_at
            )

        stride = streams * request_size
        work: list[tuple[int, int]] = []
        for lane in range(streams):
            start = start_at + lane * request_size
            if start >= total:
                continue
            count = (total - start + stride - 1) // stride
            work.append((start, count))

        queue: asyncio.Queue = asyncio.Queue(maxsize=PARALLEL_DOWNLOAD_WINDOW_CHUNKS)
        window = asyncio.Semaphore(PARALLEL_DOWNLOAD_WINDOW_CHUNKS)
        request_slots = self._request_slots()
        _log.info(
            "parallel download start bytes=%s offset=%s streams=%s request_size=%s",
            total,
            start_at,
            len(work),
            request_size,
        )
        sentinel = object()
        lanes_finished = 0
        next_offset = start_at
        pending: dict[int, bytes] = {}
        tasks: list[asyncio.Task] = []
        fast_bundle = await self._open_fast_senders(media, len(work))
        fast_location = fast_bundle[0] if fast_bundle else None
        fast_senders = fast_bundle[1] if fast_bundle else []
        fast_dc_id = fast_bundle[2] if fast_bundle else None

        async def _stream_from_sender(
            sender: Any, location: Any, start_offset: int, remaining_count: int
        ) -> int:
            from collections import deque
            from telethon.tl.functions.upload import GetFileRequest

            async def _fetch_one(req_offset: int) -> tuple[int, bytes]:
                await window.acquire()
                try:
                    async with request_slots:
                        req = GetFileRequest(location, offset=req_offset, limit=request_size)
                        res = await self.client._call(sender, req)
                        data = bytes(getattr(res, "bytes", b""))
                except BaseException:
                    window.release()
                    raise
                expected = min(request_size, total - req_offset)
                if len(data) != expected:
                    window.release()
                    raise RuntimeError(
                        f"parallel Telegram chunk size mismatch: expected {expected}, got {len(data)}"
                    )
                return req_offset, data

            # Pipeline 2 concurrent GetFileRequests per MTProtoSender so the
            # next request is already on the wire while the first returns.
            pipeline_depth = 2
            inflight: deque[asyncio.Task] = deque()
            scheduled = 0
            done_chunks = 0
            try:
                while scheduled < min(pipeline_depth, remaining_count):
                    inflight.append(
                        asyncio.create_task(_fetch_one(start_offset + scheduled * stride))
                    )
                    scheduled += 1
                while inflight:
                    got_offset, chunk = await inflight.popleft()
                    if scheduled < remaining_count:
                        inflight.append(
                            asyncio.create_task(_fetch_one(start_offset + scheduled * stride))
                        )
                        scheduled += 1
                    await queue.put(("chunk", got_offset, chunk))
                    done_chunks += 1
            except BaseException:
                for t in inflight:
                    if not t.done():
                        t.cancel()
                if inflight:
                    await asyncio.gather(*inflight, return_exceptions=True)
                raise
            return done_chunks

        async def _stream_from_client(client_obj: Any, start_offset: int, remaining_count: int) -> int:
            offset = start_offset
            done_chunks = 0
            stream = client_obj.iter_download(
                media,
                offset=start_offset,
                stride=stride,
                limit=remaining_count,
                chunk_size=request_size,
                request_size=request_size,
                file_size=total,
            )
            async with stream:
                iterator = stream.__aiter__()
                for _ in range(remaining_count):
                    await window.acquire()
                    try:
                        async with request_slots:
                            chunk = await iterator.__anext__()
                    except StopAsyncIteration as exc:
                        window.release()
                        raise RuntimeError("parallel Telegram stream ended early") from exc
                    except BaseException:
                        window.release()
                        raise
                    expected = min(request_size, total - offset)
                    if len(chunk) != expected:
                        window.release()
                        raise RuntimeError(
                            f"parallel Telegram chunk size mismatch: expected {expected}, got {len(chunk)}"
                        )
                    await queue.put(("chunk", offset, bytes(chunk)))
                    offset += stride
                    done_chunks += 1
            return done_chunks

        async def produce(lane: int, start: int, count: int) -> None:
            try:
                done_chunks = 0
                if lane < len(fast_senders) and fast_senders[lane] is not None:
                    try:
                        done_chunks = await _stream_from_sender(
                            fast_senders[lane], fast_location, start, count
                        )
                        await queue.put(("done", sentinel))
                        return
                    except asyncio.CancelledError:
                        raise
                    except Exception as sender_exc:
                        if done_chunks == 0 and fast_dc_id is not None:
                            getattr(self, "_dc_auth_keys", {}).pop(fast_dc_id, None)
                        _log.debug(
                            "lane=%s direct MTProtoSender fallback after %s/%s chunks (%s)",
                            lane,
                            done_chunks,
                            count,
                            type(sender_exc).__name__,
                        )

                rem_after_sender = count - done_chunks
                cur_start = start + done_chunks * stride
                if rem_after_sender > 0:
                    lane_client = await self._get_lane_client(lane)
                    if lane_client is not self.client:
                        sub_done = 0
                        try:
                            sub_done = await _stream_from_client(
                                lane_client, cur_start, rem_after_sender
                            )
                        except asyncio.CancelledError:
                            raise
                        except Exception as worker_exc:
                            _log.debug(
                                "lane=%s secondary client fallback after %s/%s chunks (%s)",
                                lane,
                                sub_done,
                                rem_after_sender,
                                type(worker_exc).__name__,
                            )
                            rem2 = rem_after_sender - sub_done
                            if rem2 > 0:
                                await _stream_from_client(
                                    self.client, cur_start + sub_done * stride, rem2
                                )
                    else:
                        await _stream_from_client(self.client, cur_start, rem_after_sender)
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                await queue.put(("error", exc))
                return
            await queue.put(("done", sentinel))

        path.parent.mkdir(parents=True, exist_ok=True)
        mode = "r+b" if start_at and path.exists() else "wb"
        try:
            with open(path, mode, buffering=4 * 1024 * 1024) as handle:
                if start_at:
                    handle.truncate(start_at)
                    handle.seek(start_at)
                tasks = [
                    asyncio.create_task(produce(lane, start, count))
                    for lane, (start, count) in enumerate(work)
                ]
                try:
                    while lanes_finished < len(work):
                        entry = await queue.get()
                        if entry[0] == "error":
                            raise entry[1]
                        if entry[0] == "done":
                            lanes_finished += 1
                            continue

                        _, offset, chunk = entry
                        if offset < next_offset or offset in pending:
                            raise RuntimeError("parallel Telegram stream returned overlapping ranges")
                        pending[offset] = chunk
                        while next_offset in pending:
                            contiguous = pending.pop(next_offset)
                            handle.write(contiguous)
                            next_offset += len(contiguous)
                            # Release the sliding window permit BEFORE progress_cb so
                            # SQLite progress writes never stall producer lanes.
                            window.release()
                            if progress_cb:
                                progress_cb(next_offset, total)

                    if next_offset != total or pending:
                        raise RuntimeError(
                            f"parallel Telegram download incomplete: wrote {next_offset} of {total} bytes"
                        )
                    handle.flush()
                except BaseException:
                    for task in tasks:
                        if not task.done():
                            task.cancel()
                    await asyncio.gather(*tasks, return_exceptions=True)
                    raise
                else:
                    await asyncio.gather(*tasks)
        finally:
            if fast_senders:
                await asyncio.gather(
                    *(s.disconnect() for s in fast_senders if s is not None),
                    return_exceptions=True,
                )

        elapsed = max(1e-6, time.monotonic() - started_at)
        _log.info(
            "parallel download complete bytes=%s streams=%s request_size=%s "
            "seconds=%.2f mbps=%.2f",
            total,
            streams,
            request_size,
            elapsed,
            (max(0, total - start_at) / (1024 * 1024)) / elapsed,
        )
        return str(path)

    async def _download_media_sequential(
        self,
        media: Any,
        path: Path,
        total: int,
        progress_cb: Optional[Callable[[int, int], None]],
        start_at: int = 0,
    ) -> str:
        """One ordered 512 KiB reader used for small media and safe resume.

        The global in-flight budget is held for the whole ordered read, so a
        queue full of small files can never open more GetFile streams than
        ``TG_INFLIGHT_REQUESTS`` on the single MTProto connection.
        """
        start_at = max(0, int(start_at))
        written = start_at
        mode = "r+b" if start_at and path.exists() else "wb"
        with open(path, mode, buffering=4 * 1024 * 1024) as handle:
            if start_at:
                handle.truncate(start_at)
                handle.seek(start_at)
            async with self._request_slots():
                async for chunk in self.client.iter_download(
                    media,
                    offset=start_at,
                    request_size=DOWNLOAD_REQUEST_SIZE,
                    file_size=total or None,
                ):
                    handle.write(chunk)
                    written += len(chunk)
                    if progress_cb:
                        progress_cb(written, total or written)
            handle.flush()
        return str(path)

    async def download_media_fast(
        self,
        message: Any,
        file_path: str,
        total_size: int,
        progress_cb: Optional[Callable[[int, int], None]] = None,
    ) -> str:
        """Download a fresh media file at the MTProto maximum request size.

        Telethon's public :meth:`download_media` picks 128 KiB requests for
        files up to 100 MB. This path always uses the 512 KiB MTProto maximum;
        files >= 32 MiB use bounded, interleaved range readers while the
        writer commits only contiguous bytes to the partial file. Smaller media
        stays sequential. Pause/stop therefore leaves a valid prefix.

        The caller owns the retry decision: :class:`TransferManager` resumes a
        non-trivial prefix instead of overwriting it. A control signal raised
        by ``progress_cb`` is never caught here.
        """
        assert self.client
        path = Path(file_path)
        path.parent.mkdir(parents=True, exist_ok=True)
        media = getattr(message, "media", None) or message
        total = int(total_size or 0)
        if total >= PARALLEL_DOWNLOAD_MIN_BYTES:
            return await self._download_media_parallel(media, path, total, progress_cb)
        started = time.monotonic()
        result = await self._download_media_sequential(media, path, total, progress_cb)
        elapsed = max(1e-6, time.monotonic() - started)
        size = path.stat().st_size
        _log.info(
            "fast download complete bytes=%s request_size=%s seconds=%.2f mbps=%.2f",
            size,
            DOWNLOAD_REQUEST_SIZE,
            elapsed,
            (size / (1024 * 1024)) / elapsed,
        )
        return result

    async def download_partial(
        self,
        message: Any,
        file_path: str,
        total_size: int,
        progress_cb: Optional[Callable[[int, int], None]] = None,
    ) -> str:
        """Continue a non-empty local partial from a protocol-valid offset.

        Telegram rejects a 512 KiB GetFile request whose offset+limit crosses
        a 1 MiB window (``An invalid limit was provided``). Aligning the
        offset down to the request size keeps every request inside one window.
        For files <= 512 KiB a 4 KiB alignment is still used, so the smallest
        media does not lose a whole request worth of progress.

        The existing partial is truncated only down to the alignment boundary;
        it is never deleted. Large remainders resume with the striped readers.
        """
        assert self.client
        path = Path(file_path)
        path.parent.mkdir(parents=True, exist_ok=True)
        total = int(total_size or 0)
        align = (
            self.DOWNLOAD_ALIGN
            if (0 < total <= DOWNLOAD_REQUEST_SIZE)
            else max(self.DOWNLOAD_ALIGN, DOWNLOAD_REQUEST_SIZE)
        )
        offset = path.stat().st_size if path.exists() else 0
        offset -= offset % align
        if offset <= 0:
            if total >= DOWNLOAD_REQUEST_SIZE:
                return await self.download_media_fast(
                    message, file_path, total, progress_cb=progress_cb
                )
            return await self.download_media(message, file_path, progress_cb=progress_cb)
        media = getattr(message, "media", None) or message
        if total and total - offset >= PARALLEL_DOWNLOAD_MIN_BYTES:
            result = await self._download_media_parallel(
                media, path, total, progress_cb, start_at=offset
            )
        else:
            result = await self._download_media_sequential(
                media, path, total, progress_cb, start_at=offset
            )
        _log.info("resumed download from offset=%s", offset)
        return result

    # ---- channel destination: reading a source channel, posting to a target ----

    async def iter_channel_documents(
        self, chat: Any, limit: Optional[int] = None, newest: bool = False
    ):
        """Yield the documents of a channel oldest-first, in message-id order.

        ``reverse=True`` is what makes the order oldest-to-newest; the copy
        engine relies on it so the destination mirrors the source exactly.
        """
        assert self.client
        # NO server-side filter. Telegram's InputMessagesFilterDocument excludes
        # whatever it classes as video, which silently hid 170 of 269 files in
        # one source channel: the copy would have looked complete and dropped
        # lectures. Walking every message and keeping the ones with a document
        # returns all of them (verified: 269 = 268 mp4 + 1 pdf).
        async for message in self.client.iter_messages(
            chat, limit=limit, reverse=not newest
        ):
            if getattr(message, "document", None) is not None:
                yield message

    async def channel_info(self, chat: Any) -> dict[str, Any]:
        """Title, id, username and posting rights for one channel."""
        assert self.client
        entity = await self.client.get_entity(chat)
        rights = getattr(entity, "admin_rights", None)
        can_post = bool(getattr(entity, "creator", False)) or bool(
            getattr(rights, "post_messages", False)
        )
        return {
            "id": int(getattr(entity, "id", 0) or 0),
            "title": str(getattr(entity, "title", "") or ""),
            "username": getattr(entity, "username", None),
            "can_post": can_post,
            "is_broadcast": bool(getattr(entity, "broadcast", False)),
            "protected": bool(getattr(entity, "noforwards", False)),
        }

    async def list_admin_channels(self, limit: int = 200) -> list[dict[str, Any]]:
        """Channels where the signed-in account may post (copy destinations)."""
        assert self.client
        found: list[dict[str, Any]] = []
        async for dialog in self.client.iter_dialogs(limit=limit):
            if not getattr(dialog, "is_channel", False):
                continue
            entity = getattr(dialog, "entity", None)
            if entity is None:
                continue
            rights = getattr(entity, "admin_rights", None)
            can_post = bool(getattr(entity, "creator", False)) or bool(
                getattr(rights, "post_messages", False)
            )
            if not can_post:
                continue
            found.append(
                {
                    "id": int(getattr(entity, "id", 0) or 0),
                    "title": str(getattr(entity, "title", "") or ""),
                    "username": getattr(entity, "username", None),
                }
            )
        found.sort(key=lambda item: item["title"].lower())
        return found

    @staticmethod
    def _video_attributes(filename: str, probe: Any) -> list[Any]:
        from telethon.tl.types import DocumentAttributeFilename, DocumentAttributeVideo

        return [
            DocumentAttributeFilename(filename),
            DocumentAttributeVideo(
                duration=max(1, int(getattr(probe, "duration", 1) or 1)),
                w=max(2, int(getattr(probe, "width", 0) or 0)),
                h=max(2, int(getattr(probe, "height", 0) or 0)),
                supports_streaming=True,
            ),
        ]

    async def send_channel_video(
        self,
        chat: Any,
        file_path: str,
        filename: str,
        probe: Any,
        caption: Optional[str] = None,
        workers: int = 1,
        reply_to: Optional[int] = None,
        progress_callback: Optional[Callable[[int, int], None]] = None,
    ):
        """Upload one file as a PLAYABLE video carrying its real name.

        The source documents have only a file-name attribute, so re-sending
        them with the source attributes produces a generic document. The video
        attribute is what makes the destination stream the file.
        """
        assert self.client
        from .media_probe import VIDEO_MIME

        kwargs = {
            "caption": caption,
            "attributes": self._video_attributes(filename, probe),
            "mime_type": VIDEO_MIME,
            "force_document": False,
            "supports_streaming": True,
            "part_size_kb": 512,
            "reply_to": reply_to,
            "progress_callback": progress_callback,
        }
        if workers and int(workers) > 1:
            try:
                return await self.client.send_file(
                    chat, file_path, workers=int(workers), **kwargs
                )
            except TypeError:
                # Older Telethon without parallel upload: one stream still works.
                _log.warning("send_file rejected workers=%s; single stream", workers)
        return await self.client.send_file(chat, file_path, **kwargs)

    async def upload_parts_parallel(
        self,
        file_path: str,
        part_workers: int,
        progress_callback: Optional[Callable[[int, int], None]] = None,
    ):
        """Upload one big file's parts concurrently; return the same handle
        ``upload_file`` returns (InputFileBig), or None for a file too small to
        be a big upload (the caller then uses the stock path).

        Same file id and part numbering as Telethon's own loop; only the order
        parts are sent in differs. Nothing is posted here.
        """
        import os as _os
        from telethon.helpers import generate_random_long
        from telethon.tl import functions, types

        assert self.client
        size = _os.path.getsize(file_path)
        if size <= 10 * 1024 * 1024:
            return None
        part_size = 512 * 1024
        part_count = (size + part_size - 1) // part_size
        file_id = generate_random_long()
        pending: "asyncio.Queue[int]" = asyncio.Queue()
        for index in range(part_count):
            pending.put_nowait(index)
        sent = 0
        fd = _os.open(file_path, _os.O_RDONLY)

        async def send_part(index: int) -> None:
            nonlocal sent
            data = await asyncio.to_thread(_os.pread, fd, part_size, index * part_size)
            last: Optional[BaseException] = None
            for attempt in range(4):
                try:
                    ok = await self.client(
                        functions.upload.SaveBigFilePartRequest(file_id, index, part_count, data)
                    )
                    if not ok:
                        raise RuntimeError(f"Failed to upload file part {index}.")
                    sent += len(data)
                    if progress_callback is not None:
                        result = progress_callback(sent, size)
                        if asyncio.iscoroutine(result):
                            await result
                    return
                except Exception as exc:
                    seconds = getattr(exc, "seconds", None)
                    if type(exc).__name__ == "FloodWaitError" and seconds:
                        await asyncio.sleep(min(int(seconds), 600) + 1)
                        last = exc
                        continue
                    if attempt >= 3 or not isinstance(exc, (ConnectionError, TimeoutError, RuntimeError, OSError)):
                        raise
                    last = exc
                    await asyncio.sleep(1 + attempt)
            if last is not None:
                raise last

        async def worker() -> None:
            while True:
                try:
                    index = pending.get_nowait()
                except asyncio.QueueEmpty:
                    return
                await send_part(index)

        tasks = [asyncio.create_task(worker()) for _ in range(max(1, min(int(part_workers), part_count)))]
        try:
            await asyncio.gather(*tasks)
        except BaseException:
            for task in tasks:
                task.cancel()
            await asyncio.gather(*tasks, return_exceptions=True)
            raise
        finally:
            _os.close(fd)
        return types.InputFileBig(file_id, part_count, _os.path.basename(file_path))

    async def upload_bytes(
        self,
        file_path: str,
        workers: int = 1,
        progress_callback: Optional[Callable[[int, int], None]] = None,
    ):
        """Put the bytes on Telegram's servers and return the handle.

        No message is posted here: the handle is what a later
        messages.sendMedia points at. This is the slow half of a copy, so it is
        the half that runs many-at-once.
        """
        assert self.client
        if COPY_PART_WORKERS > 1:
            handle = await self.upload_parts_parallel(
                file_path, COPY_PART_WORKERS, progress_callback
            )
            if handle is not None:
                return handle
        kwargs: dict[str, Any] = {"part_size_kb": 512}
        if progress_callback is not None:
            kwargs["progress_callback"] = progress_callback
        if workers and int(workers) > 1:
            try:
                return await self.client.upload_file(file_path, workers=int(workers), **kwargs)
            except TypeError:
                _log.warning("upload_file rejected workers=%s; single stream", workers)
        return await self.client.upload_file(file_path, **kwargs)

    async def post_uploaded_video(
        self,
        chat: Any,
        handle: Any,
        filename: str,
        probe: Any,
        caption: Optional[str] = None,
        reply_to: Optional[int] = None,
    ):
        """Post an already-uploaded file as a PLAYABLE video with its real name."""
        assert self.client
        from .media_probe import VIDEO_MIME

        return await self.client.send_file(
            chat,
            handle,
            caption=caption,
            attributes=self._video_attributes(filename, probe),
            mime_type=VIDEO_MIME,
            force_document=False,
            supports_streaming=True,
            reply_to=reply_to,
        )

    async def post_uploaded_document(
        self,
        chat: Any,
        handle: Any,
        filename: str,
        caption: Optional[str] = None,
        reply_to: Optional[int] = None,
    ):
        """Post an already-uploaded file as a document carrying its real name."""
        assert self.client
        from telethon.tl.types import DocumentAttributeFilename

        return await self.client.send_file(
            chat,
            handle,
            caption=caption,
            attributes=[DocumentAttributeFilename(filename)],
            force_document=True,
            reply_to=reply_to,
        )

    async def send_channel_document(
        self,
        chat: Any,
        file_path: str,
        filename: str,
        caption: Optional[str] = None,
        workers: int = 1,
        reply_to: Optional[int] = None,
        progress_callback: Optional[Callable[[int, int], None]] = None,
    ):
        """Upload a non-video file as a document with its real name."""
        assert self.client
        from telethon.tl.types import DocumentAttributeFilename

        kwargs = {
            "caption": caption,
            "attributes": [DocumentAttributeFilename(filename)],
            "force_document": True,
            "part_size_kb": 512,
            "reply_to": reply_to,
            "progress_callback": progress_callback,
        }
        if workers and int(workers) > 1:
            try:
                return await self.client.send_file(
                    chat, file_path, workers=int(workers), **kwargs
                )
            except TypeError:
                _log.warning("send_file rejected workers=%s; single stream", workers)
        return await self.client.send_file(chat, file_path, **kwargs)

    async def send_channel_text(
        self, chat: Any, text: str, reply_to: Optional[int] = None
    ):
        assert self.client
        return await self.client.send_message(chat, text, reply_to=reply_to)

    async def pin_channel_message(self, chat: Any, message_id: int) -> None:
        assert self.client
        await self.client.pin_message(chat, int(message_id), notify=False)

    async def delete_channel_messages(self, chat: Any, message_ids: list[int]) -> None:
        assert self.client
        if not message_ids:
            return
        ids = [int(i) for i in message_ids]
        await self.client.delete_messages(chat, ids)
        # Telegram can accept the call and keep the messages (an admin without
        # the delete right, or messages that are not the account's own) without
        # raising. Read them back: any id that still exists was NOT deleted.
        try:
            after = await self.client.get_messages(chat, ids=ids)
        except Exception as exc:  # noqa: BLE001 - a failed read-back proves nothing
            _log.warning("delete read-back failed: %s", type(exc).__name__)
            return
        if not isinstance(after, (list, tuple)):
            after = [after]
        kept = [int(getattr(m, "id", 0) or 0) for m in after if m is not None]
        if kept:
            raise PermissionError(f"{len(kept)} message(s) were not deleted: {kept[:10]}")

    async def disconnect(self) -> None:
        await self._close_media_pool()
        if self.client:
            await self.client.disconnect()
