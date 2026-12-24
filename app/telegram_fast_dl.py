"""FastTelethon-style pooled parallel-chunk Telegram downloader with clean fallback and FloodWait safety."""

from __future__ import annotations

import asyncio
import copy
import errno
import logging
import math
import time
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Awaitable, Callable

import telethon.crypto.aes as telethon_aes
from telethon import functions, helpers as telethon_helpers, types, utils
from telethon.errors import (
    AuthBytesInvalidError,
    AuthKeyUnregisteredError,
    DcIdInvalidError,
    FileMigrateError,
    FileReferenceExpiredError,
    FloodPremiumWaitError,
    FloodWaitError,
)
from telethon.network.mtprotosender import MTProtoSender
from telethon.tl.alltlobjects import LAYER

from app.job_control import JobControlError
from app.telegram_client import retire_exported_sender
from app.telegram_flood import DownloadLimits, FloodBudgetExceeded, current_budget

logger = logging.getLogger(__name__)

CHUNK_SIZE_BYTES = 512 * 1024  # 512 KB (divisible by 4096, safe for all DCs & CDN)
BIG_FILE_MIN_BYTES = 10 * 1024 * 1024  # Strictly > 10 MiB required by Telegram for SaveBigFilePartRequest / InputFileBig


class FallbackToStandardTransfer(Exception):
    """Internal signal to fall back cleanly to Telethon's built-in sequential transfer."""


FallbackToStandardDownload = FallbackToStandardTransfer
FallbackToStandardUpload = FallbackToStandardTransfer


@dataclass(frozen=True)
class FastDownloadTarget:
    dest_path: Path
    dc_id: int
    location: Any
    file_size: int
    kind: str  # "document" | "photo"


def is_cryptg_active() -> bool:
    """Return True when Telethon detects and uses the C-accelerated `cryptg` AES-IGE module."""
    return getattr(telethon_aes, "cryptg", None) is not None


def get_session_dc_id(client: Any) -> int | None:
    session = getattr(client, "session", None)
    raw = getattr(session, "dc_id", None) if session is not None else None
    try:
        val = int(raw) if raw else 0
        return val if val > 0 else None
    except (TypeError, ValueError):
        return None


def get_msg_media_dc_id(msg: Any) -> int | None:
    """Inspect DC ID serving a Telegram message's primary downloadable media (if known)."""
    try:
        dc_id, _loc = utils.get_input_location(msg)
        return int(dc_id) if dc_id else None
    except Exception:
        media = getattr(msg, "media", None)
        doc = getattr(msg, "document", None) or getattr(media, "document", None)
        if doc is not None and getattr(doc, "dc_id", None):
            return int(doc.dc_id)
        photo = getattr(msg, "photo", None) or getattr(media, "photo", None)
        if photo is not None and getattr(photo, "dc_id", None):
            return int(photo.dc_id)
        return None


def collect_wave_media_dcs(messages: list[Any]) -> list[int]:
    """Return sorted unique DC IDs observed across downloadable messages in a wave."""
    dcs: set[int] = set()
    for m in messages:
        dc = get_msg_media_dc_id(m)
        if dc:
            dcs.add(dc)
    return sorted(dcs)


def resolve_fast_download_target(
    client: Any,
    msg: Any,
    target_base: Path,
) -> FastDownloadTarget | None:
    """Extract `(dest_path, dc_id, input_location, file_size)` using Telethon's filename helpers."""
    media = getattr(msg, "media", None)
    doc = getattr(msg, "document", None) or getattr(media, "document", None)
    if isinstance(doc, types.Document):
        kind, possible_names = client._get_kind_and_names(doc.attributes)
        out_str = client._get_proper_filename(
            str(target_base),
            kind,
            utils.get_extension(doc),
            date=getattr(msg, "date", None),
            possible_names=possible_names,
        )
        dc_id = int(getattr(doc, "dc_id", 0) or 0)
        file_size = int(getattr(doc, "size", 0) or 0)
        if dc_id <= 0 or file_size <= 0:
            return None
        loc = types.InputDocumentFileLocation(
            id=doc.id,
            access_hash=doc.access_hash,
            file_reference=doc.file_reference,
            thumb_size="",
        )
        return FastDownloadTarget(
            dest_path=Path(out_str),
            dc_id=dc_id,
            location=loc,
            file_size=file_size,
            kind="document",
        )

    photo = getattr(msg, "photo", None) or getattr(media, "photo", None)
    if isinstance(photo, types.Photo):
        sizes = list(getattr(photo, "sizes", None) or []) + list(getattr(photo, "video_sizes", None) or [])
        size_obj = client._get_thumb(sizes, None)
        if not size_obj or isinstance(
            size_obj, (types.PhotoSizeEmpty, types.PhotoCachedSize, types.PhotoStrippedSize)
        ):
            return None
        is_vid = isinstance(size_obj, types.VideoSize)
        out_str = client._get_proper_filename(
            str(target_base),
            "video" if is_vid else "photo",
            ".mp4" if is_vid else ".jpg",
            date=getattr(msg, "date", None),
        )
        dc_id = int(getattr(photo, "dc_id", 0) or 0)
        if isinstance(size_obj, types.PhotoSizeProgressive):
            file_size = max(size_obj.sizes or [0])
        else:
            file_size = int(getattr(size_obj, "size", 0) or 0)
        if dc_id <= 0 or file_size <= 0:
            return None
        loc = types.InputPhotoFileLocation(
            id=photo.id,
            access_hash=photo.access_hash,
            file_reference=photo.file_reference,
            thumb_size=size_obj.type,
        )
        return FastDownloadTarget(
            dest_path=Path(out_str),
            dc_id=dc_id,
            location=loc,
            file_size=file_size,
            kind="photo",
        )

    return None


class _PooledSenderTransfer:
    """Shared pooled MTProtoSender manager with FloodWait coordination and clean teardown."""

    _log_tag = "[FastTransfer]"

    def __init__(
        self,
        *,
        connections_per_file: int = 4,
        min_file_bytes: int = 5 * 1024 * 1024,
        max_total_senders: int | None = None,
        chunk_size: int = CHUNK_SIZE_BYTES,
        log_cb: Callable[[str], Awaitable[None]] | None = None,
        sender_factory: Callable[[Any, int], Awaitable[Any]] | None = None,
    ) -> None:
        self.connections_per_file = max(1, min(8, int(connections_per_file)))
        self.min_file_bytes = max(1, int(min_file_bytes))
        self.max_total_senders = max(
            self.connections_per_file,
            int(max_total_senders) if max_total_senders else min(8, self.connections_per_file + 2),
        )
        self.chunk_size = max(4096, min(512 * 1024, int(chunk_size)))
        self.log_cb = log_cb
        self._sender_factory = sender_factory

        self._sender_sem = asyncio.Semaphore(self.max_total_senders)
        self._dc_queues: dict[int, asyncio.Queue[Any]] = {}
        self._dc_locks: dict[int, asyncio.Lock] = {}
        self._remote_dc_auth_keys: dict[int, Any] = {}
        self._pool_session_sig: tuple[int | None, Any] | None = None
        self._created_senders: list[Any] = []
        self._flood_lock = asyncio.Lock()
        self._flood_until = 0.0
        self._closed = False

    @staticmethod
    def _session_signature(client: Any) -> tuple[int | None, Any]:
        session = getattr(client, "session", None)
        auth_key = getattr(session, "auth_key", None) if session is not None else None
        raw_key = getattr(auth_key, "key", auth_key)
        return get_session_dc_id(client), raw_key

    async def _sync_pool_with_session(self, client: Any) -> None:
        """Invalidate pooled senders cleanly if the active Telethon client reconnected/changed auth_key."""
        sig = self._session_signature(client)
        if self._pool_session_sig is not None and sig != self._pool_session_sig:
            logger.info("%s Session auth_key/DC changed (%s -> %s); resetting pooled senders.", self._log_tag, self._pool_session_sig[0], sig[0])
            await self.reset_senders()
        self._pool_session_sig = sig

    def _has_client_primitives(self, client: Any) -> bool:
        return bool(
            hasattr(client, "_call")
            and (
                self._sender_factory is not None
                or (hasattr(client, "_get_dc") and hasattr(client, "session"))
            )
        )

    async def _create_sender(self, client: Any, dc_id: int) -> Any:
        """Acquire per-DC lock and create an authenticated pooled MTProtoSender."""
        lock = self._dc_locks.setdefault(dc_id, asyncio.Lock())
        async with lock:
            return await self._create_sender_locked(client, dc_id)

    async def _connect_sender_with_key(self, client: Any, dc: Any, auth_key: Any, *, sig: Any = None) -> Any:
        sender = MTProtoSender(auth_key, loggers=client._log)
        try:
            await asyncio.wait_for(
                sender.connect(
                    client._connection(
                        dc.ip_address,
                        dc.port,
                        dc.id,
                        loggers=client._log,
                        proxy=client._proxy,
                        local_addr=client._local_addr,
                    )
                ),
                timeout=25.0,
            )
            init_req = copy.copy(client._init_request)
            init_req.query = functions.help.GetConfigRequest()
            await asyncio.wait_for(
                sender.send(functions.InvokeWithLayerRequest(LAYER, init_req)),
                timeout=25.0,
            )
            if sig is not None:
                setattr(sender, "_tg_archiver_auth_sig", sig)
            return sender
        except BaseException:
            await self._safe_disconnect(sender)
            raise

    async def _obtain_remote_dc_auth_key_via_client(self, client: Any, dc_id: int) -> Any:
        """Borrow Telethon's single per-DC exported sender briefly to copy its authorized `auth_key`."""
        exp_sender = await asyncio.wait_for(client._borrow_exported_sender(dc_id), timeout=25.0)
        try:
            return getattr(exp_sender, "auth_key", None)
        finally:
            # A slow handshake for another DC may hold Telethon's borrow lock.
            # Cancelling the return would strand the borrow count indefinitely.
            await asyncio.shield(client._return_exported_sender(exp_sender))

    async def _create_sender_locked(self, client: Any, dc_id: int) -> Any:
        if self._sender_factory is not None:
            sender = await self._sender_factory(client, dc_id)
            setattr(sender, "_tg_archiver_auth_sig", self._session_signature(client))
            self._created_senders.append(sender)
            return sender

        dc = await asyncio.wait_for(client._get_dc(dc_id), timeout=25.0)
        home_dc = get_session_dc_id(client)
        is_home = home_dc is not None and int(dc_id) == int(home_dc)
        sig = self._session_signature(client)

        if is_home:
            auth_key = getattr(client.session, "auth_key", None)
            if auth_key is None:
                raise FallbackToStandardTransfer("Missing session auth_key for home DC sender.")
            sender = await self._connect_sender_with_key(client, dc, auth_key, sig=sig)
            self._created_senders.append(sender)
            return sender

        # Remote DC: serialize handshake so only one Export/ImportAuthorization occurs per DC,
        # caching and reusing the resulting auth_key across sibling pooled senders.
        last_exc: Exception | None = None
        for auth_attempt in range(2):
            cached_key = self._remote_dc_auth_keys.get(dc_id)
            if cached_key is not None:
                try:
                    sender = await self._connect_sender_with_key(client, dc, cached_key, sig=sig)
                    self._created_senders.append(sender)
                    return sender
                except (AuthBytesInvalidError, AuthKeyUnregisteredError) as exc:
                    last_exc = exc
                    self._remote_dc_auth_keys.pop(dc_id, None)
                    await retire_exported_sender(client, dc_id)
                    if auth_attempt == 0:
                        await asyncio.sleep(0.4)
                        continue
                    raise FallbackToStandardTransfer(f"Cached DC {dc_id} auth invalid ({exc})") from exc

            # Option A: borrow Telethon's single authorized exported sender if available
            can_borrow = hasattr(client, "_borrow_exported_sender") and hasattr(client, "_return_exported_sender")
            if can_borrow:
                try:
                    borrowed_key = await self._obtain_remote_dc_auth_key_via_client(client, dc_id)
                    if borrowed_key is not None:
                        self._remote_dc_auth_keys[dc_id] = borrowed_key
                        sender = await self._connect_sender_with_key(client, dc, borrowed_key, sig=sig)
                        self._created_senders.append(sender)
                        return sender
                except (AuthBytesInvalidError, AuthKeyUnregisteredError) as exc:
                    last_exc = exc
                    self._remote_dc_auth_keys.pop(dc_id, None)
                    await retire_exported_sender(client, dc_id)
                    if auth_attempt == 0:
                        await asyncio.sleep(0.4)
                        continue
                    raise FallbackToStandardTransfer(f"DC {dc_id} auth import invalid ({exc})") from exc

            # Option B: direct single ExportAuthorizationRequest -> ImportAuthorizationRequest handshake
            sender = MTProtoSender(None, loggers=client._log)
            try:
                await asyncio.wait_for(
                    sender.connect(
                        client._connection(
                            dc.ip_address,
                            dc.port,
                            dc.id,
                            loggers=client._log,
                            proxy=client._proxy,
                            local_addr=client._local_addr,
                        )
                    ),
                    timeout=25.0,
                )
                try:
                    auth = await asyncio.wait_for(
                        client(functions.auth.ExportAuthorizationRequest(dc_id)),
                        timeout=25.0,
                    )
                except DcIdInvalidError as exc:
                    await self._safe_disconnect(sender)
                    raise FallbackToStandardTransfer(f"DC {dc_id} auth export not needed ({exc})") from exc
                init_req = copy.copy(client._init_request)
                init_req.query = functions.auth.ImportAuthorizationRequest(
                    id=auth.id,
                    bytes=auth.bytes,
                )
                await asyncio.wait_for(
                    sender.send(functions.InvokeWithLayerRequest(LAYER, init_req)),
                    timeout=25.0,
                )
                imported_key = getattr(sender, "auth_key", None)
                if imported_key is not None:
                    self._remote_dc_auth_keys[dc_id] = imported_key
                setattr(sender, "_tg_archiver_auth_sig", sig)
                self._created_senders.append(sender)
                return sender
            except (AuthBytesInvalidError, AuthKeyUnregisteredError) as exc:
                last_exc = exc
                self._remote_dc_auth_keys.pop(dc_id, None)
                await self._safe_disconnect(sender)
                if auth_attempt == 0:
                    await asyncio.sleep(0.4)
                    continue
                raise FallbackToStandardTransfer(f"DC {dc_id} auth import invalid ({exc})") from exc
            except BaseException:
                await self._safe_disconnect(sender)
                raise

        raise FallbackToStandardTransfer(f"DC {dc_id} auth handshake failed ({last_exc})")

    async def _borrow_sender(self, client: Any, dc_id: int) -> Any:
        await self._sync_pool_with_session(client)
        cur_sig = self._session_signature(client)
        await self._sender_sem.acquire()
        try:
            q = self._dc_queues.setdefault(dc_id, asyncio.Queue())
            while not q.empty():
                cand = q.get_nowait()
                is_conn = getattr(cand, "is_connected", None)
                cand_sig = getattr(cand, "_tg_archiver_auth_sig", cur_sig)
                if (callable(is_conn) and not is_conn()) or cand_sig != cur_sig:
                    await self._safe_disconnect(cand)
                    continue
                return cand
            lock = self._dc_locks.setdefault(dc_id, asyncio.Lock())
            async with lock:
                while not q.empty():
                    cand = q.get_nowait()
                    is_conn = getattr(cand, "is_connected", None)
                    cand_sig = getattr(cand, "_tg_archiver_auth_sig", cur_sig)
                    if (callable(is_conn) and not is_conn()) or cand_sig != cur_sig:
                        await self._safe_disconnect(cand)
                        continue
                    return cand
                return await self._create_sender_locked(client, dc_id)
        except BaseException:
            self._sender_sem.release()
            raise

    async def _release_sender(self, dc_id: int, sender: Any, *, broken: bool = False) -> None:
        try:
            if broken or self._closed:
                await self._safe_disconnect(sender)
            else:
                q = self._dc_queues.setdefault(dc_id, asyncio.Queue())
                q.put_nowait(sender)
        finally:
            self._sender_sem.release()

    @staticmethod
    async def _safe_disconnect(sender: Any) -> None:
        if sender is None:
            return
        disc = getattr(sender, "disconnect", None)
        if callable(disc):
            try:
                res = disc()
                if asyncio.iscoroutine(res) or asyncio.isfuture(res):
                    await asyncio.wait_for(res, timeout=5.0)
            except Exception:
                pass

    async def reset_senders(self) -> None:
        """Disconnect cached senders cleanly (e.g., before reconnecting client) while keeping pool reusable."""
        self._remote_dc_auth_keys.clear()
        self._pool_session_sig = None
        for q in self._dc_queues.values():
            while not q.empty():
                try:
                    q.get_nowait()
                except Exception:
                    break
        senders = list(self._created_senders)
        self._created_senders.clear()
        if senders:
            await asyncio.gather(*(self._safe_disconnect(s) for s in senders), return_exceptions=True)

    async def close(self) -> None:
        """Disconnect all pooled auxiliary MTProto senders cleanly without touching `client.session`."""
        self._closed = True
        await self.reset_senders()

    async def _wait_if_flood_paused(
        self,
        check_control: Callable[[], Awaitable[None]] | None,
    ) -> None:
        while True:
            rem = self._flood_until - time.monotonic()
            if rem <= 0:
                return
            if check_control:
                await check_control()
            await asyncio.sleep(min(1.0, rem))

    async def _note_flood_wait(self, seconds: int, dc_id: int) -> None:
        wait_s = max(1, int(seconds)) + 1
        async with self._flood_lock:
            target_ts = time.monotonic() + wait_s
            if target_ts > self._flood_until:
                self._flood_until = target_ts
                if self.log_cb:
                    await self.log_cb(
                        f"{self._log_tag} Telegram FloodWait ({wait_s}s) on DC {dc_id}; pausing workers..."
                    )


class FastTelegramDownloader(_PooledSenderTransfer):
    """Pooled multi-connection 512 KB chunk downloader for large Telegram media files."""

    _log_tag = "[FastDL]"

    def __init__(
        self,
        *,
        connections_per_file: int = 4,
        concurrent_files: int = 1,
        min_file_bytes: int = 5 * 1024 * 1024,
        max_total_senders: int | None = None,
        chunk_size: int = CHUNK_SIZE_BYTES,
        log_cb: Callable[[str], Awaitable[None]] | None = None,
        sender_factory: Callable[[Any, int], Awaitable[Any]] | None = None,
    ) -> None:
        super().__init__(
            connections_per_file=connections_per_file,
            min_file_bytes=min_file_bytes,
            max_total_senders=max_total_senders,
            chunk_size=chunk_size,
            log_cb=log_cb,
            sender_factory=sender_factory,
        )

        self.active_senders = 0
        self.dc_resets: dict[int, int] = {}
        self.limits = DownloadLimits()
        self.serial_downloads = self.limits.serial_files
        # Admit complete worker groups. With four files and six permits the
        # groups are 2, 2, 1, 1. No admitted file can queue behind a whole file.
        slots = max(1, min(concurrent_files, self.max_total_senders))
        base, extra = divmod(self.max_total_senders, slots)
        self._file_slots: asyncio.PriorityQueue[int] = asyncio.PriorityQueue()
        for index in range(slots):
            self._file_slots.put_nowait(-min(self.connections_per_file, base + (index < extra)))

    @property
    def flood_paused(self) -> bool:
        return self._flood_until > time.monotonic()

    async def pause_downloads(self, seconds: int, dc_id: int) -> None:
        await self._note_flood_wait(seconds, dc_id)

    async def wait_for_download(self, check_control: Callable[[], Awaitable[None]]) -> None:
        await self._wait_if_flood_paused(check_control)

    @property
    def active_permits(self) -> int:
        return self.max_total_senders - self._sender_sem._value

    async def reset_download_dc(self, client: Any, dc_id: int) -> bool:
        self.dc_resets[dc_id] = self.dc_resets.get(dc_id, 0) + 1
        if self.dc_resets[dc_id] == 2:
            self.limits.serialize(dc_id)
        # Retire idle senders now and checked-out ones on return. Never
        # disconnect a sibling mid-RPC or reset the shared semaphore.
        async with self._dc_locks.setdefault(dc_id, asyncio.Lock()):
            self._remote_dc_auth_keys.pop(dc_id, None)
            queue = self._dc_queues.pop(dc_id, None)
            idle = []
            while queue and not queue.empty():
                idle.append(queue.get_nowait())
            if idle:
                await asyncio.gather(*(self._safe_disconnect(sender) for sender in idle))
            return await retire_exported_sender(client, dc_id)

    async def _borrow_sender(self, client: Any, dc_id: int) -> Any:
        sender = await super()._borrow_sender(client, dc_id)
        self.active_senders += 1
        sender._download_queue = self._dc_queues.setdefault(dc_id, asyncio.Queue())
        return sender

    async def _release_sender(self, dc_id: int, sender: Any, *, broken: bool = False) -> None:
        self.active_senders -= 1
        retired = sender._download_queue is not self._dc_queues.get(dc_id)
        await super()._release_sender(dc_id, sender, broken=broken or retired)

    def is_eligible(self, client: Any, msg: Any) -> FastDownloadTarget | None:
        """Return resolved target if eligible for parallel-chunk DL, else None (small files / mocks)."""
        if self.connections_per_file <= 1 or self._closed:
            return None
        if not (self._has_client_primitives(client) and hasattr(client, "_get_proper_filename")):
            return None

        # Quick dummy target check with temp Path(".") to read size/dc_id before creating files
        dummy = resolve_fast_download_target(client, msg, Path("."))
        if dummy is None:
            return None
        if dummy.file_size <= self.min_file_bytes:
            return None
        return dummy

    async def download_document_parallel(
        self,
        client: Any,
        msg: Any,
        target_base: Path,
        *,
        progress_callback: Callable[[int, int], Any] | None = None,
        check_control: Callable[[], Awaitable[None]] | None = None,
        on_admitted: Callable[[], None] | None = None,
    ) -> str:
        slot = await self._file_slots.get()
        try:
            if on_admitted:
                on_admitted()
            return await self._download_admitted(
                client, msg, target_base, workers=-slot,
                progress_callback=progress_callback, check_control=check_control,
            )
        finally:
            self._file_slots.put_nowait(slot)

    async def _download_admitted(
        self,
        client: Any,
        msg: Any,
        target_base: Path,
        *,
        workers: int,
        progress_callback: Callable[[int, int], Any] | None = None,
        check_control: Callable[[], Awaitable[None]] | None = None,
    ) -> str:
        """Download `msg` using parallel 512 KB chunks across pooled MTProto senders."""
        target = resolve_fast_download_target(client, msg, target_base)
        if target is None:
            raise FallbackToStandardDownload("Could not extract fast download target.")

        target.dest_path.parent.mkdir(parents=True, exist_ok=True)
        part_path = target.dest_path.with_name(target.dest_path.name + ".part")
        part_path.unlink(missing_ok=True)
        target.dest_path.unlink(missing_ok=True)

        total_size = target.file_size
        chunk_size = self.chunk_size
        total_chunks = math.ceil(total_size / chunk_size)
        n_workers = max(1, min(workers, total_chunks))

        next_chunk = 0
        bytes_written = 0
        chunks_completed = 0
        current_dc_id = target.dc_id
        dc_switch_lock = asyncio.Lock()

        fh = part_path.open("wb+")
        try:
            async def _worker() -> None:
                nonlocal next_chunk, bytes_written, chunks_completed, current_dc_id
                worker_dc = current_dc_id
                sender = await self._borrow_sender(client, worker_dc)
                broken = False
                try:
                    while True:
                        if check_control:
                            await check_control()
                        await self._wait_if_flood_paused(check_control)

                        if next_chunk >= total_chunks:
                            return
                        idx = next_chunk
                        next_chunk += 1

                        offset = idx * chunk_size
                        limit = chunk_size
                        req = functions.upload.GetFileRequest(
                            target.location,
                            offset=offset,
                            limit=limit,
                        )

                        data: bytes | None = None
                        for attempt in range(4):
                            if check_control:
                                await check_control()
                            await self._wait_if_flood_paused(check_control)

                            # Re-sync DC if a sibling worker hit FileMigrateError
                            if worker_dc != current_dc_id:
                                old, sender = sender, None
                                await self._release_sender(worker_dc, old, broken=broken)
                                broken = False
                                worker_dc = current_dc_id
                                sender = await self._borrow_sender(client, worker_dc)

                            in_rpc = False
                            try:
                                in_rpc = True
                                def send_chunk():
                                    return asyncio.wait_for(client._call(sender, req), timeout=45.0)

                                budget = current_budget()
                                if budget:
                                    result = await budget.call(worker_dc, req, send_chunk)
                                else:
                                    result = await send_chunk()
                                in_rpc = False
                                if isinstance(result, types.upload.FileCdnRedirect):
                                    raise FallbackToStandardDownload("FileCdnRedirect triggered.")
                                raw = getattr(result, "bytes", None)
                                if raw is None:
                                    raise FallbackToStandardDownload("Unexpected GetFile response without bytes.")
                                data = bytes(raw)
                                if idx < total_chunks - 1 and len(data) < chunk_size:
                                    raise FallbackToStandardDownload(
                                        f"Short non-final chunk {idx} ({len(data)} < {chunk_size} bytes)."
                                    )
                                break
                            except (FloodWaitError, FloodPremiumWaitError) as fw:
                                in_rpc = False
                                await self._note_flood_wait(getattr(fw, "seconds", 5), worker_dc)
                                if attempt >= 3:
                                    raise
                            except FileMigrateError as fm:
                                in_rpc = False
                                new_dc = int(fm.new_dc)
                                async with dc_switch_lock:
                                    current_dc_id = new_dc
                                old, sender = sender, None
                                await self._release_sender(worker_dc, old, broken=False)
                                broken = False
                                worker_dc = new_dc
                                sender = await self._borrow_sender(client, worker_dc)
                            except (FallbackToStandardDownload, asyncio.CancelledError, FileReferenceExpiredError,
                                    JobControlError, FloodBudgetExceeded) as exc:
                                if isinstance(exc, asyncio.CancelledError) and in_rpc:
                                    broken = True
                                raise
                            except Exception as exc:
                                in_rpc = False
                                if isinstance(exc, OSError) and exc.errno == errno.ENOSPC:
                                    raise
                                err_name = type(exc).__name__
                                broken = True
                                if attempt >= 2:
                                    raise FallbackToStandardDownload(
                                        f"Chunk {idx} failed after retries: {err_name}: {exc}"
                                    ) from exc
                                old, sender = sender, None
                                await self._release_sender(worker_dc, old, broken=True)
                                broken = False
                                sender = await self._borrow_sender(client, worker_dc)
                                await asyncio.sleep(1.0 * (attempt + 1))

                        if data is None:
                            raise FallbackToStandardDownload(f"Chunk {idx} returned empty response.")

                        fh.seek(offset)
                        fh.write(data)
                        bytes_written += len(data)
                        chunks_completed += 1
                        if progress_callback:
                            cb_res = progress_callback(bytes_written, total_size)
                            if asyncio.iscoroutine(cb_res):
                                await cb_res
                except BaseException as exc:
                    if not isinstance(exc, asyncio.CancelledError):
                        broken = True
                    raise
                finally:
                    if sender is not None:
                        await self._release_sender(worker_dc, sender, broken=broken)

            tasks = [asyncio.create_task(_worker()) for _ in range(n_workers)]
            try:
                await asyncio.gather(*tasks)
            except BaseException:
                for t in tasks:
                    if not t.done():
                        t.cancel()
                await asyncio.gather(*tasks, return_exceptions=True)
                raise

            fh.flush()
            fh.close()

            if chunks_completed != total_chunks or bytes_written != total_size:
                raise FallbackToStandardDownload(
                    f"Size mismatch ({bytes_written}/{total_size} bytes, {chunks_completed}/{total_chunks} chunks)."
                )
            actual = part_path.stat().st_size
            if actual != total_size:
                raise FallbackToStandardDownload(f"Temp file size mismatch ({actual}/{total_size} bytes).")

            part_path.replace(target.dest_path)
            return str(target.dest_path)
        except BaseException:
            try:
                if not fh.closed:
                    fh.close()
            except Exception:
                pass
            part_path.unlink(missing_ok=True)
            target.dest_path.unlink(missing_ok=True)
            raise

    async def download_media(
        self,
        client: Any,
        msg: Any,
        target_base: Path,
        *,
        progress_callback: Callable[[int, int], Any] | None = None,
        check_control: Callable[[], Awaitable[None]] | None = None,
    ) -> str | None:
        """Download via fast parallel chunks when eligible (>min_file_bytes), else `client.download_media()`."""
        target = self.is_eligible(client, msg)
        if target is not None:
            try:
                return await self.download_document_parallel(
                    client,
                    msg,
                    target_base,
                    progress_callback=progress_callback,
                    check_control=check_control,
                )
            except (asyncio.CancelledError, FileReferenceExpiredError, JobControlError):
                raise
            except Exception as exc:
                if isinstance(exc, OSError) and getattr(exc, "errno", None) == 28:  # ENOSPC
                    raise
                logger.info(
                    "FastDL fallback to standard download_media() for msg %s: %s",
                    getattr(msg, "id", "?"),
                    exc,
                )
                if self.log_cb:
                    await self.log_cb(
                        f"[FastDL] Fallback to standard download for msg {getattr(msg, 'id', '?')}: {exc}"
                    )

        if check_control:
            await check_control()
        return await client.download_media(
            msg,
            file=str(target_base),
            progress_callback=progress_callback,
        )


class FastTelegramUploader(_PooledSenderTransfer):
    """Pooled multi-connection 512 KB chunk uploader (`SaveBigFilePartRequest`) for >10 MB volumes."""

    _log_tag = "[FastUL]"

    def __init__(
        self,
        *,
        connections_per_file: int = 4,
        min_file_bytes: int = 10 * 1024 * 1024,
        max_total_senders: int | None = None,
        chunk_size: int = CHUNK_SIZE_BYTES,
        log_cb: Callable[[str], Awaitable[None]] | None = None,
        sender_factory: Callable[[Any, int], Awaitable[Any]] | None = None,
    ) -> None:
        super().__init__(
            connections_per_file=connections_per_file,
            min_file_bytes=min_file_bytes,
            max_total_senders=max_total_senders,
            chunk_size=chunk_size,
            log_cb=log_cb,
            sender_factory=sender_factory,
        )

    def is_eligible(self, client: Any, file_size: int) -> bool:
        """Return True when file exceeds >10 MiB threshold and parallel Home-DC connections are enabled."""
        if self.connections_per_file <= 1 or self._closed:
            return False
        threshold = max(int(self.min_file_bytes), BIG_FILE_MIN_BYTES)
        if int(file_size) <= threshold:
            return False
        if not self._has_client_primitives(client):
            return False
        home_dc = get_session_dc_id(client)
        if home_dc is None or home_dc <= 0:
            return False
        if self._sender_factory is None and getattr(getattr(client, "session", None), "auth_key", None) is None:
            return False
        return True

    async def upload_file_parallel(
        self,
        client: Any,
        file_path: Path,
        *,
        file_name: str | None = None,
        progress_callback: Callable[[int, int], Any] | None = None,
        check_control: Callable[[], Awaitable[None]] | None = None,
    ) -> types.InputFileBig:
        """Upload `file_path` in concurrent 512 KB parts via `SaveBigFilePartRequest` and return `InputFileBig`."""
        home_dc = get_session_dc_id(client)
        if not home_dc:
            raise FallbackToStandardUpload("Session home DC ID unavailable.")

        total_size = int(file_path.stat().st_size)
        if total_size <= BIG_FILE_MIN_BYTES:
            raise FallbackToStandardUpload(
                f"File size {total_size} <= {BIG_FILE_MIN_BYTES} bytes must use standard SaveFilePart."
            )

        await self._sync_pool_with_session(client)

        chunk_size = self.chunk_size
        total_parts = math.ceil(total_size / chunk_size)
        file_id = telethon_helpers.generate_random_long()
        out_name = (file_name or file_path.name).strip() or file_path.name
        n_workers = max(1, min(self.connections_per_file, total_parts, self.max_total_senders))

        next_part = 0
        bytes_uploaded = 0
        confirmed_parts: set[int] = set()

        fh = file_path.open("rb")
        try:
            async def _worker() -> None:
                nonlocal next_part, bytes_uploaded
                sender = await self._borrow_sender(client, home_dc)
                broken = False
                try:
                    while True:
                        if check_control:
                            await check_control()
                        await self._wait_if_flood_paused(check_control)

                        if next_part >= total_parts:
                            return
                        part_idx = next_part
                        next_part += 1

                        offset = part_idx * chunk_size
                        fh.seek(offset)
                        part_bytes = fh.read(chunk_size)
                        if not part_bytes or (part_idx < total_parts - 1 and len(part_bytes) != chunk_size):
                            raise FallbackToStandardUpload(
                                f"Unexpected short read on part {part_idx} ({len(part_bytes)} bytes)."
                            )

                        req = functions.upload.SaveBigFilePartRequest(
                            file_id=file_id,
                            file_part=part_idx,
                            file_total_parts=total_parts,
                            bytes=part_bytes,
                        )

                        part_ok = False
                        for attempt in range(4):
                            if check_control:
                                await check_control()
                            await self._wait_if_flood_paused(check_control)

                            in_rpc = False
                            try:
                                in_rpc = True
                                ok = await asyncio.wait_for(
                                    client._call(sender, req),
                                    timeout=45.0,
                                )
                                in_rpc = False
                                if not ok:
                                    broken = True
                                    logger.info("SaveBigFilePartRequest returned falsy for part %d (attempt %d/4)", part_idx, attempt + 1)
                                    if attempt >= 3:
                                        raise FallbackToStandardUpload(
                                            f"SaveBigFilePartRequest returned falsy for part {part_idx} after retries."
                                        )
                                    await self._release_sender(home_dc, sender, broken=True)
                                    broken = False
                                    sender = await self._borrow_sender(client, home_dc)
                                    await asyncio.sleep(1.0 * (attempt + 1))
                                    continue
                                part_ok = True
                                break
                            except FloodWaitError as fw:
                                in_rpc = False
                                await self._note_flood_wait(getattr(fw, "seconds", 5), home_dc)
                                if attempt >= 3:
                                    raise
                            except (FallbackToStandardTransfer, asyncio.CancelledError, JobControlError) as exc:
                                if isinstance(exc, asyncio.CancelledError) and in_rpc:
                                    broken = True
                                raise
                            except Exception as exc:
                                in_rpc = False
                                err_name = type(exc).__name__
                                broken = True
                                if attempt >= 3:
                                    raise FallbackToStandardUpload(
                                        f"Part {part_idx} failed after retries: {err_name}: {exc}"
                                    ) from exc
                                await self._release_sender(home_dc, sender, broken=True)
                                broken = False
                                sender = await self._borrow_sender(client, home_dc)
                                await asyncio.sleep(1.0 * (attempt + 1))

                        if not part_ok:
                            raise FallbackToStandardUpload(f"Part {part_idx} was not confirmed by Telegram.")

                        if part_idx not in confirmed_parts:
                            confirmed_parts.add(part_idx)
                            bytes_uploaded += len(part_bytes)
                        if progress_callback:
                            cb_res = progress_callback(bytes_uploaded, total_size)
                            if asyncio.iscoroutine(cb_res):
                                await cb_res
                except BaseException as exc:
                    if not isinstance(exc, asyncio.CancelledError):
                        broken = True
                    raise
                finally:
                    await self._release_sender(home_dc, sender, broken=broken)

            tasks = [asyncio.create_task(_worker()) for _ in range(n_workers)]
            try:
                await asyncio.gather(*tasks)
            except BaseException:
                for t in tasks:
                    if not t.done():
                        t.cancel()
                await asyncio.gather(*tasks, return_exceptions=True)
                raise

            if len(confirmed_parts) != total_parts or bytes_uploaded != total_size:
                missing_idx = next((i for i in range(total_parts) if i not in confirmed_parts), None)
                raise FallbackToStandardUpload(
                    f"Upload count mismatch ({bytes_uploaded}/{total_size} bytes, {len(confirmed_parts)}/{total_parts} parts confirmed; first missing={missing_idx})."
                )
            for idx_chk in range(total_parts):
                if idx_chk not in confirmed_parts:
                    raise FallbackToStandardUpload(f"Missing confirmed upload part {idx_chk}/{total_parts}.")

            return types.InputFileBig(id=file_id, parts=total_parts, name=out_name)
        finally:
            try:
                if not fh.closed:
                    fh.close()
            except Exception:
                pass

    async def upload_file(
        self,
        client: Any,
        file_path: Path,
        *,
        file_name: str | None = None,
        progress_callback: Callable[[int, int], Any] | None = None,
        check_control: Callable[[], Awaitable[None]] | None = None,
    ) -> Any:
        """Upload via fast parallel parts when eligible (>min_file_bytes), else fall back to `client.upload_file`."""
        total_size = int(file_path.stat().st_size)
        out_name = (file_name or file_path.name).strip() or file_path.name
        if self.is_eligible(client, total_size):
            try:
                return await self.upload_file_parallel(
                    client,
                    file_path,
                    file_name=out_name,
                    progress_callback=progress_callback,
                    check_control=check_control,
                )
            except (asyncio.CancelledError, FloodWaitError, JobControlError):
                raise
            except Exception as exc:
                if isinstance(exc, OSError) and getattr(exc, "errno", None) == 28:  # ENOSPC
                    raise
                logger.info("FastUL fallback to standard upload_file() for %s: %s", out_name, exc)
                if self.log_cb:
                    await self.log_cb(f"[FastUL] Fallback to standard upload for {out_name}: {exc}")

        if hasattr(client, "upload_file"):
            if check_control:
                await check_control()
            return await client.upload_file(
                str(file_path),
                part_size_kb=512,
                file_size=total_size,
                file_name=out_name,
                progress_callback=progress_callback,
            )
        return None
