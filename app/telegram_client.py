"""Shared singleton Telethon session manager with reference-counted async leases."""

from __future__ import annotations

import asyncio
from contextlib import asynccontextmanager
from contextvars import ContextVar
from dataclasses import replace
from typing import Any, AsyncIterator

from telethon import TelegramClient as _TelethonClient, functions

from app.config import Settings
from app.transfer_log import rpc_context
from app.telegram_flood import current_budget


async def retire_exported_sender(client: Any, dc_id: int, *, expected: Any = None) -> bool:
    """Evict idle Telethon transports only. Returns are indexed by DC, not sender."""
    borrowed = getattr(client, "_borrowed_senders", None)
    lock = getattr(client, "_borrow_sender_lock", None)
    if not isinstance(borrowed, dict) or lock is None:
        return False
    async with lock:
        entry = borrowed.get(dc_id)
        if entry is None:
            return True
        state, sender = entry
        if expected is not None and sender is not expected:
            return True
        if getattr(state, "_n", None) != 0:
            sender._archiver_retiring = True
            return False
        del borrowed[dc_id]
    try:
        await asyncio.wait_for(sender.disconnect(), timeout=5)
    except (TimeoutError, ConnectionError):
        pass  # Unreachable transport is already out of the cache.
    return True


class TelegramClient(_TelethonClient):
    """Return Telethon 1.46 download borrows even on RPC failure or cancellation."""

    _file_streams: ContextVar[list[Any] | None] = ContextVar("file_streams", default=None)

    @_TelethonClient.flood_sleep_threshold.getter
    def flood_sleep_threshold(self):
        # Telethon 1.46 checks this property again after an RPC failure, ignoring
        # the per-call threshold. Never mutate the shared client's setting.
        context = rpc_context.get()
        if context and context.get("transfer_mode"):
            return 0
        return super().flood_sleep_threshold

    async def _call(self, sender, request, ordered=False, flood_sleep_threshold=None):
        # Standard Telethon owns the open file and its iterator. Retry only the
        # current request here. Fast transfers wrap their own 45s RPC timeout.
        call = super()._call
        context = rpc_context.get()
        budget = current_budget()
        if (budget and context and context.get("transfer_mode") == "standard"
                and isinstance(request, functions.upload.GetFileRequest)):
            dc = getattr(sender, "dc_id", None) or context.get("dc_id") or self.session.dc_id
            return await budget.call(dc, request, lambda: call(sender, request, ordered, flood_sleep_threshold))
        return await call(sender, request, ordered, flood_sleep_threshold)

    async def _return_exported_sender(self, sender: Any) -> None:
        await super()._return_exported_sender(sender)
        if getattr(sender, "_archiver_retiring", False):
            await retire_exported_sender(self, sender.dc_id, expected=sender)

    def _iter_download(self, *args: Any, **kwargs: Any) -> Any:
        stream = super()._iter_download(*args, **kwargs)
        streams = self._file_streams.get()
        if streams is not None:
            streams.append(stream)
        return stream

    async def _download_file(self, *args: Any, **kwargs: Any) -> Any:
        # Telethon closes the output file in finally, but only returns the
        # exported sender on iterator exhaustion. Keep concurrent calls isolated.
        # Telethon otherwise defaults to 128/256 KiB for most documents.
        # Preserve explicit sizes, CDN redirects and unrelated client calls.
        context = rpc_context.get()
        if (current_budget() and context and context.get("transfer_mode") == "standard"
                and len(args) < 3 and kwargs.get("part_size_kb") is None
                and not kwargs.get("cdn_redirect")):
            kwargs["part_size_kb"] = 512
        streams: list[Any] = []
        token = self._file_streams.set(streams)
        try:
            return await super()._download_file(*args, **kwargs)
        finally:
            self._file_streams.reset(token)
            for stream in streams:
                if getattr(stream, "_sender", None) is not None:
                    await stream.close()


class TelegramSessionManager:
    """Manages one singleton TelegramClient across concurrent worker lanes using async leases."""

    def __init__(self, settings: Settings, *, disconnect_on_idle: bool = True):
        self._settings = settings
        self._conn_lock = asyncio.Lock()
        self._lock = asyncio.Lock()  # Exclusive lock used only when acquire(exclusive=True)
        self._client: TelegramClient | None = None
        self._owner_task: asyncio.Task[Any] | None = None
        self._depth: int = 0
        self._active_leases: int = 0
        self._disconnect_on_idle = disconnect_on_idle

    @property
    def active_leases(self) -> int:
        return self._active_leases

    def configure_api(self, api_id: int, api_hash: str) -> None:
        if self._client is not None:
            raise RuntimeError("Disconnect Telegram before configuration.")
        self._settings = replace(self._settings, api_id=api_id, api_hash=api_hash)

    @asynccontextmanager
    async def sign_in_client(self, credentials: tuple[int, str] | None):
        """Serialize onboarding with lease admission and never disturb an active job."""
        async with self._conn_lock:
            if self._active_leases:
                raise RuntimeError("Telegram is busy.")
            if credentials and credentials != (self._settings.api_id, self._settings.api_hash):
                if self._client:
                    await self._client.disconnect()
                    self._client = None
                self.configure_api(*credentials)
            if self._client is None:
                self._client = self._build_client()
            if not self._client.is_connected():
                await asyncio.wait_for(self._client.connect(), timeout=30)
            try:
                yield self._client
            finally:
                if self._disconnect_on_idle and self._client.is_connected():
                    await asyncio.wait_for(self._client.disconnect(), timeout=10)

    def _build_client(self) -> TelegramClient:
        if not self._settings.api_id or not self._settings.api_hash:
            raise RuntimeError("Open Telegram Channels and select Connect Telegram first.")
        return TelegramClient(
            str(self._settings.session_path),
            self._settings.api_id,
            self._settings.api_hash,
            connection_retries=5,
            retry_delay=3,
            timeout=30,
            request_retries=5,
        )

    async def _ensure_connected_locked(self) -> TelegramClient:
        if self._client is None:
            self._client = self._build_client()
        if not self._client.is_connected():
            await asyncio.wait_for(self._client.connect(), timeout=30.0)
        if not await asyncio.wait_for(self._client.is_user_authorized(), timeout=30.0):
            raise RuntimeError(
                "Telegram session is not authorized. Use Connect Telegram in Telegram Channels."
            )
        return self._client

    @asynccontextmanager
    async def acquire(self, *, exclusive: bool = False) -> AsyncIterator[TelegramClient]:
        """Acquire a lease on the single shared TelegramClient.

        Default (`exclusive=False`) allows multiple concurrent lanes (e.g., Telegram channel DL
        and External lane upload) to share one connected `TelegramClient` without opening duplicate
        `.session` SQLite handles or disconnecting while another lease is active.
        Passing `exclusive=True` serializes callers with same-task re-entrancy.
        """
        cur_task = asyncio.current_task()
        reentrant_excl = False
        acquired_excl = False
        if exclusive:
            reentrant_excl = (
                cur_task is not None
                and self._owner_task is cur_task
                and self._lock.locked()
                and self._depth > 0
            )
            if not reentrant_excl:
                await self._lock.acquire()
                self._owner_task = cur_task
                acquired_excl = True
            self._depth += 1

        lease_counted = False
        try:
            async with self._conn_lock:
                client = await self._ensure_connected_locked()
                self._active_leases += 1
                lease_counted = True
            yield client
        finally:
            if lease_counted:
                async with self._conn_lock:
                    self._active_leases = max(0, self._active_leases - 1)
                    if (
                        self._active_leases == 0
                        and self._disconnect_on_idle
                        and self._client is not None
                    ):
                        try:
                            if self._client.is_connected():
                                await asyncio.wait_for(self._client.disconnect(), timeout=10.0)
                        except Exception:
                            pass
            if exclusive:
                self._depth -= 1
                if self._depth <= 0:
                    self._depth = 0
                    if acquired_excl or self._owner_task is cur_task:
                        self._owner_task = None
                    if self._lock.locked():
                        self._lock.release()

    async def reconnect_active_client(self, *, force: bool = False) -> TelegramClient:
        """Reconnect the shared client safely, without yanking an active sibling lane's healthy socket."""
        async with self._conn_lock:
            if (
                self._active_leases > 1
                and not force
                and self._client is not None
                and self._client.is_connected()
            ):
                return self._client

            if self._client is not None:
                try:
                    await asyncio.wait_for(self._client.disconnect(), timeout=10.0)
                except Exception:
                    pass
            if self._client is None:
                self._client = self._build_client()
            await asyncio.wait_for(self._client.connect(), timeout=30.0)
            if not await asyncio.wait_for(self._client.is_user_authorized(), timeout=30.0):
                raise RuntimeError(
                    "Telegram session is not authorized after reconnect."
                )
            return self._client

    async def close(self, *, force: bool = True) -> None:
        """Disconnect the shared client cleanly on shutdown (or when idle)."""
        async with self._conn_lock:
            if not force and self._active_leases > 0:
                return
            self._active_leases = 0
            self._depth = 0
            self._owner_task = None
            if self._client is not None:
                try:
                    if self._client.is_connected():
                        await asyncio.wait_for(self._client.disconnect(), timeout=10.0)
                except Exception:
                    pass
                finally:
                    self._client = None


# Clean semantic alias for shared singleton pool usage
TelegramClientPool = TelegramSessionManager
