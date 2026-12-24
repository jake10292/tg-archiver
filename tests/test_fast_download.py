"""Tests for cryptg verification, Telegram DC diagnostics, and FastTelethon-style parallel chunk downloads."""

from __future__ import annotations

import asyncio
from datetime import datetime, timezone
from pathlib import Path
from types import SimpleNamespace
from typing import Any

import pytest
from telethon import types
from telethon.errors import FloodWaitError

from app.config import load_settings
from app.crypto import CryptoManager
from app.db import Database
from app.providers.base import JobContext
from app.providers.telegram import TelegramProvider
from app.telegram_fast_dl import (
    CHUNK_SIZE_BYTES,
    FastTelegramDownloader,
    collect_wave_media_dcs,
    is_cryptg_active,
)
from tests.test_db_migration import _make_settings


class _FakeSender:
    def __init__(self, dc_id: int) -> None:
        self.dc_id = dc_id
        self.connected = True
        self.disconnected = False

    def is_connected(self) -> bool:
        return self.connected and not self.disconnected

    async def disconnect(self) -> None:
        self.disconnected = True
        self.connected = False


class _FakeTelethonClient:
    """Mock Telethon client supporting fast parallel GetFileRequest + standard download_media fallback."""

    def __init__(
        self,
        *,
        payload: bytes,
        file_dc_id: int = 5,
        home_dc_id: int = 1,
        fail_mode: str = "",
        flood_once: bool = False,
        cancel_after_chunks: int = 0,
    ) -> None:
        self.payload = payload
        self.file_dc_id = file_dc_id
        self.session = SimpleNamespace(dc_id=home_dc_id, auth_key=b"fake-auth-key")
        self.fail_mode = fail_mode
        self.flood_once = flood_once
        self.cancel_after_chunks = cancel_after_chunks

        self.standard_downloads: list[str] = []
        self.active_calls = 0
        self.max_active_calls = 0
        self.chunk_calls = 0
        self._did_flood = False
        self.sender_dc_creations: list[int] = []
        self.created_senders: list[_FakeSender] = []

    def _get_kind_and_names(self, attrs: list[Any]) -> tuple[str, list[str]]:
        for a in attrs or []:
            if hasattr(a, "file_name") and a.file_name:
                return "document", [a.file_name]
        return "video", ["video.mp4"]

    def _get_proper_filename(
        self,
        file_base: str,
        _kind: str,
        extension: str,
        *,
        date: Any = None,
        possible_names: list[str] | None = None,
    ) -> str:
        ext = extension or ".mp4"
        return f"{file_base}{ext}"

    def make_sender_factory(self):
        async def _factory(_client: Any, dc_id: int) -> _FakeSender:
            self.sender_dc_creations.append(dc_id)
            s = _FakeSender(dc_id)
            self.created_senders.append(s)
            return s

        return _factory

    async def _call(self, _sender: Any, req: Any) -> Any:
        self.active_calls += 1
        self.max_active_calls = max(self.max_active_calls, self.active_calls)
        self.chunk_calls += 1
        call_num = self.chunk_calls
        try:
            # Delay early chunks longer to prove out-of-order completion writes at exact offsets
            offset = int(req.offset)
            limit = int(req.limit)
            await asyncio.sleep(0.03 if offset == 0 else 0.01)

            if self.cancel_after_chunks and call_num >= self.cancel_after_chunks:
                raise asyncio.CancelledError()
            if self.flood_once and not self._did_flood:
                self._did_flood = True
                err = FloodWaitError(request=None, capture=1)
                err.seconds = 0
                raise err
            if self.fail_mode == "cdn":
                return types.upload.FileCdnRedirect(
                    dc_id=2,
                    file_token=b"tok",
                    encryption_key=b"0" * 16,
                    encryption_iv=b"0" * 16,
                    file_hashes=[],
                )
            if self.fail_mode == "error":
                raise RuntimeError("Simulated fast chunk RPC failure")

            return types.upload.File(
                type=types.storage.FileMp4(),
                mtime=0,
                bytes=self.payload[offset : offset + limit],
            )
        finally:
            self.active_calls -= 1

    async def download_media(
        self,
        msg: Any,
        *,
        file: str,
        progress_callback: Any = None,
    ) -> str:
        out_path = f"{file}.mp4"
        Path(out_path).parent.mkdir(parents=True, exist_ok=True)
        Path(out_path).write_bytes(self.payload)
        self.standard_downloads.append(out_path)
        if progress_callback:
            res = progress_callback(len(self.payload), len(self.payload))
            if asyncio.iscoroutine(res):
                await res
        return out_path


def _make_doc_msg(msg_id: int, size_bytes: int, dc_id: int = 5, fname: str = "clip.mp4") -> Any:
    doc = types.Document(
        id=msg_id + 1000,
        access_hash=999,
        file_reference=b"ref",
        date=datetime(2026, 12, 9, 0, 0, tzinfo=timezone.utc),
        mime_type="video/mp4",
        size=size_bytes,
        dc_id=dc_id,
        attributes=[types.DocumentAttributeFilename(file_name=fname)],
    )
    media = types.MessageMediaDocument(document=doc)
    return SimpleNamespace(
        id=msg_id,
        date=datetime(2026, 12, 9, 0, 0, tzinfo=timezone.utc),
        media=media,
        document=doc,
        photo=None,
    )


def test_cryptg_active_and_config_defaults(tmp_path: Path) -> None:
    import cryptg  # noqa: F401

    assert is_cryptg_active() is True
    cfg = load_settings()
    assert cfg.tg_fast_download_connections >= 1
    assert cfg.tg_fast_download_min_mb >= 0.5

    default_cfg = _make_settings(tmp_path)
    assert default_cfg.tg_fast_download_connections == 4
    assert default_cfg.tg_fast_download_min_mb == 5.0


def test_parallel_chunk_download_out_of_order_pool_and_small_file_skip(tmp_path: Path) -> None:
    # 6.25 MB deterministic payload -> 13 chunks at 512 KB each (last chunk partial)
    size = 6 * 1024 * 1024 + 256 * 1024 + 123
    payload = bytes(((i * 31) % 256 for i in range(size)))
    client = _FakeTelethonClient(payload=payload, file_dc_id=5, home_dc_id=1)

    big_msg = _make_doc_msg(10, size_bytes=size, dc_id=5, fname="big_photography.mp4")
    small_payload = b"small-photo-bytes"
    small_msg = _make_doc_msg(11, size_bytes=len(small_payload), dc_id=5, fname="small.jpg")

    async def _run() -> None:
        dl = FastTelegramDownloader(
            connections_per_file=4,
            min_file_bytes=5 * 1024 * 1024,
            max_total_senders=4,
            sender_factory=client.make_sender_factory(),
        )
        progress_seen: list[tuple[int, int]] = []

        def _cb(done: int, total: int) -> None:
            progress_seen.append((done, total))

        try:
            saved_big = await dl.download_media(client, big_msg, tmp_path / "big_vid", progress_callback=_cb)
            assert saved_big is not None
            assert Path(saved_big).read_bytes() == payload
            assert client.standard_downloads == []
            # Proves parallel chunk execution occurred across multiple workers concurrently
            assert client.max_active_calls >= 2
            assert client.max_active_calls <= 4
            assert len(client.sender_dc_creations) <= 4
            assert progress_seen[-1] == (size, size)
            assert collect_wave_media_dcs([big_msg, small_msg]) == [5]

            # Small file bypasses fast chunk downloader cleanly
            client.payload = small_payload
            saved_small = await dl.download_media(client, small_msg, tmp_path / "small_img")
            assert saved_small is not None
            assert Path(saved_small).read_bytes() == small_payload
            assert len(client.standard_downloads) == 1

            # connections_per_file=1 disables parallel mode cleanly even for big files
            dl_disabled = FastTelegramDownloader(
                connections_per_file=1,
                min_file_bytes=5 * 1024 * 1024,
                sender_factory=client.make_sender_factory(),
            )
            client.payload = payload
            saved_seq = await dl_disabled.download_media(client, big_msg, tmp_path / "seq_vid")
            assert saved_seq is not None
            assert len(client.standard_downloads) == 2
        finally:
            await dl.close()

        assert client.created_senders and all(s.disconnected for s in client.created_senders)

    asyncio.run(_run())


def test_fast_download_floodwait_fallback_and_cancel_cleanup(tmp_path: Path) -> None:
    size = 6 * 1024 * 1024 + 512
    payload = b"X" * size
    big_msg = _make_doc_msg(20, size_bytes=size, dc_id=5)

    async def _run() -> None:
        # 1) FloodWait once -> recovers and completes cleanly via parallel path
        c_flood = _FakeTelethonClient(payload=payload, flood_once=True)
        dl1 = FastTelegramDownloader(
            connections_per_file=3,
            min_file_bytes=5 * 1024 * 1024,
            sender_factory=c_flood.make_sender_factory(),
        )
        try:
            out1 = await dl1.download_media(c_flood, big_msg, tmp_path / "flood_ok")
            assert Path(out1).read_bytes() == payload
            assert c_flood.standard_downloads == []
        finally:
            await dl1.close()

        # 2) CDN redirect or RPC error -> falls back cleanly to standard download_media() & cleans .part
        c_cdn = _FakeTelethonClient(payload=payload, fail_mode="cdn")
        logs: list[str] = []

        async def _log(m: str) -> None:
            logs.append(m)

        dl2 = FastTelegramDownloader(
            connections_per_file=4,
            min_file_bytes=5 * 1024 * 1024,
            log_cb=_log,
            sender_factory=c_cdn.make_sender_factory(),
        )
        try:
            out2 = await dl2.download_media(c_cdn, big_msg, tmp_path / "cdn_fb")
            assert Path(out2).read_bytes() == payload
            assert len(c_cdn.standard_downloads) == 1
            assert any("Fallback to standard download" in line for line in logs)
            assert not (tmp_path / "cdn_fb.mp4.part").exists()
        finally:
            await dl2.close()

        # 3) Cancellation cleans .part files & closes all senders without swallowing CancelledError
        c_cancel = _FakeTelethonClient(payload=payload, cancel_after_chunks=2)
        senders_made: list[_FakeSender] = []

        async def _track_sender(_c: Any, dc_id: int) -> _FakeSender:
            s = _FakeSender(dc_id)
            senders_made.append(s)
            return s

        dl3 = FastTelegramDownloader(
            connections_per_file=4,
            min_file_bytes=5 * 1024 * 1024,
            sender_factory=_track_sender,
        )
        with pytest.raises(asyncio.CancelledError):
            await dl3.download_media(c_cancel, big_msg, tmp_path / "canc_vid")
        await dl3.close()
        assert not (tmp_path / "canc_vid.mp4.part").exists()
        assert not (tmp_path / "canc_vid.mp4").exists()
        assert senders_made and all(s.disconnected for s in senders_made)

    asyncio.run(_run())


def test_sync_channel_logs_cryptg_and_dc_diagnostics(tmp_path: Path) -> None:
    cfg = _make_settings(tmp_path)
    db = Database(cfg.db_path, crypto=CryptoManager(cfg.app_encryption_key))
    db.init_schema()

    big_msg = _make_doc_msg(101, size_bytes=6 * 1024 * 1024, dc_id=5, fname="demo.mp4")
    big_msg.chat_id = -1001000000005
    big_msg.raw_text = "#CreatorDemo"
    big_msg.replies = None
    big_msg.action = None
    big_msg.sticker = None
    big_msg.gif = None

    class _SyncClient(_FakeTelethonClient):
        async def get_input_entity(self, target: Any) -> Any:
            return target

        async def get_entity(self, _target: Any) -> Any:
            return SimpleNamespace(title="Demo Ch", username="demo_ch", linked_chat_id=None)

        async def iter_messages(self, _ent: Any, **_kw: Any):
            yield big_msg

    client = _SyncClient(payload=b"Z" * big_msg.document.size, file_dc_id=5, home_dc_id=1)

    class _Mgr:
        def __init__(self, cl: Any) -> None:
            self._cl = cl

        def acquire(self):
            class _CM:
                async def __aenter__(_s):
                    return self._cl

                async def __aexit__(_s, *_a):
                    return None

            return _CM()

    provider = TelegramProvider()
    logs: list[str] = []

    async def _log(m: str) -> None:
        logs.append(m)

    async def _noop(*_a: Any, **_kw: Any) -> None:
        return None

    ctx = JobContext(
        job_id=77,
        settings=cfg,
        db=db,
        tg_manager=_Mgr(client),  # type: ignore[arg-type]
        staging_dir=cfg.staging_dir / "job_77",
        archive_dir=cfg.archive_dir / "job_77",
        destination="local",
        mode="standard",
        log=_log,
        emit_progress=_noop,
        check_control=_noop,
    )
    asyncio.run(provider.run_job(ctx, {"channel_id": -1001000000005, "smart_ai_assist": False}, None))
    assert any("[Perf] cryptg AES-IGE=ACTIVE | Session Home DC=1" in line for line in logs)
    assert any("[Perf] Channel Media DC(s)=[5] vs Home DC=1 (cross_dc=True)" in line for line in logs)


def test_create_sender_home_dc_vs_remote_dc_export_import(monkeypatch: pytest.MonkeyPatch) -> None:
    import app.telegram_fast_dl as fast_mod
    from telethon import functions

    created_senders: list[Any] = []

    class _MockMTProtoSender:
        def __init__(self, auth_key: Any, **_kw: Any) -> None:
            self.auth_key = auth_key
            self.connected_addrs: list[Any] = []
            self.sent_reqs: list[Any] = []
            self.disconnected = False
            created_senders.append(self)

        async def connect(self, conn: Any) -> None:
            self.connected_addrs.append(conn)

        async def send(self, req: Any) -> None:
            self.sent_reqs.append(req)

        async def disconnect(self) -> None:
            self.disconnected = True

    monkeypatch.setattr(fast_mod, "MTProtoSender", _MockMTProtoSender)

    exported_dcs: list[int] = []

    class _RealLikeClient:
        session = SimpleNamespace(dc_id=1, auth_key=b"home-auth-key")
        _log = {"telethon": None}
        _proxy = None
        _local_addr = None
        _init_request = functions.InitConnectionRequest(
            api_id=12345,
            device_model="x",
            system_version="1",
            app_version="1",
            lang_code="en",
            system_lang_code="en",
            lang_pack="",
            query=None,
        )

        def _connection(self, ip: str, port: int, dc_id: int, **_kw: Any) -> tuple[str, int, int]:
            return (ip, port, dc_id)

        async def _get_dc(self, dc_id: int) -> Any:
            return SimpleNamespace(id=dc_id, ip_address=f"10.0.0.{dc_id}", port=443)

        async def __call__(self, req: Any) -> Any:
            exported_dcs.append(int(req.dc_id))
            return SimpleNamespace(id=777, bytes=b"auth-import-bytes")

    dl = FastTelegramDownloader(connections_per_file=4)
    c = _RealLikeClient()

    async def _run() -> None:
        s_home = await dl._create_sender(c, 1)
        assert s_home.auth_key == b"home-auth-key"
        assert exported_dcs == []
        assert isinstance(s_home.sent_reqs[0].query.query, functions.help.GetConfigRequest)

        s_remote = await dl._create_sender(c, 5)
        assert s_remote.auth_key is None
        assert exported_dcs == [5]
        assert isinstance(s_remote.sent_reqs[0].query.query, functions.auth.ImportAuthorizationRequest)
        # Ensure _init_request on client wasn't mutated across sender creations
        assert c._init_request.query is None
        await dl.close()
        assert all(s.disconnected for s in created_senders)

    asyncio.run(_run())


def test_remote_dc_concurrent_pool_caches_single_auth_key_and_recovers_auth_bytes_invalid(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    import app.telegram_fast_dl as fast_mod
    from telethon import functions
    from telethon.errors import AuthBytesInvalidError

    created_senders: list[Any] = []
    import_attempts = 0
    evict_first_auth_error = True

    class _MockAuthorizedSender:
        def __init__(self, auth_key: Any, **_kw: Any) -> None:
            self.auth_key = auth_key
            self.sent_reqs: list[Any] = []
            self.disconnected = False
            created_senders.append(self)

        def is_connected(self) -> bool:
            return not self.disconnected

        async def connect(self, _conn: Any) -> None:
            return None

        async def send(self, req: Any) -> None:
            nonlocal import_attempts, evict_first_auth_error
            self.sent_reqs.append(req)
            inner = getattr(getattr(req, "query", None), "query", None)
            if isinstance(inner, functions.auth.ImportAuthorizationRequest):
                import_attempts += 1
                if evict_first_auth_error:
                    evict_first_auth_error = False
                    raise AuthBytesInvalidError(request=None)
                self.auth_key = b"cached-dc5-auth-key"

        async def disconnect(self) -> None:
            self.disconnected = True

    monkeypatch.setattr(fast_mod, "MTProtoSender", _MockAuthorizedSender)

    export_calls: list[int] = []

    class _ConcurrentRemoteClient:
        session = SimpleNamespace(dc_id=1, auth_key=b"home-auth-key")
        _log = {"telethon": None}
        _proxy = None
        _local_addr = None
        _init_request = functions.InitConnectionRequest(
            api_id=12345,
            device_model="x",
            system_version="1",
            app_version="1",
            lang_code="en",
            system_lang_code="en",
            lang_pack="",
            query=None,
        )

        def _connection(self, ip: str, port: int, dc_id: int, **_kw: Any) -> tuple[str, int, int]:
            return (ip, port, dc_id)

        async def _get_dc(self, dc_id: int) -> Any:
            return SimpleNamespace(id=dc_id, ip_address=f"10.0.0.{dc_id}", port=443)

        async def __call__(self, req: Any) -> Any:
            export_calls.append(int(req.dc_id))
            return SimpleNamespace(id=len(export_calls), bytes=f"bytes-{len(export_calls)}".encode())

    dl = FastTelegramDownloader(connections_per_file=4, max_total_senders=4)
    c = _ConcurrentRemoteClient()

    async def _run() -> None:
        # 4 concurrent workers borrowing senders for DC 5 concurrently:
        # first ImportAuthorization hits AuthBytesInvalidError -> evicts & retries -> succeeds with cached key,
        # and remaining 3 workers reuse that cached key via GetConfigRequest without duplicate Export/Import!
        senders = await asyncio.gather(*(dl._borrow_sender(c, 5) for _ in range(4)))
        assert len(senders) == 4
        assert export_calls == [5, 5]
        assert import_attempts == 2

        get_cfg_count = sum(
            1
            for s in created_senders
            for r in s.sent_reqs
            if isinstance(getattr(getattr(r, "query", None), "query", None), functions.help.GetConfigRequest)
        )
        assert get_cfg_count == 3
        for s in senders:
            assert s.auth_key == b"cached-dc5-auth-key"
            await dl._release_sender(5, s)

        await dl.close()

    asyncio.run(_run())

    # Also test Telethon _borrow_exported_sender shortcut path
    borrowed_calls: list[int] = []
    returned_senders: list[Any] = []
    created_senders.clear()

    class _BorrowClient(_ConcurrentRemoteClient):
        async def _borrow_exported_sender(self, dc_id: int) -> Any:
            borrowed_calls.append(dc_id)
            return SimpleNamespace(dc_id=dc_id, auth_key=b"telethon-borrowed-dc5-key")

        async def _return_exported_sender(self, sender: Any) -> None:
            returned_senders.append(sender)

    dl2 = FastTelegramDownloader(connections_per_file=4, max_total_senders=4)
    c2 = _BorrowClient()

    async def _run2() -> None:
        s_list = await asyncio.gather(*(dl2._borrow_sender(c2, 5) for _ in range(4)))
        assert borrowed_calls == [5]
        assert len(returned_senders) == 1
        assert all(s.auth_key == b"telethon-borrowed-dc5-key" for s in s_list)
        for s in s_list:
            await dl2._release_sender(5, s)
        await dl2.close()

    asyncio.run(_run2())
