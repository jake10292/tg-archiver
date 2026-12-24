"""Tests for FastTelegramUploader 512 KB parallel uploads, watchdog integration, FloodWait, fallback, and cancel."""

from __future__ import annotations

import asyncio
import dataclasses
from datetime import datetime, timezone
from pathlib import Path
from types import SimpleNamespace
from typing import Any

import pytest
from telethon import types
from telethon.errors import FloodWaitError

import app.archiver_core as archiver_core
from app.archiver_core import StagedBundle, pack_upload_and_record, upload_volume_with_watchdog
from app.config import load_settings
from app.crypto import CryptoManager
from app.db import Database
from app.providers.base import JobContext
from app.providers.telegram import TelegramProvider
from app.telegram_fast_dl import FastTelegramUploader
from tests.test_db_migration import _make_settings


class _FakeUploadSender:
    def __init__(self, dc_id: int) -> None:
        self.dc_id = dc_id
        self.connected = True
        self.disconnected = False

    def is_connected(self) -> bool:
        return self.connected and not self.disconnected

    async def disconnect(self) -> None:
        self.disconnected = True
        self.connected = False


class _FakeUploadTelethonClient:
    """Mock Telethon client supporting SaveBigFilePartRequest, fallback upload_file, and send_file."""

    def __init__(
        self,
        *,
        home_dc_id: int = 2,
        fail_rpc: bool = False,
        flood_once: bool = False,
        cancel_after_parts: int = 0,
    ) -> None:
        self.session = SimpleNamespace(dc_id=home_dc_id, auth_key=b"home-dc-auth-key")
        self.fail_rpc = fail_rpc
        self.flood_once = flood_once
        self.cancel_after_parts = cancel_after_parts

        self.parts_by_index: dict[int, bytes] = {}
        self.seen_file_ids: set[int] = set()
        self.seen_total_parts: set[int] = set()
        self.active_calls = 0
        self.max_active_calls = 0
        self.part_calls = 0
        self._did_flood = False
        self.standard_uploads: list[tuple[str, str | None]] = []
        self.sent_files: list[dict[str, Any]] = []
        self.forward_calls: list[dict[str, Any]] = []
        self.created_senders: list[_FakeUploadSender] = []
        self.export_auth_calls = 0

    def make_sender_factory(self):
        async def _factory(_client: Any, dc_id: int) -> _FakeUploadSender:
            s = _FakeUploadSender(dc_id)
            self.created_senders.append(s)
            return s

        return _factory

    async def get_input_entity(self, target: Any) -> Any:
        return target

    async def __call__(self, req: Any) -> Any:
        self.export_auth_calls += 1
        return SimpleNamespace(id=1, bytes=b"unused")

    async def _call(self, _sender: Any, req: Any) -> bool:
        self.active_calls += 1
        self.max_active_calls = max(self.max_active_calls, self.active_calls)
        self.part_calls += 1
        call_num = self.part_calls
        try:
            await asyncio.sleep(0.02 if req.file_part == 0 else 0.008)
            if self.cancel_after_parts and call_num >= self.cancel_after_parts:
                raise asyncio.CancelledError()
            if self.flood_once and not self._did_flood:
                self._did_flood = True
                err = FloodWaitError(request=None, capture=1)
                err.seconds = 0
                raise err
            if self.fail_rpc:
                raise RuntimeError("Simulated part upload RPC error")

            self.seen_file_ids.add(int(req.file_id))
            self.seen_total_parts.add(int(req.file_total_parts))
            self.parts_by_index[int(req.file_part)] = bytes(req.bytes)
            return True
        finally:
            self.active_calls -= 1

    async def upload_file(
        self,
        file: str,
        *,
        part_size_kb: int = 512,
        file_size: int | None = None,
        file_name: str | None = None,
        progress_callback: Any = None,
    ) -> types.InputFile:
        size = Path(file).stat().st_size
        self.standard_uploads.append((str(file), file_name))
        if progress_callback:
            progress_callback(size, size)
        return types.InputFile(id=123456, parts=1, name=file_name or Path(file).name, md5_checksum="abc")

    async def send_file(
        self,
        entity: Any,
        file: Any,
        *,
        force_document: bool = False,
        part_size_kb: int = 512,
        caption: str = "",
        progress_callback: Any = None,
    ) -> Any:
        self.sent_files.append(
            {
                "entity": entity,
                "file": file,
                "force_document": force_document,
                "part_size_kb": part_size_kb,
                "caption": caption,
            }
        )
        return SimpleNamespace(id=888)

    async def forward_messages(
        self,
        entity: Any,
        messages: list[int] | int,
        *,
        from_peer: int | None = None,
        drop_author: bool = False,
    ) -> list[Any]:
        ids = [int(messages)] if isinstance(messages, int) else [int(m) for m in messages]
        self.forward_calls.append({"entity": entity, "ids": ids, "from_peer": from_peer, "drop_author": drop_author})
        return [SimpleNamespace(id=9900 + i) for i, _m in enumerate(ids, start=1)]


def test_fast_upload_config_and_perf_log(tmp_path: Path) -> None:
    cfg = load_settings()
    assert 1 <= cfg.tg_fast_upload_connections <= 8
    assert cfg.tg_fast_upload_min_mb >= 10.0

    default_cfg = _make_settings(tmp_path)
    assert default_cfg.tg_fast_upload_connections == 4
    assert default_cfg.tg_fast_upload_min_mb == 10.0

    db = Database(default_cfg.db_path, crypto=CryptoManager(default_cfg.app_encryption_key))
    db.init_schema()

    class _SyncStub:
        session = SimpleNamespace(dc_id=1, auth_key=b"k")

        async def get_input_entity(self, target: Any) -> Any:
            return target

        async def get_entity(self, _t: Any) -> Any:
            return SimpleNamespace(title="T", username="t", linked_chat_id=None)

        async def iter_messages(self, _ent: Any, **_kw: Any):
            if False:
                yield None

    class _Mgr:
        def acquire(self):
            class _CM:
                async def __aenter__(_s):
                    return _SyncStub()

                async def __aexit__(_s, *_a):
                    return None

            return _CM()

    logs: list[str] = []

    async def _log(m: str) -> None:
        logs.append(m)

    async def _noop(*_a: Any, **_kw: Any) -> None:
        return None

    ctx = JobContext(
        job_id=51,
        settings=default_cfg,
        db=db,
        tg_manager=_Mgr(),  # type: ignore[arg-type]
        staging_dir=default_cfg.staging_dir / "job_51",
        archive_dir=default_cfg.archive_dir / "job_51",
        destination="local",
        mode="standard",
        log=_log,
        emit_progress=_noop,
        check_control=_noop,
    )
    asyncio.run(TelegramProvider().run_job(ctx, {"channel_id": -1001000000005, "smart_ai_assist": False}, None))
    assert any("Fast Parallel UL=4 senders/vol (>10 MB, 512 KB parts)" in line for line in logs)


def test_fast_uploader_512kb_parts_input_file_big_and_progress(tmp_path: Path) -> None:
    # 10.5 MB + 321 bytes -> 22 parts at 512 KB
    total_size = 10 * 1024 * 1024 + 512 * 1024 + 321
    payload = bytes(((i * 19 + 7) % 256 for i in range(total_size)))
    vol_path = tmp_path / "backup_0100.7z"
    vol_path.write_bytes(payload)

    client = _FakeUploadTelethonClient(home_dc_id=2)

    async def _run() -> None:
        up = FastTelegramUploader(
            connections_per_file=4,
            min_file_bytes=10 * 1024 * 1024,
            max_total_senders=4,
            sender_factory=client.make_sender_factory(),
        )
        progress: list[tuple[int, int]] = []
        try:
            handle = await up.upload_file(
                client,
                vol_path,
                progress_callback=lambda done, tot: progress.append((done, tot)),
            )
            assert isinstance(handle, types.InputFileBig)
            assert handle.parts == 22
            assert handle.name == "backup_0100.7z"
            assert len(client.seen_file_ids) == 1
            assert client.seen_total_parts == {22}
            assert len(client.parts_by_index) == 22
            reassembled = b"".join(client.parts_by_index[idx] for idx in range(22))
            assert reassembled == payload
            assert client.max_active_calls >= 2
            assert client.max_active_calls <= 4
            assert client.export_auth_calls == 0
            assert client.standard_uploads == []
            assert progress[-1] == (total_size, total_size)
        finally:
            await up.close()

        assert client.created_senders and all(s.disconnected for s in client.created_senders)

    asyncio.run(_run())


def test_fast_uploader_small_file_and_single_conn_bypass(tmp_path: Path) -> None:
    small_vol = tmp_path / "small_0001.7z"
    small_vol.write_bytes(b"S" * (2 * 1024 * 1024))
    big_vol = tmp_path / "big_0001.7z"
    big_vol.write_bytes(b"B" * (10 * 1024 * 1024 + 5000))

    client = _FakeUploadTelethonClient()

    async def _run() -> None:
        up_default = FastTelegramUploader(
            connections_per_file=4,
            min_file_bytes=10 * 1024 * 1024,
            sender_factory=client.make_sender_factory(),
        )
        # Small <= 10 MB file skips parallel path cleanly
        h_small = await up_default.upload_file(client, small_vol)
        assert isinstance(h_small, types.InputFile)
        assert client.part_calls == 0
        assert len(client.standard_uploads) == 1
        await up_default.close()

        # connections=1 disables parallel mode even for >10 MB files
        up_seq = FastTelegramUploader(
            connections_per_file=1,
            min_file_bytes=10 * 1024 * 1024,
            sender_factory=client.make_sender_factory(),
        )
        h_seq = await up_seq.upload_file(client, big_vol)
        assert isinstance(h_seq, types.InputFile)
        assert client.part_calls == 0
        assert len(client.standard_uploads) == 2
        await up_seq.close()

    asyncio.run(_run())


def test_fast_uploader_floodwait_fallback_and_cancel_cleanup(tmp_path: Path) -> None:
    size = 10 * 1024 * 1024 + 65536
    payload = b"Y" * size
    vol_path = tmp_path / "vol_test.7z"
    vol_path.write_bytes(payload)

    async def _run() -> None:
        # 1) FloodWait recovers cleanly
        c_flood = _FakeUploadTelethonClient(flood_once=True)
        up1 = FastTelegramUploader(
            connections_per_file=3,
            min_file_bytes=10 * 1024 * 1024,
            sender_factory=c_flood.make_sender_factory(),
        )
        try:
            h1 = await up1.upload_file(c_flood, vol_path)
            assert isinstance(h1, types.InputFileBig)
            assert len(c_flood.parts_by_index) == 21
            assert c_flood.standard_uploads == []
        finally:
            await up1.close()

        # 2) Unexpected RPC failure falls back cleanly to standard client.upload_file
        c_err = _FakeUploadTelethonClient(fail_rpc=True)
        logs: list[str] = []

        async def _log(m: str) -> None:
            logs.append(m)

        up2 = FastTelegramUploader(
            connections_per_file=4,
            min_file_bytes=10 * 1024 * 1024,
            log_cb=_log,
            sender_factory=c_err.make_sender_factory(),
        )
        try:
            h2 = await up2.upload_file(c_err, vol_path)
            assert isinstance(h2, types.InputFile)
            assert len(c_err.standard_uploads) == 1
            assert any("Fallback to standard upload" in line for line in logs)
        finally:
            await up2.close()

        # 3) Cancellation does NOT fall back and disconnects all pooled senders
        c_cancel = _FakeUploadTelethonClient(cancel_after_parts=3)
        up3 = FastTelegramUploader(
            connections_per_file=4,
            min_file_bytes=10 * 1024 * 1024,
            sender_factory=c_cancel.make_sender_factory(),
        )
        with pytest.raises(asyncio.CancelledError):
            await up3.upload_file(c_cancel, vol_path)
        await up3.close()
        assert c_cancel.standard_uploads == []
        assert c_cancel.created_senders and all(s.disconnected for s in c_cancel.created_senders)

    asyncio.run(_run())


def test_upload_volume_with_watchdog_and_pack_mirror_with_fast_uploader(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    vol = tmp_path / "backup_0042.7z"
    vol.write_bytes(b"Z" * (10 * 1024 * 1024 + 4096))

    client = _FakeUploadTelethonClient(home_dc_id=1)

    class _FakeMgr:
        async def reconnect_active_client(self) -> Any:
            return client

    logs: list[str] = []
    prog_events: list[dict[str, Any]] = []

    async def _log(m: str) -> None:
        logs.append(m)

    async def _prog(p: dict[str, Any]) -> None:
        prog_events.append(p)

    fast_up = FastTelegramUploader(
        connections_per_file=4,
        min_file_bytes=10 * 1024 * 1024,
        log_cb=_log,
        sender_factory=client.make_sender_factory(),
    )

    async def _run_watchdog() -> Any:
        try:
            return await upload_volume_with_watchdog(
                client=client,
                tg_manager=_FakeMgr(),
                backup_channel=-1001000000007,
                vol=vol,
                batch_num=42,
                vol_index=1,
                vol_total=1,
                log_cb=_log,
                progress_cb=_prog,
                stall_timeout_sec=30.0,
                fast_uploader=fast_up,
            )
        finally:
            await fast_up.close()

    sent_msg, _c = asyncio.run(_run_watchdog())
    assert sent_msg.id == 888
    assert len(client.sent_files) == 1
    sent_call = client.sent_files[0]
    assert isinstance(sent_call["file"], types.InputFileBig)
    assert sent_call["force_document"] is True
    assert sent_call["caption"] == "Batch #0042 (backup_0042.7z)"
    assert any("4x parallel 512 KB parts" in line for line in logs)
    assert any(e.get("percent") == 100.0 for e in prog_events)
    assert all(s.disconnected for s in client.created_senders)

    # Full pack_upload_and_record preserves auto-mirroring with drop_author=True
    cfg = dataclasses.replace(_make_settings(tmp_path), tg_fast_upload_connections=4, tg_fast_upload_min_mb=10.0)
    db = Database(cfg.db_path, crypto=CryptoManager(cfg.app_encryption_key))
    db.init_schema()
    db.save_mirror_settings(enabled=True, channel_id="-1009988776655")

    staged = cfg.staging_dir / "bundle_up"
    set_dir = staged / "Studio Demo"
    set_dir.mkdir(parents=True, exist_ok=True)
    (set_dir / "photo.jpg").write_bytes(b"img")

    async def _fake_pack_async(_exe: str, _src: Path, archive_base: Path, _pw: str, _split: int) -> list[Path]:
        archive_base.parent.mkdir(parents=True, exist_ok=True)
        archive_base.write_bytes(b"Q" * 1024)  # small file path in batch test
        return [archive_base]

    monkeypatch.setattr(archiver_core, "find_7zip_exe", lambda: "/usr/bin/7z")
    monkeypatch.setattr(archiver_core, "run_7zip_pack_async", _fake_pack_async)
    monkeypatch.setattr(archiver_core, "export_master_index_csv", lambda *_a, **_kw: None)

    c_batch = _FakeUploadTelethonClient(home_dc_id=1)

    async def _get_input_entity(target: Any) -> Any:
        return SimpleNamespace(id=abs(int(str(target).removeprefix("-100"))) if str(target).startswith("-100") else 1)

    async def _get_entity(target: Any) -> Any:
        return SimpleNamespace(id=9988776655, title="Mirror Dest", username=None, megagroup=False, broadcast=True)

    c_batch.get_input_entity = _get_input_entity  # type: ignore[attr-defined]
    c_batch.get_entity = _get_entity  # type: ignore[attr-defined]

    class _BatchMgr:
        def acquire(self):
            class _CM:
                async def __aenter__(_s):
                    return c_batch

                async def __aexit__(_s, *_a):
                    return None

            return _CM()

    bundle = StagedBundle(
        folder_name="Studio Demo",
        staging_path=set_dir,
        source_site="telegram",
        post_date="2026-12-09T02:00:00+00:00",
        first_msg_id=12,
        last_msg_id=12,
        file_count=1,
        caption="Studio Demo",
        creator_name="Studio Demo",
    )
    res = asyncio.run(
        pack_upload_and_record(
            settings=cfg,
            db=db,
            tg_manager=_BatchMgr(),  # type: ignore[arg-type]
            staging_dir=staged,
            archive_dir=cfg.archive_dir,
            bundles=[bundle],
            client=c_batch,
        )
    )
    assert len(res["volumes"]) == 1
    assert c_batch.forward_calls and c_batch.forward_calls[0]["drop_author"] is True


def test_fast_uploader_falsy_part_retry_exact_10mib_and_session_reset(tmp_path: Path) -> None:
    # 1) Exact 10 MiB boundary (10 * 1024 * 1024) must bypass InputFileBig and use standard upload_file
    exact_10m = tmp_path / "exact_10m.7z"
    exact_10m.write_bytes(b"E" * (10 * 1024 * 1024))
    c_boundary = _FakeUploadTelethonClient(home_dc_id=1)

    # 2) 10 MiB + 1 byte -> uses SaveBigFilePartRequest, and falsy SaveBigFilePartRequest retries that part
    over_10m = tmp_path / "over_10m.7z"
    over_10m.write_bytes(b"O" * (10 * 1024 * 1024 + 1))

    class _FlakyFalseClient(_FakeUploadTelethonClient):
        def __init__(self) -> None:
            super().__init__(home_dc_id=1)
            self.part0_attempts = 0

        async def _call(self, sender: Any, req: Any) -> bool:
            if int(req.file_part) == 0 and self.part0_attempts == 0:
                self.part0_attempts += 1
                self.part_calls += 1
                return False
            return await super()._call(sender, req)

    async def _run() -> None:
        # Even with min_file_bytes=1024, strict 10 MiB boundary must hold
        up_small = FastTelegramUploader(
            connections_per_file=4,
            min_file_bytes=1024,
            sender_factory=c_boundary.make_sender_factory(),
        )
        assert up_small.is_eligible(c_boundary, 10 * 1024 * 1024) is False
        h_exact = await up_small.upload_file(c_boundary, exact_10m)
        assert isinstance(h_exact, types.InputFile)
        assert c_boundary.part_calls == 0
        await up_small.close()

        c_flaky = _FlakyFalseClient()
        up_retry = FastTelegramUploader(
            connections_per_file=4,
            min_file_bytes=10 * 1024 * 1024,
            sender_factory=c_flaky.make_sender_factory(),
        )
        h_big = await up_retry.upload_file(c_flaky, over_10m)
        assert isinstance(h_big, types.InputFileBig)
        assert c_flaky.part0_attempts == 1
        assert len(c_flaky.parts_by_index) == 21
        assert c_flaky.standard_uploads == []

        # Changing client session auth_key invalidates pooled senders before next upload
        prior_senders = list(c_flaky.created_senders)
        c_flaky.session = SimpleNamespace(dc_id=1, auth_key=b"new-rotated-auth-key")
        c_flaky.parts_by_index.clear()
        h_big2 = await up_retry.upload_file(c_flaky, over_10m)
        assert isinstance(h_big2, types.InputFileBig)
        assert all(s.disconnected for s in prior_senders)
        assert len(c_flaky.created_senders) > len(prior_senders)
        await up_retry.close()

    asyncio.run(_run())


def test_upload_watchdog_retries_file_part0_missing_with_standard_fallback_and_volume_size(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    from telethon.errors import FilePart0MissingError

    vol = tmp_path / "backup_0077.7z"
    vol.write_bytes(b"M" * (10 * 1024 * 1024 + 4096))

    class _MissingPartClient(_FakeUploadTelethonClient):
        def __init__(self) -> None:
            super().__init__(home_dc_id=1)
            self.send_attempts = 0

        async def send_file(self, entity: Any, file: Any, **kwargs: Any) -> Any:
            self.send_attempts += 1
            if self.send_attempts == 1:
                raise FilePart0MissingError(request=None)
            return await super().send_file(entity, file, **kwargs)

    c_miss = _MissingPartClient()
    logs: list[str] = []

    class _FakeMgr:
        async def reconnect_active_client(self) -> Any:
            return c_miss

    async def _log(m: str) -> None:
        logs.append(m)

    up = FastTelegramUploader(
        connections_per_file=4,
        min_file_bytes=10 * 1024 * 1024,
        log_cb=_log,
        sender_factory=c_miss.make_sender_factory(),
    )

    async def _run_miss() -> Any:
        try:
            return await upload_volume_with_watchdog(
                client=c_miss,
                tg_manager=_FakeMgr(),
                backup_channel=-1001000000007,
                vol=vol,
                batch_num=77,
                vol_index=1,
                vol_total=1,
                log_cb=_log,
                stall_timeout_sec=30.0,
                retry_base_delay_sec=0.05,
                fast_uploader=up,
            )
        finally:
            await up.close()

    sent_msg, _c = asyncio.run(_run_miss())
    assert sent_msg.id == 888
    assert c_miss.send_attempts == 2
    assert len(c_miss.standard_uploads) == 1
    assert isinstance(c_miss.sent_files[0]["file"], types.InputFile)
    assert any("missing uploaded part" in line.lower() for line in logs)

    # ARCHIVE_VOLUME_SIZE_MB env loading, clamping (100..1900), and 7-Zip -v<N>m wiring
    monkeypatch.setenv("ARCHIVE_VOLUME_SIZE_MB", "50")
    assert load_settings(tmp_path / "missing.env").effective_volume_size_mb == 100
    monkeypatch.setenv("ARCHIVE_VOLUME_SIZE_MB", "3000")
    assert load_settings(tmp_path / "missing.env").effective_volume_size_mb == 1900
    monkeypatch.setenv("ARCHIVE_VOLUME_SIZE_MB", "500")
    cfg_500 = load_settings(tmp_path / "missing.env")
    assert cfg_500.effective_volume_size_mb == 500
    cfg_500 = dataclasses.replace(
        _make_settings(tmp_path), archive_volume_size_mb=cfg_500.archive_volume_size_mb
    )

    seen_splits: list[int] = []

    async def _fake_pack(_exe: str, _src: Path, archive_base: Path, _pw: str, split_mb: int) -> None:
        seen_splits.append(split_mb)
        archive_base.parent.mkdir(parents=True, exist_ok=True)
        archive_base.write_bytes(b"7Z")

    monkeypatch.setattr(archiver_core, "find_7zip_exe", lambda: "/usr/bin/7z")
    monkeypatch.setattr(archiver_core, "run_7zip_pack_async", _fake_pack)
    monkeypatch.setattr(archiver_core, "export_master_index_csv", lambda *_a, **_kw: None)

    db = Database(cfg_500.db_path, crypto=CryptoManager(cfg_500.app_encryption_key))
    db.init_schema()
    staged = cfg_500.staging_dir / "split_test"
    (staged / "Sample Studio").mkdir(parents=True)
    (staged / "Sample Studio" / "1.jpg").write_bytes(b"img")

    c_pack = _FakeUploadTelethonClient(home_dc_id=1)

    async def _get_inp(t: Any) -> Any:
        return t

    c_pack.get_input_entity = _get_inp  # type: ignore[attr-defined]
    b = StagedBundle(
        folder_name="Sample Studio",
        staging_path=staged / "Sample Studio",
        source_site="telegram",
        post_date="2026-12-10T00:00:00+00:00",
        first_msg_id=1,
        last_msg_id=1,
        file_count=1,
        caption="Sample Studio",
        creator_name="Sample Studio",
    )

    class _PMgr:
        def acquire(self):
            class _CM:
                async def __aenter__(_s):
                    return c_pack

                async def __aexit__(_s, *_a):
                    return None

            return _CM()

    asyncio.run(
        pack_upload_and_record(
            settings=cfg_500,
            db=db,
            tg_manager=_PMgr(),  # type: ignore[arg-type]
            staging_dir=staged,
            archive_dir=cfg_500.archive_dir,
            bundles=[b],
            client=c_pack,
        )
    )
    assert seen_splits == [500]
