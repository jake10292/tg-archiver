"""Tests for Telegram upload hardening: cryptg, Telethon client params, watchdog, FloodWait, job crash recovery & 1000 MB splits."""

from __future__ import annotations

import asyncio
from contextlib import asynccontextmanager
from pathlib import Path
from types import SimpleNamespace
from typing import Any

import pytest
from telethon.errors import FloodWaitError

from app.archiver_core import pack_upload_and_record, upload_volume_with_watchdog
from app.config import load_settings
from app.crypto import CryptoManager
from app.db import Database
from app.providers.base import AuthSchema, BaseSiteProvider, JobContext, ProviderSchema
from app.providers.registry import ProviderRegistry
from app.telegram_client import TelegramSessionManager
from app.worker import JobQueueManager
from tests.test_db_migration import _make_settings


def test_cryptg_available_and_split_volume_default_1000(tmp_path: Path, monkeypatch) -> None:
    import cryptg
    import telethon.crypto.aes as aes

    assert cryptg is not None
    assert aes.cryptg is not None

    monkeypatch.delenv("SPLIT_VOLUME_MB", raising=False)
    empty_env = tmp_path / "empty.env"
    empty_env.write_text("", encoding="utf-8")
    cfg = load_settings(empty_env)
    assert cfg.split_volume_mb == 1000


@pytest.mark.asyncio
async def test_telegram_session_manager_params_and_reconnect(tmp_path: Path, monkeypatch) -> None:
    created: list[dict[str, Any]] = []

    class _FakeTelethonClient:
        def __init__(self, session: str, api_id: int, api_hash: str, **kwargs: Any):
            created.append({"session": session, "api_id": api_id, "api_hash": api_hash, **kwargs})
            self.connected = False
            self.disconnect_calls = 0
            self.connect_calls = 0

        def is_connected(self) -> bool:
            return self.connected

        async def connect(self) -> None:
            self.connect_calls += 1
            self.connected = True

        async def disconnect(self) -> None:
            self.disconnect_calls += 1
            self.connected = False

        async def is_user_authorized(self) -> bool:
            return True

    monkeypatch.setattr("app.telegram_client.TelegramClient", _FakeTelethonClient)

    cfg = _make_settings(tmp_path)
    mgr = TelegramSessionManager(cfg)
    async with mgr.acquire() as client:
        assert created[-1]["connection_retries"] == 5
        assert created[-1]["retry_delay"] == 3
        assert created[-1]["timeout"] == 30
        assert created[-1]["request_retries"] == 5
        reconnected = await mgr.reconnect_active_client()
        assert reconnected is client
        assert client.disconnect_calls == 1
        assert client.connect_calls == 2
    await mgr.close()


@pytest.mark.asyncio
async def test_upload_watchdog_part_size_progress_logs_and_floodwait(tmp_path: Path) -> None:
    vol = tmp_path / "backup_0001.7z.001"
    vol.write_bytes(b"A" * 4096)

    logs: list[str] = []
    progress_events: list[dict[str, Any]] = []

    class _ClientWithUploadAndFlood:
        def __init__(self) -> None:
            self.upload_calls = 0
            self.send_calls = 0
            self.seen_part_size: list[Any] = []

        async def get_input_entity(self, target: int) -> int:
            return target

        async def upload_file(self, file: str, *, part_size_kb: int = 0, file_size: int = 0, file_name: str = "", progress_callback=None):
            self.upload_calls += 1
            self.seen_part_size.append(part_size_kb)
            if progress_callback:
                progress_callback(1024, file_size)
                progress_callback(2048, file_size)
                progress_callback(4096, file_size)
            return SimpleNamespace(name=file_name, size=file_size)

        async def send_file(self, channel: int, file: Any, **kwargs: Any):
            self.send_calls += 1
            if self.send_calls == 1:
                raise FloodWaitError(request=None, capture=1)
            return SimpleNamespace(id=777)

    class _DummyMgr:
        async def reconnect_active_client(self):
            raise AssertionError("Should not need reconnect on FloodWait")

    client = _ClientWithUploadAndFlood()

    async def log_cb(msg: str) -> None:
        logs.append(msg)

    async def prog_cb(ev: dict[str, Any]) -> None:
        progress_events.append(ev)

    msg, _ = await upload_volume_with_watchdog(
        client=client,
        tg_manager=_DummyMgr(),
        backup_channel=-1001000000007,
        vol=vol,
        batch_num=1,
        vol_index=1,
        vol_total=1,
        log_cb=log_cb,
        progress_cb=prog_cb,
        stall_timeout_sec=5.0,
        max_retries=3,
        retry_base_delay_sec=0.05,
    )

    assert msg.id == 777
    assert client.seen_part_size == [512]
    assert client.upload_calls == 1  # FloodWait on send_file reused uploaded handle!
    assert client.send_calls == 2
    assert any(p.get("stage") == "uploading" for p in progress_events)
    assert any(p.get("stage") == "flood_wait" and p.get("wait_seconds") == 1 for p in progress_events)
    assert any("FloodWaitError" in l and "waiting 1s" in l for l in logs)
    assert any("backup_0001.7z.001" in l and "100.0%" in l and "MB/s" in l for l in logs)


@pytest.mark.asyncio
async def test_upload_watchdog_stall_reconnects_and_retries(tmp_path: Path) -> None:
    vol = tmp_path / "backup_0002.7z.001"
    vol.write_bytes(b"B" * 2048)

    logs: list[str] = []

    class _StallingClient:
        def __init__(self) -> None:
            self.attempts = 0
            self.reconnects = 0

        async def get_input_entity(self, target: int) -> int:
            return target

        async def upload_file(self, file: str, *, part_size_kb: int = 0, file_size: int = 0, file_name: str = "", progress_callback=None):
            self.attempts += 1
            if self.attempts <= 2:
                # Hang forever without calling progress_callback
                await asyncio.sleep(10)
            if progress_callback:
                progress_callback(file_size, file_size)
            return SimpleNamespace(id=f"handle-{self.attempts}")

        async def send_file(self, channel: int, file: Any, **kwargs: Any):
            return SimpleNamespace(id=888)

    client = _StallingClient()

    class _Mgr:
        async def reconnect_active_client(self):
            client.reconnects += 1
            return client

    async def log_cb(msg: str) -> None:
        logs.append(msg)

    msg, _ = await upload_volume_with_watchdog(
        client=client,
        tg_manager=_Mgr(),
        backup_channel=-1001000000007,
        vol=vol,
        batch_num=2,
        vol_index=1,
        vol_total=1,
        log_cb=log_cb,
        stall_timeout_sec=0.15,
        max_retries=3,
        retry_base_delay_sec=0.05,
    )

    assert msg.id == 888
    assert client.attempts == 3
    assert client.reconnects == 2
    assert any("retrying (1/3)" in l for l in logs)
    assert any("retrying (2/3)" in l for l in logs)

    # Also verify failing permanently after > max_retries attempts
    class _AlwaysStallingClient(_StallingClient):
        async def upload_file(self, *args, **kwargs):
            self.attempts += 1
            await asyncio.sleep(10)

    always_bad = _AlwaysStallingClient()

    class _BadMgr:
        async def reconnect_active_client(self):
            always_bad.reconnects += 1
            return always_bad

    with pytest.raises(asyncio.TimeoutError):
        await upload_volume_with_watchdog(
            client=always_bad,
            tg_manager=_BadMgr(),
            backup_channel=-1001000000007,
            vol=vol,
            batch_num=3,
            vol_index=1,
            vol_total=1,
            log_cb=log_cb,
            stall_timeout_sec=0.1,
            max_retries=3,
            retry_base_delay_sec=0.02,
        )
    assert always_bad.attempts == 4  # 1 initial + 3 retries
    assert always_bad.reconnects == 3


@pytest.mark.asyncio
async def test_worker_crash_marks_failed_with_traceback_and_cleans_dirs(tmp_path: Path) -> None:
    cfg = _make_settings(tmp_path)
    db = Database(cfg.db_path, crypto=CryptoManager(cfg.app_encryption_key))
    db.init_schema()

    class _CrashingProvider(BaseSiteProvider):
        def get_schema(self) -> ProviderSchema:
            return ProviderSchema(
                site_key="crasher",
                display_name="Crasher",
                icon="💥",
                description="Test crasher",
                auth=AuthSchema(supports_cookies=False),
                params=[],
            )

        async def run_job(self, ctx: JobContext, params: dict[str, Any], creds: dict[str, Any] | None):
            (ctx.staging_dir / "temp_big_file.bin").write_bytes(b"123456")
            (ctx.archive_dir / "partial.7z.001").write_bytes(b"123456")
            raise RuntimeError("Simulated mid-job upload crash")

    class _NoopTgMgr:
        @asynccontextmanager
        async def acquire(self):
            yield SimpleNamespace()

        async def close(self):
            return None

    registry = ProviderRegistry(db)
    registry._builtins["crasher"] = _CrashingProvider()
    worker = JobQueueManager(settings=cfg, db=db, tg_manager=_NoopTgMgr(), registry=registry)
    await worker.start()
    try:
        job = await worker.enqueue_job(site_key="crasher", destination="telegram", params={})
        job_id = job["id"]
        for _ in range(40):
            cur = db.get_job(job_id)
            if cur and cur["status"] == "failed":
                break
            await asyncio.sleep(0.05)

        cur = db.get_job(job_id)
        assert cur is not None
        assert cur["status"] == "failed"
        assert "RuntimeError: Simulated mid-job upload crash" in cur["error_text"]
        assert cur["finished_at"] is not None

        logs = "\n".join(worker.get_logs(job_id))
        assert "Traceback" in logs
        assert "Simulated mid-job upload crash" in logs
        assert not (cfg.staging_dir / f"job_{job_id}").exists()
        assert not (cfg.archive_dir / f"job_{job_id}").exists()
    finally:
        await worker.stop()


@pytest.mark.asyncio
async def test_worker_startup_marks_stale_running_jobs_failed(tmp_path: Path) -> None:
    cfg = _make_settings(tmp_path)
    db = Database(cfg.db_path, crypto=CryptoManager(cfg.app_encryption_key))
    db.init_schema()

    stale = db.create_job(site_key="telegram", job_type="standard", destination="telegram", params={})
    db.update_job(stale["id"], status="running", auto_resume=True, checkpoint={"wave": 4})

    stale_stage = cfg.staging_dir / f"job_{stale['id']}"
    stale_arch = cfg.archive_dir / f"job_{stale['id']}"
    stale_stage.mkdir(parents=True, exist_ok=True)
    stale_arch.mkdir(parents=True, exist_ok=True)
    (stale_stage / "leftover.bin").write_bytes(b"leftover")
    (stale_arch / "leftover.7z.001").write_bytes(b"leftover")

    class _NoopTgMgr:
        @asynccontextmanager
        async def acquire(self):
            yield SimpleNamespace()

        async def close(self):
            return None

    registry = ProviderRegistry(db)
    worker = JobQueueManager(settings=cfg, db=db, tg_manager=_NoopTgMgr(), registry=registry)
    await worker.start()
    try:
        updated = db.get_job(stale["id"])
        assert updated is not None
        assert updated["status"] == "failed"
        assert updated["auto_resume"] is False
        assert updated["error_text"] == "Interrupted by server restart"
        assert updated["finished_at"]
        assert updated["checkpoint"] == {"wave": 4}
        assert updated["progress"]["stage"] == "failed"
        assert not stale_stage.exists()
        assert not stale_arch.exists()
        assert db.retry_job(stale["id"])["checkpoint"] == {"wave": 4}
    finally:
        await worker.stop()


@pytest.mark.asyncio
async def test_telegram_session_manager_cross_task_mutex(tmp_path: Path, monkeypatch) -> None:
    class _MiniClient:
        def __init__(self, *args, **kwargs):
            self._conn = False

        def is_connected(self):
            return self._conn

        async def connect(self):
            self._conn = True

        async def disconnect(self):
            self._conn = False

        async def is_user_authorized(self):
            return True

    monkeypatch.setattr("app.telegram_client.TelegramClient", _MiniClient)
    mgr = TelegramSessionManager(_make_settings(tmp_path))

    events: list[str] = []
    task_a_inside = asyncio.Event()
    task_b_started = asyncio.Event()

    async def task_a() -> None:
        async with mgr.acquire(exclusive=True) as c1:
            events.append("a_enter_1")
            # Same-task nested acquire MUST succeed without deadlocking
            async with mgr.acquire(exclusive=True) as c2:
                assert c1 is c2
                events.append("a_enter_2")
                task_a_inside.set()
                await task_b_started.wait()
                await asyncio.sleep(0.05)
                events.append("a_exit_2")
            events.append("a_exit_1")

    async def task_b() -> None:
        await task_a_inside.wait()
        task_b_started.set()
        async with mgr.acquire(exclusive=True):
            events.append("b_enter")

    await asyncio.wait_for(asyncio.gather(task_a(), task_b()), timeout=5.0)
    assert events == ["a_enter_1", "a_enter_2", "a_exit_2", "a_exit_1", "b_enter"]
    await mgr.close()


@pytest.mark.asyncio
async def test_sync_channel_flush_wave_no_deadlock_with_real_session_manager(
    tmp_path: Path, monkeypatch
) -> None:
    from dataclasses import replace
    from datetime import datetime, timedelta, timezone
    from app.providers.telegram import TelegramProvider
    import app.providers.telegram as tg_mod

    cfg = replace(
        _make_settings(tmp_path),
        max_batch_mb=1,
        wave_target_mb=1,
        wave_max_files=1,
    )
    db = Database(cfg.db_path, crypto=CryptoManager(cfg.app_encryption_key))
    db.init_schema()

    t0 = datetime(2026, 12, 6, 4, 0, 0, tzinfo=timezone.utc)
    msg1 = SimpleNamespace(
        id=101,
        date=t0,
        raw_text="#TestAuthor First big bundle",
        grouped_id=None,
        reply_to=None,
        replies=None,
        photo=None,
        document=SimpleNamespace(size=1_200_000),
    )
    msg2 = SimpleNamespace(
        id=102,
        date=t0 + timedelta(minutes=10),
        raw_text="#TestAuthor2 Final small bundle",
        grouped_id=None,
        reply_to=None,
        replies=None,
        photo=None,
        document=SimpleNamespace(size=200_000),
    )

    state_tracker = {
        "connects": 0,
        "disconnects": 0,
        "upload_calls": 0,
        "sent_ids": [],
    }

    class _FakeSyncClient:
        def __init__(self, *args, **kwargs):
            self._connected = False

        def is_connected(self) -> bool:
            return self._connected

        async def connect(self) -> None:
            state_tracker["connects"] += 1
            self._connected = True

        async def disconnect(self) -> None:
            state_tracker["disconnects"] += 1
            self._connected = False

        async def is_user_authorized(self) -> bool:
            return True

        async def get_input_entity(self, target: int) -> int:
            return target

        async def get_dialogs(self) -> list:
            return []

        async def iter_messages(self, entity: Any, min_id: int = 0, reverse: bool = True, **kwargs):
            for m in (msg1, msg2):
                if m.id > min_id:
                    yield m

        async def download_media(self, msg: Any, file: str, progress_callback=None) -> str:
            payload = b"X" * msg.document.size
            target_path = f"{file}.bin"
            Path(target_path).write_bytes(payload)
            if progress_callback:
                progress_callback(len(payload), len(payload))
            return target_path

        async def upload_file(
            self,
            file: str,
            *,
            part_size_kb: int = 0,
            file_size: int = 0,
            file_name: str = "",
            progress_callback=None,
        ):
            state_tracker["upload_calls"] += 1
            if state_tracker["upload_calls"] == 1:
                # Simulate initial hang -> watchdog must cancel, reconnect_active_client(), and retry!
                await asyncio.sleep(10)
            if progress_callback:
                progress_callback(file_size, file_size)
            return SimpleNamespace(name=file_name, size=file_size)

        async def send_file(self, channel: int, file: Any, **kwargs):
            new_id = 900 + len(state_tracker["sent_ids"]) + 1
            state_tracker["sent_ids"].append(new_id)
            return SimpleNamespace(id=new_id)

    monkeypatch.setattr("app.telegram_client.TelegramClient", _FakeSyncClient)

    orig_pack = tg_mod.pack_upload_and_record

    async def fast_watchdog_pack(**kwargs):
        kwargs.setdefault("stall_timeout_sec", 0.15)
        kwargs.setdefault("retry_base_delay_sec", 0.02)
        return await orig_pack(**kwargs)

    monkeypatch.setattr(tg_mod, "pack_upload_and_record", fast_watchdog_pack)

    tg_mgr = TelegramSessionManager(cfg)
    logs: list[str] = []
    progress_list: list[dict[str, Any]] = []

    async def log_cb(msg: str) -> None:
        logs.append(msg)

    async def emit_progress(ev: dict[str, Any]) -> None:
        progress_list.append(ev)

    async def check_control() -> None:
        return None

    job_staging = cfg.staging_dir / "job_reg"
    job_archive = cfg.archive_dir / "job_reg"
    job_staging.mkdir(parents=True, exist_ok=True)
    job_archive.mkdir(parents=True, exist_ok=True)

    ctx = JobContext(
        job_id=99,
        settings=cfg,
        db=db,
        tg_manager=tg_mgr,
        staging_dir=job_staging,
        archive_dir=job_archive,
        destination="telegram",
        mode="standard",
        log=log_cb,
        emit_progress=emit_progress,
        check_control=check_control,
    )

    provider = TelegramProvider()
    await asyncio.wait_for(
        provider.run_job(
            ctx,
            {"action": "sync_channel", "channel_id": cfg.source_channel, "fetch_comments": False},
            None,
        ),
        timeout=15.0,
    )

    # First batch flushed mid-sync inside flush_wave(client), stalled once, reconnected, and uploaded;
    # second batch flushed after sync exited tg_mgr.acquire().
    assert len(state_tracker["sent_ids"]) == 2
    assert state_tracker["upload_calls"] == 3  # 1 stalled + 1 retried + 1 final batch
    assert state_tracker["disconnects"] >= 1
    assert state_tracker["connects"] >= 2

    joined_logs = "\n".join(logs)
    assert "Cleared temp_staging" in joined_logs
    assert "Using active Telegram client session for upload" in joined_logs
    assert "Acquiring Telegram session lock for upload" in joined_logs
    assert "Resolving backup channel" in joined_logs
    assert "Starting upload_volume_with_watchdog" in joined_logs
    assert "retrying (1/3)" in joined_logs

    ch_row = db.get_telegram_channel(cfg.source_channel)
    assert ch_row is not None
    assert ch_row["last_msg_id"] == 102
    assert cfg.index_csv_path.exists()
    await tg_mgr.close()
