"""Tests for 2-lane concurrent JobQueueManager, singleton TelegramSessionManager leases, upload lock serialization, and per-job staging isolation."""

from __future__ import annotations

import asyncio
import dataclasses
from pathlib import Path
from types import SimpleNamespace
from typing import Any

import pytest
from fastapi.testclient import TestClient

import app.archiver_core as archiver_core
from app.archiver_core import StagedBundle, clean_dir, clean_orphan_temp_dirs, pack_upload_and_record
from app.config import load_settings
from app.crypto import CryptoManager
from app.db import Database
from app.providers.base import BaseSiteProvider, ProviderSchema
from app.providers.registry import ProviderRegistry
from app.server import create_app
from app.telegram_client import TelegramSessionManager
from app.worker import JobQueueManager


def _make_dual_settings(tmp_path: Path) -> Any:
    return dataclasses.replace(
        load_settings(tmp_path / "nonexistent.env"),
        base_dir=tmp_path,
        db_path=tmp_path / "archiver.db",
        session_path=tmp_path / "archiver_session",
        staging_dir=tmp_path / "temp_staging",
        archive_dir=tmp_path / "temp_archives",
        thumbnails_dir=tmp_path / "thumbnails",
        hosted_media_dir=tmp_path / "temp_hosted_media",
        index_csv_path=tmp_path / "master_index.csv",
        progress_json_path=tmp_path / "progress.json",
        parent_cache_json_path=tmp_path / "parent_cache.json",
        api_id=12345,
        backup_channel=-1001234567890,
        api_hash="0123456789abcdef",
        zip_password="test-zip-password",
        app_encryption_key="test-master-secret",
        discord_webhook_url="",
        disk_guard_min_free_gb=0.01,
        parallel_external_lane=True,
        dashboard_user="",
        dashboard_password_hash="",
        session_secret="",
    )


class _FakeSharedTgClient:
    def __init__(self) -> None:
        self.connected = False
        self.connect_calls = 0
        self.disconnect_calls = 0
        self.session = SimpleNamespace(dc_id=1, auth_key=b"shared-key")
        self.uploaded_names: list[str] = []
        self.active_sends = 0
        self.max_concurrent_sends = 0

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

    async def get_input_entity(self, target: Any) -> Any:
        return target

    async def upload_file(self, file: str, *, file_name: str | None = None, progress_callback=None, **_kw: Any) -> Any:
        sz = Path(file).stat().st_size
        if progress_callback:
            progress_callback(sz, sz)
        return SimpleNamespace(name=file_name or Path(file).name, size=sz)

    async def send_file(self, _target: Any, file: Any, caption: str = "", **_kw: Any) -> Any:
        self.active_sends += 1
        self.max_concurrent_sends = max(self.max_concurrent_sends, self.active_sends)
        try:
            await asyncio.sleep(0.05)
            self.uploaded_names.append(caption)
            return SimpleNamespace(id=500 + len(self.uploaded_names))
        finally:
            self.active_sends -= 1


@pytest.mark.asyncio
async def test_shared_singleton_telegram_client_lease_refcounting(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    created: list[_FakeSharedTgClient] = []

    def _build(*_a: Any, **_kw: Any) -> _FakeSharedTgClient:
        c = _FakeSharedTgClient()
        created.append(c)
        return c

    monkeypatch.setattr("app.telegram_client.TelegramClient", _build)
    mgr = TelegramSessionManager(_make_dual_settings(tmp_path))

    assert mgr.active_leases == 0
    async with mgr.acquire() as c_tg:
        assert len(created) == 1
        assert mgr.active_leases == 1

        async with mgr.acquire() as c_ext:
            assert c_ext is c_tg
            assert len(created) == 1
            assert mgr.active_leases == 2
            # Healthy shared client must not be forcibly disconnected mid-sibling lease
            still_same = await mgr.reconnect_active_client()
            assert still_same is c_tg
            assert c_tg.disconnect_calls == 0

        # Releasing External lease drops count to 1 -> must NOT disconnect Telegram lane
        assert mgr.active_leases == 1
        assert c_tg.disconnect_calls == 0

    # Last lease released -> disconnects cleanly at lease_count == 0
    assert mgr.active_leases == 0
    assert c_tg.disconnect_calls == 1
    await mgr.close()


@pytest.mark.asyncio
async def test_dual_lane_runs_telegram_and_external_concurrently_and_serializes_second_tg(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    cfg = _make_dual_settings(tmp_path)
    db = Database(cfg.db_path, crypto=CryptoManager(cfg.app_encryption_key))
    db.init_schema()
    shared_client = _FakeSharedTgClient()
    monkeypatch.setattr("app.telegram_client.TelegramClient", lambda *_a, **_kw: shared_client)
    tg_mgr = TelegramSessionManager(cfg)

    events: list[str] = []
    both_running = asyncio.Event()
    tg1_inside = asyncio.Event()
    ext_finished = asyncio.Event()

    class _FakeTgProv(BaseSiteProvider):
        def get_schema(self) -> ProviderSchema:
            return ProviderSchema(site_key="telegram", display_name="TG", icon="t", description="")

        async def run_job(self, ctx: Any, params: dict[str, Any], creds: Any) -> list[StagedBundle]:
            tag = str(params.get("tag"))
            events.append(f"start:{tag}")
            async with ctx.tg_manager.acquire():
                if tag == "tg1":
                    tg1_inside.set()
                    await asyncio.wait_for(both_running.wait(), timeout=3.0)
                    await asyncio.wait_for(ext_finished.wait(), timeout=3.0)
            events.append(f"done:{tag}")
            return []

    class _FakeMegaProv(BaseSiteProvider):
        def get_schema(self) -> ProviderSchema:
            return ProviderSchema(site_key="mega", display_name="MEGA", icon="m", description="")

        async def run_job(self, ctx: Any, params: dict[str, Any], creds: Any) -> list[StagedBundle]:
            events.append("start:mega1")
            await asyncio.wait_for(tg1_inside.wait(), timeout=3.0)
            both_running.set()
            # Keep mega file in job-scoped staging dir to check isolation
            (ctx.staging_dir / "mega.bin").write_bytes(b"mega-data")
            await asyncio.sleep(0.05)
            events.append("done:mega1")
            ext_finished.set()
            return []

    reg = ProviderRegistry(db)
    reg._builtins["telegram"] = _FakeTgProv()
    reg._builtins["mega"] = _FakeMegaProv()

    worker = JobQueueManager(settings=cfg, db=db, tg_manager=tg_mgr, registry=reg)
    await worker.start()
    try:
        j_tg1 = await worker.enqueue_job(site_key="telegram", destination="local", params={"tag": "tg1"})
        j_tg2 = await worker.enqueue_job(site_key="telegram", destination="local", params={"tag": "tg2"})
        j_mega = await worker.enqueue_job(site_key="mega", destination="local", params={"tag": "mega1"})

        # Wait for mega1 & tg1 to overlap, verify tg2 remains QUEUED while tg1 runs
        await asyncio.wait_for(both_running.wait(), timeout=3.0)
        assert db.get_job(j_tg2["id"])["status"] == "queued"

        for _ in range(100):
            if all(db.get_job(j["id"])["status"] == "completed" for j in (j_tg1, j_tg2, j_mega)):
                break
            await asyncio.sleep(0.03)

        assert db.get_job(j_tg1["id"])["status"] == "completed"
        assert db.get_job(j_tg2["id"])["status"] == "completed"
        assert db.get_job(j_mega["id"])["status"] == "completed"
        assert events.index("start:mega1") < events.index("done:tg1")
        assert events.index("start:tg2") > events.index("done:tg1")
    finally:
        await worker.stop()
        await tg_mgr.close()


@pytest.mark.asyncio
async def test_external_uploads_while_tg_downloading_and_upload_lock_serializes_batches(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    cfg = _make_dual_settings(tmp_path)
    db = Database(cfg.db_path, crypto=CryptoManager(cfg.app_encryption_key))
    db.init_schema()
    shared_client = _FakeSharedTgClient()
    monkeypatch.setattr("app.telegram_client.TelegramClient", lambda *_a, **_kw: shared_client)
    tg_mgr = TelegramSessionManager(cfg)

    async def _fake_pack(_exe: str, staging_dir: Path, archive_base: Path, _pw: str, _split: int) -> None:
        archive_base.parent.mkdir(parents=True, exist_ok=True)
        archive_base.write_bytes(b"7Z-VOLUME-DATA")

    monkeypatch.setattr(archiver_core, "find_7zip_exe", lambda: "/usr/bin/7z")
    monkeypatch.setattr(archiver_core, "run_7zip_pack_async", _fake_pack)
    monkeypatch.setattr(archiver_core, "export_master_index_csv", lambda *_a, **_kw: None)

    tg_downloading = asyncio.Event()
    ext_uploaded = asyncio.Event()

    class _FakeTgDlProv(BaseSiteProvider):
        def get_schema(self) -> ProviderSchema:
            return ProviderSchema(site_key="telegram", display_name="TG", icon="t", description="")

        async def run_job(self, ctx: Any, params: dict[str, Any], creds: Any) -> list[StagedBundle]:
            async with ctx.tg_manager.acquire():
                tg_downloading.set()
                # Hold TG download active while External lane packs + acquires upload_lock + uploads
                await asyncio.wait_for(ext_uploaded.wait(), timeout=5.0)
            return []

    class _FakeExtUploadProv(BaseSiteProvider):
        def get_schema(self) -> ProviderSchema:
            return ProviderSchema(site_key="mega", display_name="MEGA", icon="m", description="")

        async def run_job(self, ctx: Any, params: dict[str, Any], creds: Any) -> list[StagedBundle]:
            await asyncio.wait_for(tg_downloading.wait(), timeout=3.0)
            bdir = ctx.staging_dir / "ExtSet"
            bdir.mkdir(parents=True, exist_ok=True)
            (bdir / "pic.jpg").write_bytes(b"jpg-bytes")
            return [
                StagedBundle(
                    folder_name="ExtSet",
                    staging_path=bdir,
                    source_site="mega",
                    post_date="2026-12-11 10:00:00",
                    file_count=1,
                    caption="External Upload",
                    creator_name="#ExtModel",
                )
            ]

    reg = ProviderRegistry(db)
    reg._builtins["telegram"] = _FakeTgDlProv()
    reg._builtins["mega"] = _FakeExtUploadProv()

    worker = JobQueueManager(settings=cfg, db=db, tg_manager=tg_mgr, registry=reg)
    await worker.start()
    try:
        j_tg = await worker.enqueue_job(site_key="telegram", destination="local", params={})
        j_ext = await worker.enqueue_job(site_key="mega", destination="telegram", params={})
        for _ in range(100):
            if db.get_job(j_ext["id"])["status"] == "completed":
                ext_uploaded.set()
            if db.get_job(j_tg["id"])["status"] == "completed" and db.get_job(j_ext["id"])["status"] == "completed":
                break
            await asyncio.sleep(0.03)

        assert db.get_job(j_ext["id"])["status"] == "completed"
        assert db.get_job(j_tg["id"])["status"] == "completed"
        assert len(shared_client.uploaded_names) == 1

        # Also test two simultaneous pack_upload_and_record calls sharing upload_lock:
        # must serialize uploads cleanly with sequential batch numbers & waiting log!
        logs_a: list[str] = []
        logs_b: list[str] = []

        async def _la(m: str) -> None:
            logs_a.append(m)

        async def _lb(m: str) -> None:
            logs_b.append(m)

        lock = asyncio.Lock()
        st_a = cfg.staging_dir / "job_101" / "SetA"
        st_b = cfg.staging_dir / "job_102" / "SetB"
        st_a.mkdir(parents=True)
        st_b.mkdir(parents=True)
        (st_a / "a.bin").write_bytes(b"A")
        (st_b / "b.bin").write_bytes(b"B")

        b_a = StagedBundle(folder_name="SetA", staging_path=st_a, source_site="mega", file_count=1, caption="A", creator_name="#A")
        b_b = StagedBundle(folder_name="SetB", staging_path=st_b, source_site="mega", file_count=1, caption="B", creator_name="#B")

        res_a, res_b = await asyncio.gather(
            pack_upload_and_record(
                settings=cfg, db=db, tg_manager=tg_mgr,
                staging_dir=cfg.staging_dir / "job_101", archive_dir=cfg.archive_dir / "job_101",
                bundles=[b_a], log_cb=_la, upload_lock=lock,
            ),
            pack_upload_and_record(
                settings=cfg, db=db, tg_manager=tg_mgr,
                staging_dir=cfg.staging_dir / "job_102", archive_dir=cfg.archive_dir / "job_102",
                bundles=[b_b], log_cb=_lb, upload_lock=lock,
            ),
        )
        assert shared_client.max_concurrent_sends == 1
        assert sorted([res_a["batch_num"], res_b["batch_num"]]) == [2, 3]
        assert any("Waiting for active Telegram upload slot" in line for line in (logs_a + logs_b))
    finally:
        await worker.stop()
        await tg_mgr.close()


@pytest.mark.asyncio
async def test_staging_isolation_orphan_cleanup_disk_guard_backpressure_and_independent_cancel(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    cfg = _make_dual_settings(tmp_path)
    db = Database(cfg.db_path, crypto=CryptoManager(cfg.app_encryption_key))
    db.init_schema()
    shared_client = _FakeSharedTgClient()
    monkeypatch.setattr("app.telegram_client.TelegramClient", lambda *_a, **_kw: shared_client)
    tg_mgr = TelegramSessionManager(cfg)

    # 1. Per-job staging isolation & orphan cleanup safety
    live_job = db.create_job(site_key="telegram", destination="local", params={})
    db.update_job(live_job["id"], status="paused")
    live_dir = cfg.staging_dir / f"job_{live_job['id']}"
    orphan_dir = cfg.staging_dir / "job_999"
    upload_dir = cfg.staging_dir / "upload_abc"
    for d in (live_dir, orphan_dir, upload_dir):
        d.mkdir(parents=True, exist_ok=True)
        (d / "keep.txt").write_text("data", encoding="utf-8")

    clean_dir(cfg.staging_dir / "job_777")
    assert (live_dir / "keep.txt").exists()
    assert (upload_dir / "keep.txt").exists()

    removed = clean_orphan_temp_dirs(cfg, db)
    assert removed == 2
    assert not orphan_dir.exists()
    assert not (cfg.staging_dir / "job_777").exists()
    assert (live_dir / "keep.txt").exists()
    assert (upload_dir / "keep.txt").exists()

    # 2. Disk-Guard backpressure + independent lane cancellation
    low_disk = True

    def _fake_free_gb(_path: Any) -> float:
        return 5.0 if low_disk else 50.0

    monkeypatch.setattr(archiver_core, "get_free_disk_gb", _fake_free_gb)
    monkeypatch.setattr("app.worker.get_free_disk_gb", _fake_free_gb)
    cfg_guarded = dataclasses.replace(cfg, disk_guard_min_free_gb=15.0)

    ext_waiting = asyncio.Event()
    tg_started = asyncio.Event()
    tg_cancelled_ev = asyncio.Event()

    class _SlowTgProv(BaseSiteProvider):
        def get_schema(self) -> ProviderSchema:
            return ProviderSchema(site_key="telegram", display_name="TG", icon="t", description="")

        async def run_job(self, ctx: Any, params: dict[str, Any], creds: Any) -> list[StagedBundle]:
            (ctx.staging_dir / "tg_file.bin").write_bytes(b"tg")
            tg_started.set()
            try:
                await asyncio.sleep(5.0)
            except asyncio.CancelledError:
                tg_cancelled_ev.set()
                raise
            return []

    class _GuardedExtProv(BaseSiteProvider):
        def get_schema(self) -> ProviderSchema:
            return ProviderSchema(site_key="mega", display_name="MEGA", icon="m", description="")

        async def run_job(self, ctx: Any, params: dict[str, Any], creds: Any) -> list[StagedBundle]:
            (ctx.staging_dir / "precious.jpg").write_bytes(b"ext")
            await asyncio.wait_for(tg_started.wait(), timeout=3.0)
            # Trigger check_control while low_disk=True and TG lane active -> enters wait loop cleanly
            ext_waiting.set()
            await ctx.check_control()
            assert (ctx.staging_dir / "precious.jpg").exists()
            return []

    reg = ProviderRegistry(db)
    reg._builtins["telegram"] = _SlowTgProv()
    reg._builtins["mega"] = _GuardedExtProv()

    worker = JobQueueManager(
        settings=cfg_guarded,
        db=db,
        tg_manager=tg_mgr,
        registry=reg,
        disk_wait_poll_sec=0.05,
        disk_wait_timeout_sec=5.0,
    )
    await worker.start()
    try:
        # Initially let External pass pre-flight before dropping disk below threshold
        low_disk = False
        j_tg = await worker.enqueue_job(site_key="telegram", destination="local", params={})
        j_ext = await worker.enqueue_job(site_key="mega", destination="local", params={})
        await asyncio.wait_for(tg_started.wait(), timeout=3.0)
        low_disk = True
        await asyncio.wait_for(ext_waiting.wait(), timeout=3.0)

        for _ in range(50):
            if any("waiting for wave flush" in ln for ln in worker.get_logs(j_ext["id"])):
                break
            await asyncio.sleep(0.03)
        assert any("waiting for wave flush" in ln for ln in worker.get_logs(j_ext["id"]))

        # Free disk recovers -> External lane resumes while TG stays active, then cancel ONLY TG job
        low_disk = False
        for _ in range(50):
            if db.get_job(j_ext["id"])["status"] == "completed":
                break
            await asyncio.sleep(0.03)
        assert db.get_job(j_ext["id"])["status"] == "completed"

        await worker.cancel_job(j_tg["id"])
        await asyncio.wait_for(tg_cancelled_ev.wait(), timeout=3.0)
        for _ in range(50):
            if (
                db.get_job(j_tg["id"])["status"] == "cancelled"
                and j_tg["id"] not in worker._active_tasks
            ):
                break
            await asyncio.sleep(0.02)
        assert db.get_job(j_tg["id"])["status"] == "cancelled"
        assert not (cfg_guarded.staging_dir / f"job_{j_tg['id']}").exists()
    finally:
        await worker.stop()
        await tg_mgr.close()


def test_worker_concurrency_toggle_api_and_fifo_fallback(tmp_path: Path) -> None:
    cfg = _make_dual_settings(tmp_path)
    db = Database(cfg.db_path, crypto=CryptoManager(cfg.app_encryption_key))
    db.init_schema()
    app = create_app(settings=cfg, db=db, start_worker=False)

    with TestClient(app) as client:
        r_get = client.get("/api/worker/concurrency")
        assert r_get.status_code == 200
        assert r_get.json()["parallel_external_lane"] is True

        r_put = client.put("/api/worker/concurrency", json={"parallel_external_lane": False})
        assert r_put.status_code == 200
        assert r_put.json()["parallel_external_lane"] is False
        assert db.get_parallel_external_lane() is False

        r_status = client.get("/api/system/status")
        assert r_status.status_code == 200
        assert r_status.json()["pipeline"]["parallel_external_lane"] is False
