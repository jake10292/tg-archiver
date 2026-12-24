"""Tests for isolated per-job cancellation, DB-backed queue resume, and server restart endpoint."""

from __future__ import annotations

import asyncio
import os
import stat
import time
from pathlib import Path
from typing import Any

import pytest
from fastapi.testclient import TestClient

import app.server as server_mod
from app.archiver_core import StagedBundle, run_7zip_pack_async
from app.crypto import CryptoManager
from app.db import Database
from app.providers.base import AuthSchema, BaseSiteProvider, JobContext, ProviderSchema
from app.providers.registry import ProviderRegistry
from app.worker import JobQueueManager
from tests.test_auth_sessions import _make_auth_app
from tests.test_db_migration import _make_settings
from tests.test_phase3_worker_ws import _FakeTgManager


class _ControllableProvider(BaseSiteProvider):
    """Test provider supporting slow blocking runs (even without check_control) and quick completions."""

    def __init__(self, started_event: asyncio.Event | None = None, tg_manager: Any | None = None):
        self._started_event = started_event
        self._tg_manager = tg_manager
        self.completed_labels: list[str] = []

    def get_schema(self) -> ProviderSchema:
        return ProviderSchema(
            site_key="dummy",
            display_name="Dummy",
            icon="🧪",
            description="Test provider",
            auth=AuthSchema(supports_cookies=False),
            params=[],
        )

    async def run_job(
        self, ctx: JobContext, params: dict[str, Any], creds: dict[str, Any] | None
    ) -> list[StagedBundle]:
        if params.get("block_forever"):
            tmp_file = ctx.staging_dir / "partial.bin"
            tmp_file.parent.mkdir(parents=True, exist_ok=True)
            tmp_file.write_bytes(b"partial-data")
            if self._tg_manager is not None:
                # Verify holding a lock across cancellation is released cleanly
                async with self._tg_manager.acquire():
                    if self._started_event:
                        self._started_event.set()
                    await asyncio.sleep(60)
            else:
                if self._started_event:
                    self._started_event.set()
                await asyncio.sleep(60)
            return []

        label = str(params.get("label") or f"job-{ctx.job_id}")
        self.completed_labels.append(label)
        await ctx.log(f"Completed quick job: {label}")
        return []


def test_cancel_running_job_immediately_runs_next_queued_job(tmp_path: Path) -> None:
    async def _run() -> None:
        settings = _make_settings(tmp_path)
        db = Database(settings.db_path, crypto=CryptoManager(settings.app_encryption_key))
        db.init_schema()
        tg_mgr = _FakeTgManager(settings.staging_dir)
        registry = ProviderRegistry(db)
        started = asyncio.Event()
        provider = _ControllableProvider(started_event=started)
        registry._builtins["dummy"] = provider

        worker = JobQueueManager(settings=settings, db=db, tg_manager=tg_mgr, registry=registry)
        await worker.start()
        try:
            job1 = await worker.enqueue_job(
                site_key="dummy", mode="standard", destination="local", params={"block_forever": True}
            )
            job2 = await worker.enqueue_job(
                site_key="dummy", mode="standard", destination="local", params={"label": "second-job"}
            )

            await asyncio.wait_for(started.wait(), timeout=3.0)
            # Confirm job2 is waiting in queued while job1 is running
            assert db.get_job(job1["id"])["status"] == "running"
            assert db.get_job(job2["id"])["status"] == "queued"

            # Cancel running job #1
            cancelled = await worker.cancel_job(job1["id"])
            assert cancelled is not None
            assert cancelled["status"] == "cancelled"

            # Job #2 must start and finish promptly on the same worker loop
            deadline = time.monotonic() + 4.0
            while time.monotonic() < deadline:
                row2 = db.get_job(job2["id"])
                if row2 and row2["status"] == "completed":
                    break
                await asyncio.sleep(0.05)

            final1 = db.get_job(job1["id"])
            final2 = db.get_job(job2["id"])
            assert final1 is not None and final1["status"] == "cancelled"
            assert final2 is not None and final2["status"] == "completed"
            assert provider.completed_labels == ["second-job"]
            assert worker._worker_task is not None and not worker._worker_task.done()
            assert not (settings.staging_dir / f"job_{job1['id']}").exists()
            assert not (settings.archive_dir / f"job_{job1['id']}").exists()
        finally:
            await worker.stop()

    asyncio.run(_run())


def test_run_7zip_pack_async_terminates_subprocess_on_cancel(tmp_path: Path) -> None:
    async def _run() -> None:
        staging = tmp_path / "staging"
        staging.mkdir(parents=True)
        archive_base = tmp_path / "archive" / "out.7z"
        archive_base.parent.mkdir(parents=True)
        pid_file = tmp_path / "child.pid"

        fake_7z = tmp_path / "fake7z.sh"
        fake_7z.write_text(f"#!/bin/bash\necho $$ > {pid_file}\nexec sleep 30\n", encoding="utf-8")
        fake_7z.chmod(fake_7z.stat().st_mode | stat.S_IXUSR)

        task = asyncio.create_task(
            run_7zip_pack_async(str(fake_7z), staging, archive_base, "pw", 1000)
        )
        deadline = time.monotonic() + 2.0
        while not pid_file.exists() and time.monotonic() < deadline:
            await asyncio.sleep(0.02)
        assert pid_file.exists()
        child_pid = int(pid_file.read_text().strip())

        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await task

        # Verify child process exited cleanly after termination
        await asyncio.sleep(0.1)
        with pytest.raises(ProcessLookupError):
            os.kill(child_pid, 0)

    asyncio.run(_run())


def test_worker_auto_resumes_preexisting_sqlite_queued_jobs_on_startup(tmp_path: Path) -> None:
    async def _run() -> None:
        settings = _make_settings(tmp_path)
        db = Database(settings.db_path, crypto=CryptoManager(settings.app_encryption_key))
        db.init_schema()
        tg_mgr = _FakeTgManager(settings.staging_dir)
        registry = ProviderRegistry(db)
        provider = _ControllableProvider()
        registry._builtins["dummy"] = provider

        # Simulate leftover jobs in SQLite after a crash / restart
        stale_job = db.create_job(
            site_key="dummy", job_type="standard", destination="local", params={"label": "was-running"}
        )
        db.update_job(stale_job["id"], status="running")
        queued_job = db.create_job(
            site_key="dummy", job_type="standard", destination="local", params={"label": "resumed-from-db"}
        )

        worker = JobQueueManager(settings=settings, db=db, tg_manager=tg_mgr, registry=registry)
        await worker.start()
        try:
            deadline = time.monotonic() + 4.0
            while time.monotonic() < deadline:
                row = db.get_job(queued_job["id"])
                if row and row["status"] == "completed":
                    break
                await asyncio.sleep(0.05)

            stale_after = db.get_job(stale_job["id"])
            queued_after = db.get_job(queued_job["id"])
            assert stale_after is not None and stale_after["status"] == "failed"
            assert stale_after["error_text"] == "Interrupted by server restart"
            assert queued_after is not None and queued_after["status"] == "completed"
            assert provider.completed_labels == ["resumed-from-db"]
        finally:
            await worker.stop()

    asyncio.run(_run())


def test_restart_endpoint_auth_and_trigger(tmp_path: Path, monkeypatch) -> None:
    calls: list[bool] = []
    monkeypatch.setattr(server_mod, "trigger_process_restart", lambda *_a, **_kw: calls.append(True))

    _cfg, app = _make_auth_app(tmp_path)

    with TestClient(app, base_url="https://app.example.test") as client:
        # Unauthenticated requests must be rejected with 401
        r_unauth = client.post("/api/system/restart")
        assert r_unauth.status_code == 401
        assert calls == []

        # Log in with dashboard credentials
        r_login = client.post(
            "/login",
            data={"username": "fixture-user", "password": "fixture-password"},
            follow_redirects=False,
        )
        assert r_login.status_code in {302, 303}

        # Authenticated status includes boot_id and UI contains restart button + banner
        r_status = client.get("/api/system/status")
        assert r_status.status_code == 200
        status_data = r_status.json()
        assert isinstance(status_data.get("boot_id"), str) and len(status_data["boot_id"]) >= 8

        r_index = client.get("/")
        assert r_index.status_code == 200
        assert "restartServerBtn" in r_index.text
        assert "serverRestartBanner" in r_index.text

        # Authenticated restart triggers mocked helper and returns 202 Accepted
        r_restart = client.post("/api/system/restart")
        assert r_restart.status_code == 202
        body = r_restart.json()
        assert body["status"] == "restarting"
        assert body["boot_id"] == status_data["boot_id"]
        assert calls == [True]
