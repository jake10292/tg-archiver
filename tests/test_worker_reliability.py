"""Regression tests for startup, dispatch, and disk pauses with no live services."""

import asyncio
import sqlite3
import subprocess
import sys
import time
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest

from app.config import load_settings
from app.crypto import CryptoManager
from app.db import Database
from app.job_control import DiskSpaceGuardTriggered
from app.providers.registry import ProviderRegistry
from app.worker import JobQueueManager
from tests.test_db_migration import _make_settings


def test_default_settings_and_lazy_asgi_imports(tmp_path: Path) -> None:
    cfg = load_settings()
    assert cfg.db_path == tmp_path / "archiver.db"
    assert cfg.session_path.parent == cfg.staging_dir.parent == tmp_path
    assert not cfg.api_hash and not cfg.discord_webhook_url
    # A fresh interpreter catches import-time initialization even if other
    # tests already imported both modules during collection.
    subprocess.run(
        [sys.executable, "-I", "-B", "-c", """
import sys
from pathlib import Path
sys.path.insert(0, sys.argv[1])
from app import config
config.BASE_DIR = Path.cwd()
import app.server
import app.share_server
from uvicorn.importer import import_from_string
assert not list(Path.cwd().iterdir())
for entry in ("app.server:app", "app.share_server:app"):
    instance = import_from_string(entry)
    assert instance is import_from_string(entry)
    assert instance.routes
assert (Path.cwd() / "archiver.db").exists()
""", str(Path(__file__).resolve().parents[1])],
        cwd=tmp_path, check=True, timeout=30,
    )


@pytest.fixture
def worker(tmp_path: Path) -> JobQueueManager:
    cfg = _make_settings(tmp_path)
    db = Database(cfg.db_path, crypto=CryptoManager(cfg.app_encryption_key))
    db.init_schema()
    return JobQueueManager(settings=cfg, db=db, registry=ProviderRegistry(db), tg_manager=None)


async def wait_for_status(db: Database, jid: int, expected: str) -> None:
    async with asyncio.timeout(4):
        while (job := db.get_job(jid))["status"] != expected:
            assert job["status"] != "failed", job["error_text"]
            await asyncio.sleep(0.02)


@pytest.mark.asyncio
async def test_dispatch_retries_transient_read_and_claim_without_ghost_lane(worker, monkeypatch):
    db = worker.db
    run = AsyncMock(return_value=[])
    worker.registry._builtins["dummy"] = SimpleNamespace(run_job=run)
    jid = db.create_job(site_key="dummy", destination="local", params={})["id"]
    select = db.get_next_queued_job_for_lane
    update = db.update_job
    failures = []

    def flaky_select(lane):
        if not failures:
            failures.append("select")
            raise sqlite3.OperationalError("database is locked")
        return select(lane)

    def flaky_claim(job_id, **kw):
        if kw.get("expected_status") == "queued" and len(failures) == 1:
            failures.append("claim")
            raise sqlite3.OperationalError("database is locked")
        return update(job_id, **kw)

    monkeypatch.setattr(db, "get_next_queued_job_for_lane", flaky_select)
    monkeypatch.setattr(db, "update_job", flaky_claim)
    await worker.start()
    try:
        await wait_for_status(db, jid, "completed")
        assert failures == ["select", "claim"]
        run.assert_awaited_once()
        assert not worker._worker_task.done()
        assert worker.get_lane_status()["external_job_id"] is None
    finally:
        await worker.stop()


@pytest.mark.asyncio
async def test_locked_writer_does_not_block_the_dispatcher(worker):
    job = worker.db.create_job(site_key="dummy", destination="local", params={})
    with worker.db.connect() as writer:
        writer.execute("BEGIN IMMEDIATE")
        start = time.monotonic()
        with pytest.raises(sqlite3.OperationalError, match="locked"):
            await worker._launch_job(job, "external")
        assert time.monotonic() - start < 1
    assert worker.get_lane_status()["external_job_id"] is None
    assert worker.db.get_job(job["id"])["status"] == "queued"


@pytest.mark.asyncio
async def test_user_cancellation_before_shutdown_is_not_auto_resumed(worker):
    started = asyncio.Event()

    async def run(*args):
        started.set()
        await asyncio.Event().wait()

    worker.registry._builtins["dummy"] = SimpleNamespace(run_job=run)
    jid = worker.db.create_job(site_key="dummy", destination="local", params={})["id"]
    await worker.start()
    try:
        await asyncio.wait_for(started.wait(), timeout=3)
        await worker.cancel_job(jid)
        assert await worker.prepare_graceful_restart() == []
        assert worker.db.recover_restart_interrupted_jobs() == []
        assert worker.db.get_job(jid)["status"] == "cancelled"
    finally:
        await worker.stop()


@pytest.mark.asyncio
async def test_dispatch_cannot_claim_a_job_paused_after_selection(worker):
    selected = worker.db.create_job(site_key="dummy", destination="local", params={})
    await worker.pause_job(selected["id"])
    assert not await worker._launch_job(selected, "external")
    assert worker.db.get_job(selected["id"])["status"] == "paused"
    assert worker.get_lane_status()["active_job_ids"] == []
    assert worker.get_lane_status()["external_job_id"] is None


@pytest.mark.asyncio
async def test_task_creation_failure_releases_claim(worker, monkeypatch):
    job = worker.db.create_job(site_key="telegram", destination="local", params={})

    def fail(*args, **kwargs):
        raise RuntimeError("could not start task")

    with monkeypatch.context() as patch:
        patch.setattr(asyncio, "create_task", fail)
        with pytest.raises(RuntimeError, match="could not start task"):
            await worker._launch_job(job, "telegram")
    assert worker.db.get_job(job["id"])["status"] == "queued"
    assert worker.get_lane_status()["telegram_job_id"] is None
    assert not worker._active_tasks


def test_only_explicit_graceful_restarts_requeue_once(worker):
    db = worker.db
    ids = [db.create_job(site_key="dummy", destination="local", params={})["id"] for _ in range(5)]
    queued, crashed, restart, paused, unmarked = ids
    db.update_job(crashed, status="running", auto_resume=True, checkpoint={"step": 1})
    db.update_job(restart, status="paused_for_restart", auto_resume=True, checkpoint={"step": 2})
    db.update_job(paused, status="paused", auto_resume=True)
    db.update_job(unmarked, status="paused_for_restart", auto_resume=False)
    assert [r["id"] for r in db.recover_restart_interrupted_jobs()] == [restart]
    assert db.recover_restart_interrupted_jobs() == []
    assert db.get_job(crashed)["status"] == "failed"
    assert db.get_job_checkpoint(crashed) == {"step": 1}
    assert db.get_job_checkpoint(restart) == {"step": 2}
    assert db.get_next_queued_job()["id"] == restart
    assert db.get_job(queued)["status"] == "queued"
    assert db.get_job(paused)["status"] == "paused"
    assert db.get_job(unmarked)["status"] == "paused_for_restart"


@pytest.mark.asyncio
async def test_disk_pause_both_lanes_and_resume_while_alert_in_flight(worker, monkeypatch):
    db = worker.db
    triggered = asyncio.Event()
    release_alert = asyncio.Event()
    sibling_ready = asyncio.Event()
    sibling_checked = asyncio.Event()
    calls = []

    async def alert(*args):
        triggered.set()
        await release_alert.wait()

    async def run(ctx, params, creds):
        calls.append(ctx.job_id)
        if ctx.job_id == sibling:
            sibling_ready.set()
            await triggered.wait()
            await ctx.check_control()
            sibling_checked.set()
        elif ctx.job_id == first and calls.count(first) == 1:
            await sibling_ready.wait()
            raise DiskSpaceGuardTriggered(14.0, 15.0)
        return []

    monkeypatch.setattr("app.worker.send_discord_alert", alert)
    for key in ("telegram", "dummy"):
        worker.registry._builtins[key] = SimpleNamespace(run_job=run)
    first, sibling, queued = [
        db.create_job(site_key=key, destination="local", params={})["id"]
        for key in ("telegram", "dummy", "dummy")
    ]
    db.update_job(first, auto_resume=True)
    await worker.start()
    try:
        await asyncio.wait_for(triggered.wait(), timeout=4)
        for jid in (first, sibling, queued):
            row = db.get_job(jid)
            assert row["status"] == "paused" and not row["auto_resume"]
        assert (await worker.resume_job(first))["status"] == "queued"
        release_alert.set()
        await wait_for_status(db, first, "completed")
        assert calls.count(first) == 2
        assert not sibling_checked.is_set()
        await worker.resume_job(sibling)
        await wait_for_status(db, sibling, "completed")
        assert sibling_checked.is_set() and calls.count(sibling) == 1
        assert queued not in calls
    finally:
        release_alert.set()
        await worker.stop()
