"""Tests for collapsible Archive Volumes UI, graceful restart checkpointing, and provider resume."""

from __future__ import annotations

import asyncio
import dataclasses
import sqlite3
import threading
import time
from contextlib import asynccontextmanager
from pathlib import Path
from types import SimpleNamespace
from typing import Any
from unittest.mock import patch

import httpx
import pytest
import uvicorn
from fastapi.testclient import TestClient

import app.server as server_mod
from app.auth import hash_password_scrypt
from app.config import Settings, load_settings
from app.crypto import CryptoManager
from app.db import Database
from app.providers.base import BaseSiteProvider, JobContext, ProviderSchema
from app.providers.mediafire import MediaFireProvider
from app.providers.registry import ProviderRegistry
from app.server import create_app
from app.telegram_client import TelegramSessionManager
from app.worker import JobQueueManager


def _make_settings(tmp_path: Path, **overrides: Any) -> Settings:
    kw: dict[str, Any] = {
        "base_dir": tmp_path,
        "db_path": tmp_path / "archiver.db",
        "session_path": tmp_path / "archiver_session",
        "staging_dir": tmp_path / "temp_staging",
        "archive_dir": tmp_path / "temp_archives",
        "thumbnails_dir": tmp_path / "thumbnails",
        "hosted_media_dir": tmp_path / "temp_hosted_media",
        "index_csv_path": tmp_path / "master_index.csv",
        "progress_json_path": tmp_path / "progress.json",
        "parent_cache_json_path": tmp_path / "parent_cache.json",
        "api_id": 12345,
        "api_hash": "0123456789abcdef",
        "zip_password": "test-zip-password",
        "app_encryption_key": "test-master-secret",
        "disk_guard_min_free_gb": 0.01,
        "dashboard_user": "",
        "dashboard_password_hash": "",
        "session_secret": "",
    }
    kw.update(overrides)
    return dataclasses.replace(load_settings(tmp_path / "nonexistent.env"), **kw)


class _DummyTgManager:
    @asynccontextmanager
    async def acquire(self, **_kw: Any):
        yield SimpleNamespace()

    async def close(self) -> None:
        return None


def test_db_idempotent_checkpoint_migration_and_ordering(tmp_path: Path) -> None:
    """Legacy `jobs` table missing `checkpoint_json`/`auto_resume` migrates cleanly without data loss."""
    db_path = tmp_path / "legacy.db"
    conn = sqlite3.connect(str(db_path))
    conn.execute(
        """
        CREATE TABLE jobs (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            site_key TEXT NOT NULL,
            job_type TEXT NOT NULL DEFAULT 'standard',
            destination TEXT NOT NULL DEFAULT 'telegram',
            status TEXT NOT NULL DEFAULT 'queued',
            params_json TEXT NOT NULL DEFAULT '{}',
            progress_json TEXT NOT NULL DEFAULT '{}',
            error_text TEXT NOT NULL DEFAULT '',
            created_at TEXT NOT NULL,
            started_at TEXT,
            finished_at TEXT
        )
        """
    )
    conn.execute(
        "INSERT INTO jobs(site_key, status, created_at) VALUES ('mediafire', 'paused', '2026-01-01T00:00:00Z')"
    )
    conn.commit()
    conn.close()

    cfg = _make_settings(tmp_path, db_path=db_path)
    db = Database(db_path, crypto=CryptoManager(cfg.app_encryption_key))
    db.init_schema()

    legacy_row = db.get_job(1)
    assert legacy_row is not None
    assert legacy_row["status"] == "paused"
    assert legacy_row["auto_resume"] is False
    assert legacy_row["checkpoint"] == {}

    ckpt = db.update_job_checkpoint(1, {"completed_units": ["u1"], "units_total": 3})
    assert ckpt == {"completed_units": ["u1"], "units_total": 3}
    assert db.get_job_checkpoint(1) == {"completed_units": ["u1"], "units_total": 3}

    # Verify auto_resume=1 recovered job precedes older regular queued job in same lane
    q_old = db.create_job(site_key="mediafire", destination="local", params={"label": "old-queued"})
    r_newer = db.create_job(site_key="mediafire", destination="local", params={"label": "newer-restarting"})
    db.update_job(r_newer["id"], status="running")
    db.mark_jobs_paused_for_restart([r_newer["id"]])
    recovered = db.recover_restart_interrupted_jobs()
    assert [j["id"] for j in recovered] == [r_newer["id"]]
    next_ext = db.get_next_queued_job_for_lane("external")
    assert next_ext is not None and next_ext["id"] == r_newer["id"]
    assert q_old["id"] < r_newer["id"]


@pytest.mark.asyncio
async def test_graceful_restart_pauses_active_preserves_user_pause_and_resumes_front_of_lane(
    tmp_path: Path,
) -> None:
    """Graceful restart marks running jobs `paused_for_restart` (`auto_resume=1`), leaves user pauses untouched, cleans temp dirs, and resumes at lane front."""
    cfg = _make_settings(tmp_path)
    db = Database(cfg.db_path, crypto=CryptoManager(cfg.app_encryption_key))
    db.init_schema()
    db.set_parallel_external_lane(True)

    run_order: list[tuple[int, str, dict[str, Any]]] = []
    started_active = asyncio.Event()
    proceed_after_restart = asyncio.Event()

    class _CheckpointingProvider(BaseSiteProvider):
        def get_schema(self) -> ProviderSchema:
            return ProviderSchema(site_key="dummy_ext", display_name="DummyExt")

        async def run_job(self, ctx: JobContext, params: dict[str, Any], _creds: Any) -> list[Any]:
            label = str(params.get("label") or "")
            run_order.append((ctx.job_id, label, dict(ctx.checkpoint)))
            if label == "active-ext":
                # Simulate committed batch #1 checkpoint + uncommitted temp files in staging/archives
                if ctx.save_checkpoint:
                    await ctx.save_checkpoint({"step": 1, "completed_units": ["part_a"]})
                (ctx.staging_dir / "partial_wave.bin").parent.mkdir(parents=True, exist_ok=True)
                (ctx.staging_dir / "partial_wave.bin").write_bytes(b"half-downloaded")
                (ctx.archive_dir / "partial.7z.001").parent.mkdir(parents=True, exist_ok=True)
                (ctx.archive_dir / "partial.7z.001").write_bytes(b"half-packed")

                if not proceed_after_restart.is_set():
                    started_active.set()
                    while True:
                        await ctx.check_control()
                        await asyncio.sleep(0.05)
                # After restart resume: verify checkpoint survived and complete
                assert ctx.checkpoint.get("completed_units") == ["part_a"]
                return []
            if label == "user-paused":
                return []
            return []

    registry = ProviderRegistry(db)
    registry._builtins["dummy_ext"] = _CheckpointingProvider()
    worker = JobQueueManager(settings=cfg, db=db, tg_manager=_DummyTgManager(), registry=registry)
    await worker.start()

    try:
        # Job 1: user manually pauses an older job BEFORE Job 2/3
        user_paused = await worker.enqueue_job(
            site_key="dummy_ext", destination="local", params={"label": "user-paused"}
        )
        await worker.pause_job(user_paused["id"])

        # Job 2: lower ID queued job behind our soon-to-be-active Job 3? Actually create queued first paused briefly or pause lane:
        # Wait: make active-ext run while queued-later waits in External lane
        active_job = await worker.enqueue_job(
            site_key="dummy_ext", destination="local", params={"label": "active-ext"}
        )
        await asyncio.wait_for(started_active.wait(), timeout=3.0)
        # Wait briefly until checkpoint step=1 has flushed to SQLite
        deadline = time.monotonic() + 2.0
        while time.monotonic() < deadline:
            if db.get_job_checkpoint(active_job["id"]).get("step") == 1:
                break
            await asyncio.sleep(0.02)

        queued_later = await worker.enqueue_job(
            site_key="dummy_ext", destination="local", params={"label": "queued-later"}
        )
        # Also test a lower-ID queued job artificially (to prove auto_resume=1 beats lower regular queued id)
        queued_front_id_row = db.create_job(
            site_key="dummy_ext", destination="local", params={"label": "queued-regular"}
        )
        # Swap a lower-id synthetic regular row only if needed; here queued_later id > active_job id,
        # and let's verify active_job executes BEFORE queued_later and queued_front_id_row!

        paused_ids = await worker.prepare_graceful_restart(timeout_sec=5.0)
        assert paused_ids == [active_job["id"]]

        mid_active = db.get_job(active_job["id"])
        mid_user_paused = db.get_job(user_paused["id"])
        mid_queued = db.get_job(queued_later["id"])

        assert mid_active is not None
        assert mid_active["status"] == "paused_for_restart"
        assert mid_active["auto_resume"] is True
        assert mid_active["finished_at"] is None
        assert mid_active["checkpoint"].get("completed_units") == ["part_a"]
        assert any("Server restart requested" in ln for ln in worker.get_logs(active_job["id"]))
        assert not (cfg.staging_dir / f"job_{active_job['id']}").exists()
        assert not (cfg.archive_dir / f"job_{active_job['id']}").exists()

        assert mid_user_paused is not None
        assert mid_user_paused["status"] == "paused"
        assert mid_user_paused["auto_resume"] is False

        assert mid_queued is not None
        assert mid_queued["status"] == "queued"
        assert mid_queued["auto_resume"] is False
    finally:
        await worker.stop()

    # Boot fresh worker (simulating fresh process after restart)
    proceed_after_restart.set()
    run_order.clear()
    worker2 = JobQueueManager(settings=cfg, db=db, tg_manager=_DummyTgManager(), registry=registry)
    await worker2.start()
    try:
        deadline = time.monotonic() + 4.0
        while time.monotonic() < deadline:
            r1 = db.get_job(active_job["id"])
            r2 = db.get_job(queued_later["id"])
            r3 = db.get_job(queued_front_id_row["id"])
            if (
                r1 and r1["status"] == "completed"
                and r2 and r2["status"] == "completed"
                and r3 and r3["status"] == "completed"
            ):
                break
            await asyncio.sleep(0.04)

        assert db.get_job(active_job["id"])["status"] == "completed"
        assert db.get_job(queued_later["id"])["status"] == "completed"
        assert db.get_job(queued_front_id_row["id"])["status"] == "completed"
        # User-paused job NEVER auto-resumed!
        assert db.get_job(user_paused["id"])["status"] == "paused"
        assert db.get_job(user_paused["id"])["auto_resume"] is False

        # Recovered active job ran FIRST with preserved checkpoint + auto-resume log
        assert [lbl for _jid, lbl, _ckpt in run_order] == [
            "active-ext",
            "queued-later",
            "queued-regular",
        ]
        assert run_order[0][2].get("completed_units") == ["part_a"]
        assert any(
            "Server restarted — auto-resuming from saved checkpoint" in ln
            for ln in worker2.get_logs(active_job["id"])
        )
    finally:
        await worker2.stop()


@pytest.mark.asyncio
async def test_restart_endpoint_invokes_graceful_pause_before_exit(tmp_path: Path, monkeypatch) -> None:
    """POST /api/system/restart gracefully pauses active jobs with auto_resume=1 before triggering process exit."""
    cfg = _make_settings(
        tmp_path,
        dashboard_user="admin",
        dashboard_password_hash=hash_password_scrypt("pw123"),
        session_secret="secret-xyz-123",
    )
    db = Database(cfg.db_path, crypto=CryptoManager(cfg.app_encryption_key))
    db.init_schema()

    restart_calls: list[bool] = []
    monkeypatch.setattr(server_mod, "trigger_process_restart", lambda *_a, **_kw: restart_calls.append(True))

    app = create_app(cfg, db, _DummyTgManager(), start_worker=True)
    job_started = asyncio.Event()

    class _SlowProvider(BaseSiteProvider):
        def get_schema(self) -> ProviderSchema:
            return ProviderSchema(site_key="slow_test", display_name="SlowTest")

        async def run_job(self, ctx: JobContext, _p: dict[str, Any], _c: Any) -> list[Any]:
            if ctx.save_checkpoint:
                await ctx.save_checkpoint({"wave": 2})
            job_started.set()
            while True:
                await ctx.check_control()
                await asyncio.sleep(0.05)

    app.state.registry._builtins["slow_test"] = _SlowProvider()

    with TestClient(app, base_url="https://app.example.test") as client:
        client.post("/login", data={"username": "admin", "password": "pw123"})
        # Queue job through worker and wait until running with checkpoint
        created = app.state.db.create_job(site_key="slow_test", destination="local", params={})
        app.state.worker._wake_event.set()
        deadline = time.monotonic() + 3.0
        while time.monotonic() < deadline:
            if db.get_job_checkpoint(created["id"]).get("wave") == 2:
                break
            time.sleep(0.02)

        resp = client.post("/api/system/restart")
        assert resp.status_code == 202
        data = resp.json()
        assert data["status"] == "restarting"
        assert created["id"] in data["auto_resume_job_ids"]
        assert restart_calls == [True]
        saved = db.get_job(created["id"])
        assert saved is not None
        assert saved["status"] == "paused_for_restart"
        assert saved["auto_resume"] is True
        assert saved["checkpoint"].get("wave") == 2


@pytest.mark.asyncio
async def test_mediafire_checkpoint_skips_completed_units_on_resume(tmp_path: Path) -> None:
    """Resuming a MediaFire job skips already-uploaded logical units and downloads only remaining ones."""
    cfg = _make_settings(tmp_path)
    db = Database(cfg.db_path, crypto=CryptoManager(cfg.app_encryption_key))
    db.init_schema()
    job = db.create_job(
        site_key="mediafire",
        destination="local",
        params={"urls": "https://www.mediafire.com/file/qk111111111/SetOne.zip/file\nhttps://www.mediafire.com/file/qk222222222/SetTwo.zip/file", "unpack_archives": False},
    )

    info_map = {
        "qk111111111": {"quickkey": "qk111111111", "filename": "SetOne.zip", "size": "10", "password_protected": "no"},
        "qk222222222": {"quickkey": "qk222222222", "filename": "SetTwo.zip", "size": "10", "password_protected": "no"},
    }

    def handler(request: httpx.Request) -> httpx.Response:
        u = str(request.url)
        if "file/get_info.php" in u:
            qk = request.url.params.get("quick_key", "")
            return httpx.Response(200, json={"response": {"result": "Success", "file_info": info_map[qk]}})
        for qk in info_map:
            if f"/file/{qk}/file" in u:
                return httpx.Response(200, text=f'<a id="downloadButton" href="https://dl.example.com/{qk}/file.zip">DL</a>')
        return httpx.Response(404)

    downloaded: list[str] = []
    fail_on_second = True

    async def fake_stream(_c: Any, _u: str, dest_path: Path, **_kw: Any) -> int:
        downloaded.append(dest_path.name)
        if fail_on_second and dest_path.name == "SetTwo.zip":
            raise asyncio.CancelledError()
        dest_path.parent.mkdir(parents=True, exist_ok=True)
        dest_path.write_bytes(b"PK\x05\x06" + b"\x00" * 18)
        return 22

    async def noop_log(_m: str) -> None:
        return None

    async def noop_prog(_p: dict[str, Any]) -> None:
        return None

    async def noop_ctrl() -> None:
        return None

    async def save_ckpt(upd: dict[str, Any]) -> dict[str, Any]:
        return db.update_job_checkpoint(job["id"], upd)

    provider = MediaFireProvider(
        http_client_factory=lambda: httpx.AsyncClient(transport=httpx.MockTransport(handler)),
        resolve_delay_range=(0.0, 0.0),
    )

    ctx1 = JobContext(
        job_id=job["id"],
        settings=cfg,
        db=db,
        tg_manager=_DummyTgManager(),  # type: ignore[arg-type]
        staging_dir=cfg.staging_dir / f"job_{job['id']}",
        archive_dir=cfg.archive_dir / f"job_{job['id']}",
        destination="local",
        mode="standard",
        log=noop_log,
        emit_progress=noop_prog,
        check_control=noop_ctrl,
        checkpoint=db.get_job_checkpoint(job["id"]),
        save_checkpoint=save_ckpt,
    )

    with patch("app.providers.mediafire.stream_http_download", side_effect=fake_stream):
        with pytest.raises(asyncio.CancelledError):
            await provider.run_job(ctx1, job["params"], None)

    ckpt_after_1 = db.get_job_checkpoint(job["id"])
    assert len(ckpt_after_1.get("completed_units") or []) == 1

    # Resume with persisted checkpoint -> SetOne must NOT be re-downloaded!
    fail_on_second = False
    downloaded.clear()
    logs2: list[str] = []

    async def log2(m: str) -> None:
        logs2.append(m)

    ctx2 = JobContext(
        job_id=job["id"],
        settings=cfg,
        db=db,
        tg_manager=_DummyTgManager(),  # type: ignore[arg-type]
        staging_dir=cfg.staging_dir / f"job_{job['id']}",
        archive_dir=cfg.archive_dir / f"job_{job['id']}",
        destination="local",
        mode="standard",
        log=log2,
        emit_progress=noop_prog,
        check_control=noop_ctrl,
        checkpoint=db.get_job_checkpoint(job["id"]),
        save_checkpoint=save_ckpt,
    )

    with patch("app.providers.mediafire.stream_http_download", side_effect=fake_stream):
        await provider.run_job(ctx2, job["params"], None)

    assert downloaded == ["SetTwo.zip"]
    assert any("Checkpoint skip" in ln for ln in logs2)
    rows = db.search_sets(limit=10)["items"]
    assert len(rows) == 2




def test_archive_volumes_collapsible_drawer_in_headless_chromium(tmp_path: Path) -> None:
    """Verify Archive Volumes renders default-collapsed, bulk buttons remain outside, grid uses align-items: start, and drawer scrolls <= 360px."""
    from playwright.sync_api import sync_playwright

    cfg = _make_settings(tmp_path)
    db = Database(cfg.db_path, crypto=CryptoManager(cfg.app_encryption_key))
    db.init_schema()

    volumes_25 = [
        {
            "id": i,
            "volume_name": f"backup_0099.7z.{i:03d}",
            "size_bytes": 524_288_000,
            "telegram_msg_id": 1000 + i,
            "web_link": f"https://t.me/c/1000000007/{1000 + i}",
            "tg_link": f"tg://privatepost?channel=1000000007&post={1000 + i}",
        }
        for i in range(1, 26)
    ]
    volumes_2 = [
        {
            "id": 901,
            "volume_name": "backup_0098.7z.001",
            "size_bytes": 104_857_600,
            "telegram_msg_id": 901,
            "web_link": "https://t.me/c/1000000007/901",
            "tg_link": "tg://privatepost?channel=1000000007&post=901",
        },
        {
            "id": 902,
            "volume_name": "backup_0098.7z.002",
            "size_bytes": 104_857_600,
            "telegram_msg_id": 902,
            "web_link": "https://t.me/c/1000000007/902",
            "tg_link": "tg://privatepost?channel=1000000007&post=902",
        },
    ]

    app = create_app(cfg, db, _DummyTgManager(), start_worker=False)

    # Override /api/sets via FastAPI route dependency / endpoint patch on test app instance
    for route in list(app.routes):
        if getattr(route, "path", None) == "/api/sets":
            async def _mock_sets(**_kwargs: Any):
                return {
                    "items": [
                        {
                            "set_group_key": "k:big",
                            "creator_name": "#BigPack",
                            "source_site": "telegram",
                            "source_channel_id": -1001,
                            "total_files": 500,
                            "post_date": "2026-12-10",
                            "caption": "25-volume pack",
                            "all_tags": "#BigPack",
                            "batch_nums": [99],
                            "volumes": volumes_25,
                            "parts": [],
                            "thumbs": [],
                        },
                        {
                            "set_group_key": "k:small",
                            "creator_name": "#SmallPack",
                            "source_site": "telegram",
                            "source_channel_id": -1001,
                            "total_files": 12,
                            "post_date": "2026-12-09",
                            "caption": "2-volume neighbor",
                            "all_tags": "#SmallPack",
                            "batch_nums": [98],
                            "volumes": volumes_2,
                            "parts": [],
                            "thumbs": [],
                        },
                    ],
                    "total": 2,
                    "limit": 24,
                    "offset": 0,
                    "facets": {"creators": [], "sites": ["telegram"], "batches": [99, 98], "channels": []},
                }
            route.endpoint = _mock_sets
            route.dependant.call = _mock_sets
            break

    server = uvicorn.Server(uvicorn.Config(app, host="127.0.0.1", port=0, log_level="error"))
    # Start uvicorn in a background thread cleanly to bind ephemeral port
    import socket
    sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    sock.bind(("127.0.0.1", 0))
    port = sock.getsockname()[1]
    sock.close()
    server.config.port = port
    th = threading.Thread(target=server.run, daemon=True)
    th.start()
    try:
        deadline = time.monotonic() + 5.0
        while not server.started and time.monotonic() < deadline:
            time.sleep(0.05)
        assert server.started

        with sync_playwright() as pw:
            browser = pw.chromium.launch(
                headless=True,
                executable_path=cfg.playwright_chromium_path or None,
                args=["--no-sandbox", "--disable-dev-shm-usage"],
            )
            try:
                page = browser.new_page(viewport={"width": 1280, "height": 900})
                js_errors: list[str] = []
                page.on("pageerror", lambda err: js_errors.append(str(err)))
                page.goto(f"http://127.0.0.1:{port}/", wait_until="networkidle")
                page.wait_for_selector(".set-card")

                toggles = page.locator(".volumes-toggle")
                assert toggles.count() == 2

                # Collapsed by default + bulk buttons outside drawer + combined size displayed
                first_toggle = toggles.nth(0)
                assert first_toggle.get_attribute("aria-expanded") == "false"
                lbl = first_toggle.inner_text()
                assert "Archive Volumes (25)" in lbl and "GB" in lbl
                assert first_toggle.locator(".volumes-chevron").inner_text().strip() == "▸"

                cards = page.locator(".set-card")
                first_card = cards.nth(0)
                second_card = cards.nth(1)
                assert first_card.locator(".volumes-drawer").is_hidden() is True
                # Copy buttons visible without expanding
                assert first_card.get_by_role("button", name="🔑 Copy 7z Password").is_visible()
                assert first_card.get_by_role("button", name="📋 Copy All Links (25)").is_visible()

                # Grid uses align-items: start so expanding card 1 does NOT stretch card 2
                grid_align = page.eval_on_selector(".cards-grid", "el => getComputedStyle(el).alignItems")
                assert grid_align == "start"
                before_h2 = second_card.bounding_box()["height"]

                # Expand card 1
                first_toggle.click()
                assert first_toggle.get_attribute("aria-expanded") == "true"
                assert first_toggle.locator(".volumes-chevron").inner_text().strip() == "▾"
                drawer = first_card.locator(".volumes-drawer")
                assert drawer.is_visible()
                assert drawer.locator(".volume-row").count() == 25
                drawer_box = drawer.bounding_box()
                assert drawer_box is not None and drawer_box["height"] <= 362
                overflow_y = drawer.evaluate("el => getComputedStyle(el).overflowY")
                assert overflow_y in {"auto", "scroll"}

                # Neighboring card height must stay unchanged
                after_h2 = second_card.bounding_box()["height"]
                assert abs(after_h2 - before_h2) < 2.0
                assert js_errors == []
            finally:
                browser.close()
    finally:
        server.should_exit = True
        th.join(timeout=3.0)
