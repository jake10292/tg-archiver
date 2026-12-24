"""Tests for Phase 3 JobQueueManager, disk-space guard, staging cleanup, Telegram upload, and WebSocket."""

from __future__ import annotations

import asyncio
from contextlib import asynccontextmanager
from dataclasses import replace
from pathlib import Path
from types import SimpleNamespace
from typing import Any

from fastapi.testclient import TestClient

from app.archiver_core import StagedBundle
from app.crypto import CryptoManager
from app.db import Database
from app.providers.base import AuthSchema, BaseSiteProvider, JobContext, ProviderSchema
from app.server import create_app
from tests.test_db_migration import _make_settings


class _DummyUploadProvider(BaseSiteProvider):
    def __init__(self, assert_staging_deleted_on_upload: dict[str, Any] | None = None):
        self._flag = assert_staging_deleted_on_upload

    def get_schema(self) -> ProviderSchema:
        return ProviderSchema(
            site_key="dummy",
            display_name="Dummy",
            icon="🧪",
            description="Test provider",
            auth=AuthSchema(supports_cookies=False),
            params=[],
        )

    async def run_job(self, ctx: JobContext, params: dict[str, Any], creds: dict[str, Any] | None) -> list[StagedBundle]:
        bundle_dir = ctx.staging_dir / "2026-12-06_dummy_set"
        bundle_dir.mkdir(parents=True, exist_ok=True)
        (bundle_dir / "001.jpg").write_bytes(b"fake-image-payload-12345")
        await ctx.log("Downloaded 1 test file.")
        return [
            StagedBundle(
                folder_name="2026-12-06_dummy_set",
                staging_path=bundle_dir,
                source_site="dummy",
                post_date="2026-12-06 00:00:00",
                file_count=1,
                caption="#DemoAuthor | Dummy test set",
                creator_name="#DemoAuthor",
                all_tags="#DemoAuthor #dummy",
                set_group_key="dummy:test1",
            )
        ]


class _FakeTgClientForUpload:
    def __init__(self, staging_root: Path):
        self.staging_root = staging_root
        self.sent_files: list[dict[str, Any]] = []
        self.staging_was_empty_before_upload = False

    async def get_input_entity(self, target: int) -> int:
        return target

    async def get_dialogs(self) -> list:
        return []

    async def send_file(self, channel: int, file: str, caption: str = "", **kwargs) -> SimpleNamespace:
        # Hard constraint check: temp_staging MUST already be cleared before upload begins!
        leftover_files = [p for p in self.staging_root.rglob("*") if p.is_file()]
        self.staging_was_empty_before_upload = len(leftover_files) == 0
        self.sent_files.append({"channel": channel, "file": file, "caption": caption})
        return SimpleNamespace(id=500 + len(self.sent_files))


class _FakeTgManager:
    def __init__(self, staging_root: Path):
        self.client = _FakeTgClientForUpload(staging_root)

    @asynccontextmanager
    async def acquire(self):
        yield self.client

    async def close(self):
        pass


def test_local_job_and_websocket_streaming(tmp_path: Path) -> None:
    settings = _make_settings(tmp_path)
    db = Database(settings.db_path, crypto=CryptoManager(settings.app_encryption_key))
    app = create_app(settings=settings, db=db, tg_manager=_FakeTgManager(settings.staging_dir), start_worker=True)
    app.state.registry._builtins["dummy"] = _DummyUploadProvider()

    with TestClient(app) as client:
        with client.websocket_connect("/ws/jobs") as ws:
            init_msg = ws.receive_json()
            assert init_msg["type"] == "init"
            assert "disk" in init_msg

            enq = client.post(
                "/api/jobs",
                json={"site_key": "dummy", "mode": "standard", "destination": "local", "params": {}},
            )
            assert enq.status_code == 200
            job_id = enq.json()["job"]["id"]

            seen_completed = False
            for _ in range(25):
                ev = ws.receive_json()
                if ev.get("type") == "job_updated" and ev.get("job", {}).get("id") == job_id:
                    if ev["job"]["status"] == "completed":
                        seen_completed = True
                        break
            assert seen_completed is True

        # Verify local set is now searchable in Archive Browser
        search = client.get("/api/sets", params={"q": "DemoAuthor"}).json()
        assert search["total"] == 1
        assert search["items"][0]["parts"][0]["local_path"] != ""


def test_telegram_destination_packs_clears_staging_before_upload(tmp_path: Path) -> None:
    settings = _make_settings(tmp_path)
    db = Database(settings.db_path, crypto=CryptoManager(settings.app_encryption_key))
    tg_mgr = _FakeTgManager(settings.staging_dir)
    app = create_app(settings=settings, db=db, tg_manager=tg_mgr, start_worker=True)
    app.state.registry._builtins["dummy"] = _DummyUploadProvider()

    with TestClient(app) as client:
        enq = client.post(
            "/api/jobs",
            json={"site_key": "dummy", "mode": "standard", "destination": "telegram", "params": {}},
        )
        assert enq.status_code == 200
        job_id = enq.json()["job"]["id"]

        for _ in range(30):
            j = client.get("/api/jobs").json()["jobs"][0]
            if j["id"] == job_id and j["status"] in {"completed", "failed"}:
                break
            import time
            time.sleep(0.1)

        assert j["status"] == "completed", j.get("error_text")
        assert tg_mgr.client.staging_was_empty_before_upload is True
        assert len(tg_mgr.client.sent_files) == 1
        assert "backup_0001.7z" in tg_mgr.client.sent_files[0]["caption"]

        search = client.get("/api/sets", params={"q": "DemoAuthor"}).json()
        assert search["total"] == 1
        vols = search["items"][0]["volumes"]
        assert len(vols) == 1
        assert vols[0]["web_link"] == "https://t.me/c/1000000007/501"
        assert settings.index_csv_path.exists()


def test_disk_space_guard_pauses_jobs_and_alerts_discord(tmp_path: Path, monkeypatch) -> None:
    settings = replace(_make_settings(tmp_path), disk_guard_min_free_gb=999999.0, discord_webhook_url="https://discord.invalid/hook")
    db = Database(settings.db_path, crypto=CryptoManager(settings.app_encryption_key))
    alerts: list[str] = []

    async def fake_discord(url: str, msg: str) -> None:
        alerts.append(msg)

    monkeypatch.setattr("app.worker.send_discord_alert", fake_discord)

    app = create_app(settings=settings, db=db, tg_manager=_FakeTgManager(settings.staging_dir), start_worker=True)
    app.state.registry._builtins["dummy"] = _DummyUploadProvider()

    with TestClient(app) as client:
        enq = client.post(
            "/api/jobs",
            json={"site_key": "dummy", "mode": "standard", "destination": "local", "params": {}},
        )
        assert enq.status_code == 200
        job_id = enq.json()["job"]["id"]

        for _ in range(25):
            j = client.get("/api/jobs").json()["jobs"][0]
            if j["id"] == job_id and j["status"] == "paused":
                break
            import time
            time.sleep(0.1)

        assert j["status"] == "paused"
        assert "Disk space guard triggered" in j["error_text"]
        assert len(alerts) >= 1
        assert "Disk Space Guard Alert" in alerts[0]
