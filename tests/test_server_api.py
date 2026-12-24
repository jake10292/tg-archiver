"""Tests for Phase 2 FastAPI backend endpoints and static UI serving."""

from __future__ import annotations

from contextlib import asynccontextmanager
from datetime import datetime, timezone
from pathlib import Path
from types import SimpleNamespace

from fastapi.testclient import TestClient

from app.config import load_settings
from app.crypto import CryptoManager
from app.db import Database
from app.migrate import run_migration
from app.server import create_app
from tests.test_db_migration import _make_settings, _seed_legacy_files


class _MockTelegramClient:
    def __init__(self, messages):
        self._messages = messages

    async def get_input_entity(self, target):
        return target

    async def get_dialogs(self):
        return []

    async def iter_messages(self, entity, reverse=False):
        for m in self._messages if reverse else reversed(self._messages):
            yield m


class _MockTelegramManager:
    def __init__(self, messages):
        self._client = _MockTelegramClient(messages)
        self.closed = False

    @asynccontextmanager
    async def acquire(self):
        yield self._client

    async def close(self):
        self.closed = True


def _build_test_client(tmp_path: Path) -> tuple[TestClient, Path]:
    _seed_legacy_files(tmp_path)
    settings = _make_settings(tmp_path)
    db = Database(settings.db_path, crypto=CryptoManager(settings.app_encryption_key))
    run_migration(settings, db)

    dt = datetime(2026, 11, 20, 12, 0, 0, tzinfo=timezone.utc)
    fake_msgs = [
        SimpleNamespace(
            id=112,
            raw_text="Batch #0047 (backup_0047.7z.001)",
            file=SimpleNamespace(name="backup_0047.7z.001", size=1992294400),
            date=dt,
        ),
        SimpleNamespace(
            id=113,
            raw_text="Batch #0047 (backup_0047.7z.002)",
            file=SimpleNamespace(name="backup_0047.7z.002", size=1208360963),
            date=dt,
        ),
    ]
    mgr = _MockTelegramManager(fake_msgs)
    app = create_app(settings=settings, db=db, tg_manager=mgr)
    return TestClient(app), settings.index_csv_path


def test_default_bind_host_port_from_env(tmp_path: Path) -> None:
    cfg = load_settings(tmp_path / "empty.env")
    assert cfg.host == "127.0.0.1"
    assert cfg.port == 8000


def test_ui_static_and_health(tmp_path: Path) -> None:
    client, _ = _build_test_client(tmp_path)
    with client:
        r_root = client.get("/")
        assert r_root.status_code == 200
        assert "tg_archiver" in r_root.text
        assert "/static/app.js" in r_root.text

        assert client.get("/static/app.js").status_code == 200
        assert client.get("/static/styles.css").status_code == 200
        assert client.get("/api/health").json() == {"status": "ok"}


def test_system_status_facets_and_secrets(tmp_path: Path) -> None:
    client, csv_path = _build_test_client(tmp_path)
    with client:
        status = client.get("/api/system/status")
        assert status.status_code == 200
        body = status.json()
        assert body["disk"]["guard_min_free_gb"] == 15.0
        assert body["stats"]["grouped_sets"] == 3
        assert body["stats"]["batches"] == 4
        assert body["pipeline"]["next_batch_num"] == 61
        assert body["pipeline"]["last_msg_id"] == 38894

        facets = client.get("/api/facets")
        assert facets.status_code == 200
        fbody = facets.json()
        assert any(c["name"] == "#Z" for c in fbody["top_creators"])
        assert any(t["tag"] == "#city" for t in fbody["top_tags"])

        pwd = client.get("/api/secrets/zip-password")
        assert pwd.status_code == 200
        assert pwd.json()["zip_password"] == "TestPassword!"

        exp = client.post("/api/export-csv")
        assert exp.status_code == 200
        assert exp.json()["exported_rows"] == 5
        assert csv_path.exists()


def test_search_sets_and_backfill_endpoint(tmp_path: Path) -> None:
    client, _ = _build_test_client(tmp_path)
    with client:
        # FTS5 creator + refcode + grouped split-batch queries
        r_initial = client.get("/api/sets", params={"q": "#Z"})
        assert r_initial.status_code == 200
        assert r_initial.json()["total"] == 1

        r_prefix = client.get("/api/sets", params={"q": "Cloud"})
        assert r_prefix.status_code == 200
        jdata = r_prefix.json()
        assert jdata["total"] == 1
        assert jdata["items"][0]["batch_nums"] == [47, 48]

        # Same-day inclusive date_to filter
        r_date = client.get(
            "/api/sets", params={"date_from": "2026-11-20", "date_to": "2026-11-20"}
        )
        assert r_date.status_code == 200
        assert r_date.json()["total"] == 1

        # Invalid batch_num returns 400 cleanly
        r_bad = client.get("/api/sets", params={"batch_num": "not_a_number"})
        assert r_bad.status_code == 400

        # Backfill dry-run then live
        dry = client.post("/api/backfill-links", json={"dry_run": True})
        assert dry.status_code == 200
        assert dry.json()["matched_volumes"] == 2
        assert dry.json()["dry_run"] is True

        live = client.post("/api/backfill-links", json={"dry_run": False})
        assert live.status_code == 200
        assert live.json()["updated_volumes"] == 2

        # Verify links now appear in search results
        after = client.get("/api/sets", params={"q": "Cloud"}).json()
        vols = {v["volume_name"]: v for v in after["items"][0]["volumes"]}
        assert vols["backup_0047.7z.001"]["web_link"] == "https://t.me/c/1000000007/112"
        assert vols["backup_0047.7z.002"]["tg_link"] == "tg://privatepost?channel=1000000007&post=113"
