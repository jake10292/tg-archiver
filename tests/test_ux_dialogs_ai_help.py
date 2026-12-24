"""Tests for UX overhaul endpoints: Telegram dialog discovery/cache, inline AI test overrides, and schema metadata."""

from __future__ import annotations

import asyncio
from contextlib import asynccontextmanager
from types import SimpleNamespace
from typing import Any

from fastapi.testclient import TestClient

from app.ai_client import MultiProviderAIClient
from app.crypto import CryptoManager
from app.db import Database
from app.server import create_app
from tests.test_db_migration import _make_settings


class _FakeDialogTgManager:
    def __init__(self, dialogs: list[Any] | None = None, fail: Exception | None = None):
        self._lock = asyncio.Lock()
        self._dialogs = dialogs or []
        self._fail = fail

    @asynccontextmanager
    async def acquire(self):
        async with self._lock:
            if self._fail is not None:
                raise self._fail

            class _Client:
                def __init__(self, items: list[Any]):
                    self._items = items

                async def iter_dialogs(self):
                    for item in self._items:
                        yield item

            yield _Client(self._dialogs)

    async def close(self) -> None:
        return None


def test_telegram_dialogs_refresh_cache_and_title_backfill(tmp_path) -> None:
    cfg = _make_settings(tmp_path)
    crypto = CryptoManager(cfg.app_encryption_key)
    db = Database(cfg.db_path, crypto=crypto)
    db.init_schema()
    db.upsert_telegram_channel(-1001000000007, title="", role="backup", last_msg_id=42)
    db.upsert_telegram_channel(-1001122334455, title="", role="source", last_msg_id=1234)

    fake_dialogs = [
        SimpleNamespace(
            id=-1001122334455,
            name="Photography Archive Source",
            is_channel=True,
            is_group=False,
            entity=SimpleNamespace(
                title="Photography Archive Source",
                username="photography_src",
                megagroup=False,
                participants_count=5120,
            ),
        ),
        SimpleNamespace(
            id=-1001000000007,
            name="Private Vault Backup",
            is_channel=True,
            is_group=True,
            entity=SimpleNamespace(
                title="Private Vault Backup",
                username=None,
                megagroup=True,
                participants_count=3,
            ),
        ),
        SimpleNamespace(
            id=-987654321,
            name="Photography Discussion Group",
            is_channel=False,
            is_group=True,
            entity=SimpleNamespace(
                title="Photography Discussion Group",
                username=None,
                participants_count=88,
            ),
        ),
        SimpleNamespace(
            id=12345678,
            name="Random Friend DM",
            is_channel=False,
            is_group=False,
            entity=SimpleNamespace(first_name="Friend"),
        ),
    ]

    app = create_app(
        settings=cfg,
        db=db,
        tg_manager=_FakeDialogTgManager(fake_dialogs),
        start_worker=False,
    )
    with TestClient(app) as client:
        initial = client.get("/api/telegram/dialogs")
        assert initial.status_code == 200
        assert initial.json()["dialogs"] == []
        assert initial.json()["refreshed_at"] is None

        refreshed = client.post("/api/telegram/dialogs/refresh")
        assert refreshed.status_code == 200
        body = refreshed.json()
        assert body["count"] == 3
        assert body["refreshed_at"] is not None

        by_id = {d["channel_id"]: d for d in body["dialogs"]}
        assert 12345678 not in by_id
        assert by_id[-1001122334455]["title"] == "Photography Archive Source"
        assert by_id[-1001122334455]["username"] == "photography_src"
        assert by_id[-1001122334455]["entity_type"] == "channel"
        assert by_id[-1001122334455]["registered_role"] == "source"
        assert by_id[-1001122334455]["registered_last_msg_id"] == 1234

        assert by_id[-1001000000007]["entity_type"] == "supergroup"
        assert by_id[-1001000000007]["registered_role"] == "backup"
        assert by_id[-987654321]["entity_type"] == "group"

        # Verify cached read without hitting Telegram again + title backfill on telegram_channels
        cached = client.get("/api/telegram/dialogs").json()
        assert len(cached["dialogs"]) == 3

        ch_list = client.get("/api/telegram/channels").json()["channels"]
        ch_by_id = {c["channel_id"]: c for c in ch_list}
        assert ch_by_id[-1001122334455]["title"] == "Photography Archive Source"
        assert ch_by_id[-1001000000007]["title"] == "Private Vault Backup"


def test_telegram_dialogs_refresh_failure_returns_503(tmp_path) -> None:
    cfg = _make_settings(tmp_path)
    crypto = CryptoManager(cfg.app_encryption_key)
    db = Database(cfg.db_path, crypto=crypto)
    db.init_schema()

    app = create_app(
        settings=cfg,
        db=db,
        tg_manager=_FakeDialogTgManager(fail=RuntimeError("Session not authorized")),
        start_worker=False,
    )
    with TestClient(app) as client:
        resp = client.post("/api/telegram/dialogs/refresh")
        assert resp.status_code == 503
        assert "Session not authorized" in resp.json()["detail"]


def test_ai_test_inline_override_does_not_overwrite_saved_settings(tmp_path, monkeypatch) -> None:
    cfg = _make_settings(tmp_path)
    crypto = CryptoManager(cfg.app_encryption_key)
    db = Database(cfg.db_path, crypto=crypto)
    db.init_schema()

    seen_configs: list[Any] = []

    async def fake_test_connection(self) -> dict[str, Any]:
        seen_configs.append(self.config)
        return {
            "ok": True,
            "provider": self.config.provider,
            "model": self.config.model,
            "message": f"Tested {self.config.provider}:{self.config.model}",
        }

    monkeypatch.setattr(MultiProviderAIClient, "test_connection", fake_test_connection)

    app = create_app(settings=cfg, db=db, tg_manager=_FakeDialogTgManager(), start_worker=False)
    with TestClient(app) as client:
        save_resp = client.put(
            "/api/ai/settings",
            json={
                "provider": "gemini",
                "models": {"gemini": "gemini-2.5-flash"},
                "api_keys": {"gemini": "saved-gem-key"},
                "ollama_base_url": "http://127.0.0.1:11434",
                "vision_enabled": False,
            },
        )
        assert save_resp.status_code == 200

        # Test unsaved inline values for OpenAI without mutating saved Gemini settings
        inline_resp = client.post(
            "/api/ai/test",
            json={
                "provider": "openai",
                "model": "gpt-4o",
                "api_key": "inline-oai-key",
                "vision_enabled": True,
            },
        )
        assert inline_resp.status_code == 200
        assert inline_resp.json()["provider"] == "openai"
        assert inline_resp.json()["model"] == "gpt-4o"
        assert seen_configs[-1].provider == "openai"
        assert seen_configs[-1].model == "gpt-4o"
        assert seen_configs[-1].api_key == "inline-oai-key"
        assert seen_configs[-1].vision_enabled is True

        # Empty body still uses stored encrypted Gemini settings
        saved_resp = client.post("/api/ai/test")
        assert saved_resp.status_code == 200
        assert saved_resp.json()["provider"] == "gemini"
        assert seen_configs[-1].api_key == "saved-gem-key"

        persisted = client.get("/api/ai/settings").json()
        assert persisted["provider"] == "gemini"
        assert persisted["has_keys"]["openai"] is False


def test_provider_schemas_help_advanced_and_clean_labels(tmp_path) -> None:
    cfg = _make_settings(tmp_path)
    crypto = CryptoManager(cfg.app_encryption_key)
    db = Database(cfg.db_path, crypto=crypto)
    db.init_schema()

    app = create_app(settings=cfg, db=db, tg_manager=_FakeDialogTgManager(), start_worker=False)
    with TestClient(app) as client:
        custom_resp = client.post(
            "/api/providers/custom",
            json={
                "display_name": "DemoSite",
                "base_url": "https://example.org",
                "default_engine": "ai_scraper",
                "default_destination": "telegram",
            },
        )
        assert custom_resp.status_code == 200

        providers = client.get("/api/providers").json()["providers"]
        assert len(providers) >= 6
        for p in providers:
            if p["site_key"] == "telegram":
                assert p["supports_ai_mode"] is False
            for field in p["params"]:
                assert isinstance(field.get("advanced"), bool)
                assert (field.get("help") or "").strip(), f"Missing help on {p['site_key']}.{field['key']}"
            for lfield in p["auth"].get("login_fields", []):
                assert (lfield.get("help") or "").strip(), f"Missing auth help on {p['site_key']}.{lfield['key']}"

            # Verify no lingering '(Phase 4)' in engine options
            for field in p["params"]:
                for opt in field.get("options", []):
                    assert "(Phase 4)" not in str(opt.get("label", ""))
