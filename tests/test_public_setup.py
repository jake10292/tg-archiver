"""Public installation and onboarding using an offline Telegram transport."""
from dataclasses import replace
from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock

from fastapi.testclient import TestClient
from telethon.errors import SessionPasswordNeededError

from app.auth import hash_password_scrypt
from app.config import load_settings
from app.server import create_app
from app.share_server import create_share_app
from tests.test_ui_themes import _browser


def test_empty_install_and_telegram_setup(tmp_path, monkeypatch):
    monkeypatch.setenv("PUBLIC_URL", "https://media.example.org/")
    monkeypatch.setenv("DATA_DIR", str(tmp_path / "clean"))
    cfg = replace(load_settings(), dashboard_user="operator",
                  dashboard_password_hash=hash_password_scrypt("fixture-password"),
                  session_secret="fixture-signing-secret", app_encryption_key="fixture-key")
    assert not cfg.db_path.exists() and cfg.public_share_base_url == "https://media.example.org"
    app = create_app(cfg)
    pool = app.state.tg_manager
    fake = SimpleNamespace(is_connected=Mock(return_value=False), connect=AsyncMock(), disconnect=AsyncMock(),
                           is_user_authorized=AsyncMock(return_value=False),
                           send_code_request=AsyncMock(return_value=SimpleNamespace(phone_code_hash="challenge")),
                           sign_in=AsyncMock(side_effect=[SessionPasswordNeededError(None), True]))
    build = Mock(return_value=fake)
    monkeypatch.setattr(pool, "_build_client", build)
    path = "/api/telegram/sign-in"
    headers = {"X-Studio-Setup": "1"}
    with TestClient(app) as client:
        assert client.get("/api/health").json()["status"] == "ok"
        assert client.post(path, json={}).status_code == 401
        assert client.post("/login", json={"username": "operator", "password": "fixture-password"}).is_success
        assert client.get("/api/sets").json()["items"] == []
        assert client.post(path, json={}).status_code == 403
        def step(action, **params):
            return client.post(path, json=dict(action=action, **params), headers=headers)
        assert step("code", code="12345").status_code == 409
        key = "ab" * 16
        assert step("send", api_id=12345, api_hash=key, phone="invalid").status_code == 400
        pool._active_leases = 1
        assert step("send", api_id=12345, api_hash=key, phone="+12025550123").status_code == 409
        pool._active_leases = 0
        assert step("send", api_id=12345, api_hash=key, phone="+12025550123").json() == {"step": "code"}
        assert step("code", code="12345").json() == {"step": "password"}
        assert step("password", password="test-2fa").json() == {"step": "connected"}
        fake.sign_in.assert_any_await(phone="+12025550123", code="12345", phone_code_hash="challenge")
        build.assert_called_once()
        assert step("code", code="12345").status_code == 409
        assert key not in app.state.db.get_setting("telegram_api_enc")
    restored = create_app(cfg, start_worker=False)
    assert restored.state.tg_manager._settings.api_hash == key
    with TestClient(create_share_app(cfg)) as share:
        assert share.post(path, json={}).status_code == 404


def test_setup_form_in_both_layouts(tmp_path):
    with _browser(tmp_path) as (page, url):
        def respond(route):
            action = route.request.post_data_json["action"]
            assert route.request.headers["x-studio-setup"] == "1"
            route.fulfill(json={"step": {"send": "code", "code": "password", "password": "connected"}[action]})
        page.route("**/api/telegram/sign-in", respond)
        for layout in ("studio", "classic"):
            page.goto(url, wait_until="networkidle")
            page.click(f'[data-layout="{layout}"]')
            page.click('[data-tab-id="provider:telegram"]')
            page.get_by_text("Connect Telegram", exact=True).click()
            page.locator('[name="api_id"]').fill("12345")
            page.locator('[name="api_hash"]').fill("ab" * 16)
            page.locator('[name="phone"]').fill("+12025550123")
            page.get_by_role("button", name="Send code").click()
            page.locator('[name="code"]').fill("12345")
            page.get_by_role("button", name="Verify code").click()
            page.locator('.setup-fields [name="password"]').fill("test-2fa")
            page.get_by_role("button", name="Sign in", exact=True).click()
            page.get_by_text("Connected. Use Refresh", exact=False).wait_for()


def test_bootstrap_does_not_overwrite_secrets(tmp_path):
    import shutil
    import pytest
    from pathlib import Path
    from app.auth import verify_password
    from app.setup import initialize

    shutil.copy(Path(__file__).resolve().parents[1] / ".env.example", tmp_path)
    # Keep relative data paths inside the isolated installation.
    import os
    os.environ["DATA_DIR"] = str(tmp_path / "data")
    initialize(tmp_path, "dashboard-fixture")
    env = tmp_path / ".env"
    assert env.stat().st_mode & 0o777 == 0o600
    cfg = load_settings(env)
    assert verify_password("dashboard-fixture", cfg.dashboard_password_hash)
    assert len({cfg.zip_password, cfg.app_encryption_key, cfg.session_secret}) == 3
    assert all(len(s) >= 32 for s in (cfg.zip_password, cfg.app_encryption_key, cfg.session_secret))
    original = env.read_bytes()
    with pytest.raises(FileExistsError):
        initialize(tmp_path, "replacement-pass")
    assert env.read_bytes() == original
