"""Tests for persistent cookie-based dashboard authentication, /login, /logout, WS gate & health check."""

from __future__ import annotations

from dataclasses import replace
from pathlib import Path

from fastapi.testclient import TestClient
from starlette.websockets import WebSocketDisconnect

from app.auth import (
    SESSION_COOKIE_NAME,
    create_session_token,
    hash_password_scrypt,
    verify_password,
    verify_session_token,
)
from app.config import load_settings
from app.crypto import CryptoManager
from app.db import Database
from app.server import create_app
from tests.test_db_migration import _make_settings
from tests.test_phase3_worker_ws import _FakeTgManager


def _make_auth_app(tmp_path: Path):
    pw_hash = hash_password_scrypt("fixture-password")
    settings = replace(
        _make_settings(tmp_path),
        dashboard_user="fixture-user",
        dashboard_password_hash=pw_hash,
        session_secret="super-secret-signing-key-for-tests-123456",
    )
    db = Database(settings.db_path, crypto=CryptoManager(settings.app_encryption_key))
    db.init_schema()
    return settings, create_app(
        settings=settings,
        db=db,
        tg_manager=_FakeTgManager(settings.staging_dir),
        start_worker=False,
    )


def test_scrypt_hashing_and_token_verification() -> None:
    hashed = hash_password_scrypt("fixture-password")
    assert hashed.startswith("scrypt$")
    assert verify_password("fixture-password", hashed) is True
    assert verify_password("WrongPass!", hashed) is False

    token = create_session_token("fixture-user", "secret123", ttl_seconds=100, now_ts=1000)
    assert verify_session_token(token, expected_username="fixture-user", secret="secret123", now_ts=1050) == "fixture-user"
    assert verify_session_token(token, expected_username="OtherUser", secret="secret123", now_ts=1050) is None
    assert verify_session_token(token, expected_username="fixture-user", secret="wrong", now_ts=1050) is None
    assert verify_session_token(token + "x", expected_username="fixture-user", secret="secret123", now_ts=1050) is None
    assert verify_session_token(token, expected_username="fixture-user", secret="secret123", now_ts=1200) is None


def test_env_has_dashboard_auth_and_80mb_embed_limit(tmp_path: Path) -> None:
    env = tmp_path / "auth.env"
    env.write_text(
        "DASHBOARD_USER=fixture-user\n"
        f"DASHBOARD_PASSWORD_HASH={hash_password_scrypt('fixture-password')}\n"
        f"SESSION_SECRET={'t' * 40}\n",
        encoding="utf-8",
    )
    cfg = load_settings(env)
    assert cfg.dashboard_user == "fixture-user"
    assert cfg.dashboard_password_hash.startswith("scrypt$")
    assert verify_password("fixture-password", cfg.dashboard_password_hash)
    assert len(cfg.session_secret) >= 32
    assert cfg.discord_embed_max_mb == 80.0


def test_auth_protection_login_cookie_ws_and_logout(tmp_path: Path) -> None:
    _cfg, app = _make_auth_app(tmp_path)

    with TestClient(app, base_url="https://app.example.test") as client:
        # Public /login & styles.css reachable without login
        login_page = client.get("/login")
        assert login_page.status_code == 200
        assert "tg_archiver" in login_page.text
        assert client.get("/static/styles.css").status_code == 200

        # Browser routes redirect to /login
        r_root = client.get("/", follow_redirects=False)
        assert r_root.status_code == 302
        assert r_root.headers["location"] == "/login"

        # API routes reject with 401
        assert client.get("/api/sets").status_code == 401
        assert client.get("/api/system/status").status_code == 401
        assert client.post("/api/jobs", json={"site_key": "dummy"}).status_code == 401

        # /api/health works ONLY on direct localhost without proxy headers
        assert client.get("/api/health", headers={"Host": "127.0.0.1:8000"}).status_code == 200
        assert (
            client.get(
                "/api/health",
                headers={"Host": "app.example.test", "X-Forwarded-Proto": "https", "X-Forwarded-For": "1.2.3.4"},
            ).status_code
            == 401
        )

        # Unauthenticated WebSocket /ws/jobs is rejected before accept
        rejected = False
        try:
            with client.websocket_connect("/ws/jobs") as ws:
                ws.receive_json()
        except WebSocketDisconnect as exc:
            assert exc.code == 4401
            rejected = True
        assert rejected is True

        # Wrong password rejected without session cookie
        bad_login = client.post(
            "/login",
            data={"username": "fixture-user", "password": "WrongPassword"},
            follow_redirects=False,
        )
        assert bad_login.status_code == 401
        assert SESSION_COOKIE_NAME not in bad_login.cookies

        # Valid login via HTTPS proxy header sets Secure, HttpOnly, SameSite=Lax, 30-day cookie
        good_login = client.post(
            "/login",
            data={"username": "fixture-user", "password": "fixture-password"},
            headers={"X-Forwarded-Proto": "https"},
            follow_redirects=False,
        )
        assert good_login.status_code == 303
        assert good_login.headers["location"] == "/"
        set_cookie = good_login.headers.get("set-cookie", "")
        assert f"{SESSION_COOKIE_NAME}=" in set_cookie
        assert "HttpOnly" in set_cookie
        assert "Secure" in set_cookie
        assert "SameSite=lax" in set_cookie or "SameSite=Lax" in set_cookie
        assert "Max-Age=2592000" in set_cookie

        # Authenticated access works across HTML, proxied API, and WebSocket
        assert client.get("/").status_code == 200
        assert client.get("/api/system/status").status_code == 200
        assert client.get(
            "/api/health",
            headers={"Host": "app.example.test", "X-Forwarded-Proto": "https", "X-Forwarded-For": "1.2.3.4"},
        ).status_code == 200

        with client.websocket_connect("wss://app.example.test/ws/jobs") as ws:
            init_msg = ws.receive_json()
            assert init_msg["type"] == "init"

        # Logout clears session cookie and revokes subsequent access
        out = client.get("/logout", follow_redirects=False)
        assert out.status_code == 303
        assert out.headers["location"] == "/login"
        assert client.get("/api/system/status").status_code == 401
