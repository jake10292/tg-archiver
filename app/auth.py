"""Cookie-based session authentication for the tg_archiver dashboard."""

from __future__ import annotations

import base64
import hashlib
import hmac
import html
import json
import time
from typing import Any

from fastapi import Request

from app.passwords import hash_password_scrypt, verify_password

SESSION_COOKIE_NAME = "tg_archiver_session"
SESSION_MAX_AGE_SEC = 30 * 24 * 60 * 60  # 30 days


def _b64url_encode(data: bytes) -> str:
    return base64.urlsafe_b64encode(data).rstrip(b"=").decode("ascii")


def _b64url_decode(raw: str) -> bytes:
    padding = "=" * (-len(raw) % 4)
    return base64.urlsafe_b64decode(raw + padding)


def create_session_token(
    username: str,
    secret: str,
    *,
    ttl_seconds: int = SESSION_MAX_AGE_SEC,
    now_ts: int | None = None,
) -> str:
    """Create an HMAC-SHA256 signed session cookie token."""
    if not secret:
        raise ValueError("SESSION_SECRET must not be empty.")
    issued = int(now_ts if now_ts is not None else time.time())
    payload = {
        "u": username,
        "iat": issued,
        "exp": issued + ttl_seconds,
    }
    payload_b64 = _b64url_encode(
        json.dumps(payload, separators=(",", ":"), sort_keys=True).encode("utf-8")
    )
    sig = hmac.new(
        secret.encode("utf-8"), payload_b64.encode("ascii"), hashlib.sha256
    ).digest()
    return f"{payload_b64}.{_b64url_encode(sig)}"


def verify_session_token(
    token: str,
    *,
    expected_username: str,
    secret: str,
    now_ts: int | None = None,
) -> str | None:
    """Validate token signature, expiration, and username. Returns username or None."""
    if not token or not secret or not expected_username or "." not in token:
        return None
    try:
        payload_b64, sig_b64 = token.split(".", 1)
        expected_sig = hmac.new(
            secret.encode("utf-8"), payload_b64.encode("ascii"), hashlib.sha256
        ).digest()
        provided_sig = _b64url_decode(sig_b64)
        if not hmac.compare_digest(expected_sig, provided_sig):
            return None
        payload: dict[str, Any] = json.loads(_b64url_decode(payload_b64).decode("utf-8"))
        username = str(payload.get("u") or "")
        exp = int(payload.get("exp") or 0)
        cur_ts = int(now_ts if now_ts is not None else time.time())
        if not hmac.compare_digest(username, expected_username):
            return None
        if exp <= cur_ts:
            return None
        return username
    except Exception:
        return None


def is_https_request(request: Request) -> bool:
    """Return True if the external client connected over HTTPS (direct or via Caddy)."""
    forwarded_proto = request.headers.get("x-forwarded-proto", "")
    if forwarded_proto:
        first = forwarded_proto.split(",", 1)[0].strip().lower()
        if first == "https":
            return True
    return request.url.scheme.lower() == "https"


def is_direct_localhost_health_request(request: Request) -> bool:
    """Allow `/api/health` without login ONLY when hit directly from localhost, not via reverse proxy."""
    if request.url.path != "/api/health":
        return False
    for hdr in ("x-forwarded-for", "x-forwarded-proto", "x-forwarded-host", "forwarded"):
        if hdr in request.headers:
            return False
    client_host = (request.client.host if request.client else "") or ""
    if client_host not in {"127.0.0.1", "::1", "testclient"}:
        return False
    host_hdr = (request.headers.get("host") or "").strip().lower()
    if host_hdr:
        if host_hdr.startswith("[::1]"):
            host_only = "::1"
        else:
            host_only = host_hdr.split(":", 1)[0]
        if host_only not in {"127.0.0.1", "localhost", "::1", "testserver"}:
            return False
    return True


def render_login_html(error_msg: str = "", username_prefill: str = "") -> str:
    """Render a standalone dark-themed login page matching the dashboard aesthetic."""
    err_block = (
        f'<div class="login-error" role="alert">{html.escape(error_msg)}</div>'
        if error_msg
        else ""
    )
    prefill = html.escape(username_prefill or "")
    return f"""<!DOCTYPE html>
<html lang="en">
<head>
  <meta charset="UTF-8" />
  <meta name="viewport" content="width=device-width, initial-scale=1.0" />
  <title>Sign In — tg_archiver</title>
  <link rel="stylesheet" href="/static/styles.css" />
  <style>
    body.login-page {{
      min-height: 100vh;
      display: flex;
      align-items: center;
      justify-content: center;
      padding: 20px;
      background: var(--bg);
    }}
    .login-card {{
      width: 100%;
      max-width: 400px;
      background: var(--surface);
      border: 1px solid var(--border);
      border-radius: 12px;
      padding: 26px 24px;
      box-shadow: 0 16px 40px rgba(0, 0, 0, 0.5);
    }}
    .login-brand {{
      display: flex;
      align-items: center;
      gap: 12px;
      margin-bottom: 18px;
    }}
    .login-brand h1 {{
      margin: 0;
      font-size: 1.25rem;
    }}
    .login-error {{
      background: var(--red-soft);
      border: 1px solid rgba(248, 81, 73, 0.45);
      color: #ffdcd7;
      border-radius: 8px;
      padding: 9px 12px;
      font-size: 0.84rem;
      margin-bottom: 14px;
    }}
    .login-form {{
      display: flex;
      flex-direction: column;
      gap: 12px;
    }}
    .login-submit {{
      width: 100%;
      justify-content: center;
      padding: 10px 14px;
      margin-top: 4px;
      font-size: 0.92rem;
    }}
  </style>
</head>
<body class="login-page">
  <div class="login-card">
    <div class="login-brand">
      <span class="brand-logo">📦</span>
      <div>
        <h1>tg_archiver</h1>
        <p class="subtitle">Sign in to access your archive &amp; downloader</p>
      </div>
    </div>
    {err_block}
    <form class="login-form" method="post" action="/login">
      <label class="field">
        <span>Username</span>
        <input type="text" name="username" value="{prefill}" autocomplete="username" autocapitalize="none" required autofocus />
      </label>
      <label class="field">
        <span>Password</span>
        <input type="password" name="password" autocomplete="current-password" required />
      </label>
      <button type="submit" class="btn btn-primary login-submit">Sign In</button>
    </form>
  </div>
</body>
</html>"""
