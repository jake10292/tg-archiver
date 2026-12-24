"""Tests for Fernet encryption and encrypted site_credentials SQLite storage."""

from __future__ import annotations

from pathlib import Path

import pytest
from cryptography.fernet import Fernet

from app.crypto import CryptoManager, derive_fernet_key
from app.db import Database


def test_derive_fernet_key_accepts_raw_and_passphrase() -> None:
    raw = Fernet.generate_key().decode()
    assert derive_fernet_key(raw) == raw.encode("utf-8")

    derived = derive_fernet_key("my-custom-passphrase")
    assert len(derived) == 44
    # Must be deterministic and valid for Fernet
    assert derived == derive_fernet_key("my-custom-passphrase")
    Fernet(derived)


def test_derive_fernet_key_rejects_empty() -> None:
    with pytest.raises(ValueError):
        derive_fernet_key("   ")


def test_crypto_roundtrip_and_wrong_key() -> None:
    cm1 = CryptoManager("secret-key-one")
    cm2 = CryptoManager("secret-key-two")

    token = cm1.encrypt_json({"username": "alice", "password": "s3cr3t!#"})
    assert "alice" not in token
    assert "s3cr3t" not in token
    assert cm1.decrypt_json(token) == {"username": "alice", "password": "s3cr3t!#"}

    with pytest.raises(ValueError):
        cm2.decrypt_json(token)


def test_site_credentials_encrypted_at_rest(tmp_path: Path) -> None:
    cm = CryptoManager(Fernet.generate_key().decode())
    db = Database(tmp_path / "test.db", crypto=cm)
    db.init_schema()

    cookies_txt = "# Netscape HTTP Cookie File\n.x.com\tTRUE\t/\tTRUE\t1999999999\tauth_token\tsuper_secret_token\n"
    db.save_site_credentials(
        "twitter",
        auth_type="mixed",
        cookies_raw=cookies_txt,
        cookies_format="netscape",
        cookies_meta={"count": 1, "valid": True},
        credentials={"username": "demo_user", "password": "pw_value_999"},
        last_status="ok",
    )

    # Verify raw database bytes/columns do NOT contain plaintext secrets
    with db.connect() as conn:
        raw_row = conn.execute(
            "SELECT cookies_enc, credentials_enc FROM site_credentials WHERE site_key = 'twitter'"
        ).fetchone()
        assert "super_secret_token" not in raw_row["cookies_enc"]
        assert "pw_value_999" not in raw_row["credentials_enc"]

    loaded = db.get_site_credentials("twitter")
    assert loaded is not None
    assert loaded["cookies_raw"] == cookies_txt
    assert loaded["credentials"]["username"] == "demo_user"
    assert loaded["credentials"]["password"] == "pw_value_999"
    assert loaded["cookies_meta"] == {"count": 1, "valid": True}
