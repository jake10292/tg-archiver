"""Fernet symmetric encryption utilities for storing site credentials & cookies at rest."""

from __future__ import annotations

import base64
import hashlib
import json
from typing import Any

from cryptography.fernet import Fernet, InvalidToken


def derive_fernet_key(secret: str) -> bytes:
    """Return a valid 32-byte URL-safe base64 Fernet key from `secret`."""
    cleaned = (secret or "").strip()
    if not cleaned:
        raise ValueError("APP_ENCRYPTION_KEY must not be empty.")

    raw_bytes = cleaned.encode("utf-8")
    try:
        decoded = base64.urlsafe_b64decode(raw_bytes)
        if len(decoded) == 32 and base64.urlsafe_b64encode(decoded) == raw_bytes:
            return raw_bytes
    except Exception:
        pass

    digest = hashlib.sha256(raw_bytes).digest()
    return base64.urlsafe_b64encode(digest)


class CryptoManager:
    """Encrypts and decrypts sensitive strings and JSON payloads using Fernet."""

    def __init__(self, key_or_secret: str):
        self._fernet = Fernet(derive_fernet_key(key_or_secret))

    def encrypt_str(self, plaintext: str) -> str:
        """Encrypt a UTF-8 string into a Fernet token string."""
        if plaintext is None:
            raise ValueError("Cannot encrypt None.")
        return self._fernet.encrypt(plaintext.encode("utf-8")).decode("ascii")

    def decrypt_str(self, token: str) -> str:
        """Decrypt a Fernet token string back into UTF-8 plaintext."""
        try:
            return self._fernet.decrypt(token.encode("ascii")).decode("utf-8")
        except InvalidToken as exc:
            raise ValueError("Failed to decrypt payload: invalid key or corrupted token.") from exc

    def encrypt_json(self, data: Any) -> str:
        """Serialize `data` as JSON and encrypt it."""
        serialized = json.dumps(data, ensure_ascii=False, separators=(",", ":"))
        return self.encrypt_str(serialized)

    def decrypt_json(self, token: str) -> Any:
        """Decrypt a Fernet token and deserialize JSON."""
        return json.loads(self.decrypt_str(token))
