"""Recovery of confirmed Telegram volumes without mixing separate 7-Zip runs."""

from __future__ import annotations

import hashlib
import json
import os
import shutil
from pathlib import Path

from app.config import Settings
from app.crypto import CryptoManager


def _digest(path: Path) -> str:
    with path.open("rb") as stream:
        return hashlib.file_digest(stream, "sha256").hexdigest()


class VolumeResume:
    """Job-scoped hard links survive disposable archive and staging cleanup."""

    def __init__(self, settings: Settings, job_id: int):
        self.root = settings.archive_dir / "pending_uploads" / f"job_{job_id}"
        self.manifest = self.root / "progress.enc"
        self.crypto = CryptoManager(settings.app_encryption_key)
        self.settings = settings
        self.state = {}

    def prepare(self, staging: Path, identity: list) -> int | None:
        # The fingerprint stays inside the encrypted journal. Never join a
        # changed source, password, channel or job to a previous set of parts.
        files = [(str(p.relative_to(staging)), _digest(p))
                 for p in sorted(staging.rglob("*")) if p.is_file()]
        payload = [self.settings.backup_channel, self.settings.zip_password, identity, files]
        fingerprint = hashlib.sha256(json.dumps(payload, sort_keys=True).encode()).hexdigest()
        self.state = {"fingerprint": fingerprint, "records": []}
        if not self.manifest.exists():
            return None
        saved = self.crypto.decrypt_json(self.manifest.read_text(encoding="ascii"))
        if saved["fingerprint"] != fingerprint:
            return None
        for item in saved["parts"][len(saved["records"]):]:
            if _digest(self.root / item["name"]) != item["digest"]:
                raise RuntimeError("Saved Telegram volume changed. Cannot safely resume this batch.")
        self.state = saved
        return saved["batch_num"]

    def start(self, batch_num: int, volumes: list[Path]) -> None:
        self.clear()
        self.root.mkdir(mode=0o700, parents=True)
        parts = []
        try:
            for volume in volumes:
                os.link(volume, self.root / volume.name)
                parts.append({"name": volume.name, "digest": _digest(volume)})
            self.state.update(batch_num=batch_num, parts=parts)
            self._save()
        except BaseException:
            self.clear()
            raise

    def _save(self) -> None:
        tmp = self.manifest.with_suffix(".tmp")
        with tmp.open("w", encoding="ascii") as stream:
            stream.write(self.crypto.encrypt_json(self.state))
            stream.flush()
            os.fsync(stream.fileno())
        tmp.replace(self.manifest)

    def confirm(self, record: dict) -> None:
        self.state["records"].append(record)
        self._save()
        # The original job directory remains under normal worker cleanup.
        (self.root / record["volume_name"]).unlink(missing_ok=True)

    def clear(self) -> None:
        shutil.rmtree(self.root, ignore_errors=True)
