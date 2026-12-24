"""Tests for Second Backup Channel Mirror settings, auto-forward, resumable backfill, and fallback downloads."""

from __future__ import annotations

import asyncio
import dataclasses
from contextlib import asynccontextmanager
from pathlib import Path
from types import SimpleNamespace
from typing import Any

import pytest
from fastapi.testclient import TestClient
from telethon.errors import FloodWaitError, MessageIdInvalidError

import app.archiver_core as archiver_core
import app.server as server_mod
from app.ai_client import MultiProviderAIClient
from app.crypto import CryptoManager
from app.db import Database
from app.mirror import (
    auto_mirror_uploaded_volumes,
    download_archived_volume_from_telegram,
    run_mirror_backfill,
)
from app.server import create_app
from tests.test_db_migration import _make_settings


class _FakeMirrorClient:
    def __init__(
        self,
        *,
        mirror_channel_id: int = -1009988776655,
        mirror_title: str = "Second Vault Mirror",
        mirror_username: str | None = None,
        broadcast: bool = True,
        creator: bool = True,
        left: bool = False,
        post_messages: bool = True,
        fail_forward: Exception | None = None,
        flood_wait_once: bool = False,
        invalid_msg_ids: set[int] | None = None,
        volume_payloads: dict[tuple[int, int], bytes] | None = None,
        fail_primary_fetch: bool = False,
    ):
        self.mirror_channel_id = mirror_channel_id
        self.mirror_title = mirror_title
        self.mirror_username = mirror_username
        self.broadcast = broadcast
        self.creator = creator
        self.left = left
        self.post_messages = post_messages
        self.fail_forward = fail_forward
        self.flood_wait_once = flood_wait_once
        self.invalid_msg_ids = set(invalid_msg_ids or set())
        self.volume_payloads = dict(volume_payloads or {})
        self.fail_primary_fetch = fail_primary_fetch

        self.forward_calls: list[dict[str, Any]] = []
        self._next_mirror_msg_id = 7000
        self._did_flood = False
        self._next_upload_msg_id = 900

    async def get_dialogs(self) -> list[Any]:
        return []

    async def get_input_entity(self, target: int | str) -> Any:
        raw_id = int(str(target).removeprefix("-100")) if str(target).startswith("-100") else abs(hash(target)) % 100000
        return SimpleNamespace(id=raw_id, target=target)

    async def get_entity(self, target: int | str) -> Any:
        if isinstance(target, int) and target == -1001000000007:
            return SimpleNamespace(
                id=1000000007,
                title="Primary Vault Backup",
                username=None,
                broadcast=True,
                megagroup=False,
                creator=True,
                left=False,
            )
        resolved_int = (
            target if isinstance(target, int) else self.mirror_channel_id
        )
        short_id = int(str(resolved_int).removeprefix("-100")) if str(resolved_int).startswith("-100") else abs(int(resolved_int))
        return SimpleNamespace(
            id=short_id,
            title=self.mirror_title,
            username=self.mirror_username,
            broadcast=self.broadcast,
            megagroup=False,
            creator=self.creator,
            left=self.left,
            admin_rights=SimpleNamespace(post_messages=self.post_messages),
        )

    async def get_permissions(self, _entity: Any, _user: str) -> Any:
        return SimpleNamespace(is_banned=False)

    async def forward_messages(
        self,
        entity: Any,
        messages: list[int] | int,
        *,
        from_peer: int | None = None,
        drop_author: bool = False,
        **_kwargs: Any,
    ) -> list[Any]:
        ids = [int(messages)] if isinstance(messages, int) else [int(m) for m in messages]
        self.forward_calls.append(
            {
                "to_entity": entity,
                "from_peer": from_peer,
                "msg_ids": list(ids),
                "drop_author": drop_author,
            }
        )
        if self.flood_wait_once and not self._did_flood:
            self._did_flood = True
            err = FloodWaitError(request=None, capture=1)
            err.seconds = 1
            raise err
        if self.fail_forward is not None:
            raise self.fail_forward
        if any(mid in self.invalid_msg_ids for mid in ids):
            raise MessageIdInvalidError(request=None)

        out = []
        for mid in ids:
            self._next_mirror_msg_id += 1
            new_id = self._next_mirror_msg_id
            # Mirror copies the payload if known so fallback downloads work in end-to-end tests!
            if from_peer is not None and (int(from_peer), mid) in self.volume_payloads:
                self.volume_payloads[(self.mirror_channel_id, new_id)] = self.volume_payloads[(int(from_peer), mid)]
            out.append(SimpleNamespace(id=new_id))
        return out

    async def send_file(self, _entity: Any, _file_path: str, **_kwargs: Any) -> Any:
        self._next_upload_msg_id += 1
        return SimpleNamespace(id=self._next_upload_msg_id)

    async def get_messages(self, entity: Any, *, ids: int) -> Any:
        target = getattr(entity, "target", None)
        ch_id = int(target) if target is not None else int(getattr(entity, "id", 0))
        if self.fail_primary_fetch and ch_id == -1001000000007:
            raise ValueError("Primary channel message missing/unavailable")
        if (ch_id, int(ids)) not in self.volume_payloads:
            return None
        return SimpleNamespace(id=int(ids), document=True, _payload=self.volume_payloads[(ch_id, int(ids))])

    async def download_media(self, msg: Any, *, file: str, **_kwargs: Any) -> str:
        Path(file).write_bytes(msg._payload)
        return file


class _FakeMirrorTgManager:
    def __init__(self, client: _FakeMirrorClient):
        self._lock = asyncio.Lock()
        self.client = client

    @asynccontextmanager
    async def acquire(self):
        async with self._lock:
            yield self.client

    async def close(self) -> None:
        return None


def _seed_batch_and_volumes(db: Database, *, count: int = 3) -> list[dict[str, Any]]:
    vols = []
    with db.connect() as conn:
        for idx in range(1, count + 1):
            batch_code = f"photography_batch_{idx:04d}"
            cur = conn.execute(
                """
                INSERT INTO batches(
                    batch_num, batch_code, source_site, destination,
                    status, total_files, total_bytes, created_at
                ) VALUES (?, ?, 'telegram', 'telegram', 'archived', 3, ?, '2026-12-08T12:00:00+00:00')
                """,
                (idx, batch_code, 1024 * idx),
            )
            batch_id = int(cur.lastrowid)
            vname = f"{batch_code}.7z"
            mid = 100 + idx
            conn.execute(
                """
                INSERT INTO archive_volumes(
                    batch_id, volume_name, volume_index, size_bytes, backup_channel_id,
                    telegram_msg_id, web_link, tg_link, uploaded_at
                ) VALUES (?, ?, 1, ?, ?, ?, ?, ?, '2026-12-08T12:00:00+00:00')
                """,
                (
                    batch_id,
                    vname,
                    1024 * idx,
                    -1001000000007,
                    mid,
                    f"https://t.me/c/1000000007/{mid}",
                    f"tg://privatepost?channel=1000000007&post={mid}",
                ),
            )
            conn.execute(
                """
                INSERT INTO archive_sets(
                    batch_id, source_site, source_channel_id,
                    first_msg_id, last_msg_id, file_count,
                    folder_name, creator_name, refcode_code,
                    set_group_key, created_at
                ) VALUES (?, 'telegram', 0, ?, ?, 3, ?, ?, '', ?, '2026-12-08T12:00:00+00:00')
                """,
                (batch_id, mid, mid, f"set_{idx}", f"Model_{idx}", f"set_{idx}"),
            )
            vols.append(
                {
                    "volume_name": vname,
                    "telegram_msg_id": mid,
                    "backup_channel_id": -1001000000007,
                }
            )
    return vols


def test_mirror_schema_idempotent_and_settings_api(tmp_path: Path) -> None:
    # First simulate an older DB missing mirror_* columns and verify idempotent ALTER TABLE migration
    legacy_cfg = _make_settings(tmp_path / "legacy")
    legacy_cfg.base_dir.mkdir(parents=True, exist_ok=True)
    legacy_db = Database(legacy_cfg.db_path, crypto=CryptoManager(legacy_cfg.app_encryption_key))
    with legacy_db.connect() as lconn:
        lconn.executescript(
            """
            CREATE TABLE batches (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                batch_num INTEGER UNIQUE,
                batch_code TEXT NOT NULL,
                source_site TEXT NOT NULL DEFAULT 'telegram',
                source_channel_id INTEGER,
                destination TEXT NOT NULL DEFAULT 'telegram',
                status TEXT NOT NULL DEFAULT 'archived',
                total_files INTEGER NOT NULL DEFAULT 0,
                total_bytes INTEGER,
                created_at TEXT NOT NULL
            );
            CREATE TABLE archive_volumes (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                batch_id INTEGER NOT NULL REFERENCES batches(id) ON DELETE CASCADE,
                volume_name TEXT NOT NULL UNIQUE,
                volume_index INTEGER NOT NULL DEFAULT 1,
                size_bytes INTEGER,
                backup_channel_id INTEGER,
                telegram_msg_id INTEGER,
                web_link TEXT NOT NULL DEFAULT '',
                tg_link TEXT NOT NULL DEFAULT '',
                uploaded_at TEXT
            );
            """
        )
    legacy_db.init_schema()
    with legacy_db.connect() as lconn:
        legacy_cols = {str(r["name"]) for r in lconn.execute("PRAGMA table_info(archive_volumes)").fetchall()}
    assert {"mirror_channel_id", "mirror_msg_id", "mirror_web_link", "mirror_tg_link", "mirrored_at"}.issubset(legacy_cols)

    cfg = _make_settings(tmp_path)
    crypto = CryptoManager(cfg.app_encryption_key)
    db = Database(cfg.db_path, crypto=crypto)
    db.init_schema()

    with db.connect() as conn:
        cols = {
            str(r["name"])
            for r in conn.execute("PRAGMA table_info(archive_volumes)").fetchall()
        }
    assert {
        "mirror_channel_id",
        "mirror_msg_id",
        "mirror_web_link",
        "mirror_tg_link",
        "mirrored_at",
    }.issubset(cols)

    _seed_batch_and_volumes(db, count=2)
    fake_client = _FakeMirrorClient(mirror_channel_id=-1009988776655, mirror_title="My Mirror Vault")
    tg_mgr = _FakeMirrorTgManager(fake_client)
    ai_client = MultiProviderAIClient(db)
    fastapi_app = create_app(cfg, db, tg_mgr, ai_client=ai_client, start_worker=False)

    with TestClient(fastapi_app) as client:
        # Reject enabling without a target channel ID
        bad_empty = client.put("/api/mirror/settings", json={"enabled": True, "channel_id": ""})
        assert bad_empty.status_code == 400

        # Reject setting mirror channel equal to primary backup channel
        bad_same = client.put(
            "/api/mirror/settings",
            json={"enabled": True, "channel_id": "-1001000000007"},
        )
        assert bad_same.status_code == 400

        # Save valid mirror configuration
        ok_save = client.put(
            "/api/mirror/settings",
            json={"enabled": True, "channel_id": "-1009988776655"},
        )
        assert ok_save.status_code == 200
        body = ok_save.json()
        assert body["enabled"] is True
        assert body["channel_id"] == "-1009988776655"
        assert body["resolved_channel_id"] == -1009988776655
        assert body["mirror_eligible_volumes"] == 2
        assert body["mirrored_volumes"] == 0

        # Test verifying post access
        test_res = client.post("/api/mirror/test", json={"channel_id": "-1009988776655"})
        assert test_res.status_code == 200
        assert test_res.json()["ok"] is True
        assert test_res.json()["title"] == "My Mirror Vault"

        # Permission failure returns 403
        fake_client.creator = False
        fake_client.post_messages = False
        perm_res = client.post("/api/mirror/test", json={"channel_id": "-1009988776655"})
        assert perm_res.status_code == 403

        # Stats & GET settings expose persisted coverage and title
        stats_res = client.get("/api/stats")
        assert stats_res.status_code == 200
        s_json = stats_res.json()
        assert s_json["mirror_backup_enabled"] is True
        assert s_json["mirror_channel_title"] == "My Mirror Vault"
        assert s_json["mirrored_volumes"] == 0
        assert s_json["mirror_eligible_volumes"] == 2

        # Enqueue mirror backfill job via API
        bf_ok = client.post("/api/mirror/backfill")
        assert bf_ok.status_code == 200
        assert bf_ok.json()["job"]["site_key"] == "telegram"
        assert bf_ok.json()["job"]["params"]["action"] == "mirror_backfill"

        # Disabling mirror prevents backfill enqueue with 400
        client.put("/api/mirror/settings", json={"enabled": False, "channel_id": "-1009988776655"})
        bf_off = client.post("/api/mirror/backfill")
        assert bf_off.status_code == 400

    # .env defaults apply cleanly when DB has no override yet
    cfg2 = dataclasses.replace(
        _make_settings(tmp_path / "env_default"),
        mirror_backup_enabled=True,
        mirror_backup_channel="-100777666555",
    )
    cfg2.base_dir.mkdir(parents=True, exist_ok=True)
    db2 = Database(cfg2.db_path, crypto=CryptoManager(cfg2.app_encryption_key))
    db2.init_schema()
    m_def = db2.get_mirror_settings(cfg2)
    assert m_def["enabled"] is True
    assert m_def["channel_id"] == "-100777666555"


def test_auto_mirror_on_upload_and_non_blocking_failure(tmp_path: Path) -> None:
    cfg = _make_settings(tmp_path)
    crypto = CryptoManager(cfg.app_encryption_key)
    db = Database(cfg.db_path, crypto=crypto)
    db.init_schema()
    db.save_mirror_settings(enabled=True, channel_id="-1009988776655")
    vols = _seed_batch_and_volumes(db, count=2)

    async def _run() -> None:
        client = _FakeMirrorClient(mirror_channel_id=-1009988776655)
        logs: list[str] = []

        async def _log(msg: str) -> None:
            logs.append(msg)

        count = await auto_mirror_uploaded_volumes(client, cfg, db, vols, log_cb=_log)
        assert count == 2
        assert len(client.forward_calls) == 1
        call = client.forward_calls[0]
        assert call["drop_author"] is True
        assert call["from_peer"] == cfg.backup_channel
        assert call["msg_ids"] == [101, 102]
        assert any("hide sender" in line for line in logs)

        v1 = db.get_volume_record(volume_name="photography_batch_0001.7z")
        assert v1 is not None
        assert v1["mirror_channel_id"] == -1009988776655
        assert v1["mirror_msg_id"] == 7001
        assert v1["mirror_web_link"] == "https://t.me/c/9988776655/7001"
        assert v1["mirror_tg_link"] == "tg://privatepost?channel=9988776655&post=7001"
        assert v1["mirrored_at"]

        # Search endpoint includes mirror_web_link automatically
        search = db.search_sets(limit=10, offset=0)
        assert len(search["items"]) == 2
        assert search["items"][0]["volumes"][0]["mirror_msg_id"] in {7001, 7002}

        # Non-blocking failure when mirror forwarding raises cleanly preserves NULL mirror columns
        failing_client = _FakeMirrorClient(
            mirror_channel_id=-1009988776655,
            fail_forward=RuntimeError("Simulated Telegram RPC error"),
        )
        with db.connect() as conn:
            cur = conn.execute(
                """
                INSERT INTO batches(
                    batch_num, batch_code, source_site, destination,
                    status, total_files, total_bytes, created_at
                ) VALUES (99, 'photography_batch_0099', 'telegram', 'telegram', 'archived', 1, 512, '2026-12-08T12:00:00+00:00')
                """
            )
            bid = int(cur.lastrowid)
            conn.execute(
                """
                INSERT INTO archive_volumes(
                    batch_id, volume_name, volume_index, size_bytes, backup_channel_id,
                    telegram_msg_id, web_link, tg_link, uploaded_at
                ) VALUES (?, 'photography_batch_0099.7z', 1, 512, ?, 199, 'https://t.me/c/1000000007/199', 'tg://privatepost?channel=1000000007&post=199', '2026-12-08T12:00:00+00:00')
                """,
                (bid, cfg.backup_channel),
            )
        warn_logs: list[str] = []

        async def _warn_log(msg: str) -> None:
            warn_logs.append(msg)

        fail_cnt = await auto_mirror_uploaded_volumes(
            failing_client,
            cfg,
            db,
            [{"volume_name": "photography_batch_0099.7z", "telegram_msg_id": 199}],
            log_cb=_warn_log,
        )
        assert fail_cnt == 0
        assert any("Warning: auto-mirror failed" in line for line in warn_logs)
        v99 = db.get_volume_record(volume_name="photography_batch_0099.7z")
        assert v99 is not None
        assert v99["telegram_msg_id"] == 199
        assert v99["mirror_msg_id"] is None

    asyncio.run(_run())


def test_pack_upload_and_record_triggers_auto_mirror(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    cfg = _make_settings(tmp_path)
    crypto = CryptoManager(cfg.app_encryption_key)
    db = Database(cfg.db_path, crypto=crypto)
    db.init_schema()
    db.save_mirror_settings(enabled=True, channel_id="-1009988776655")

    staged_dir = cfg.staging_dir / "bundle_01"
    set_dir = staged_dir / "Sample Creator - [abc]"
    set_dir.mkdir(parents=True, exist_ok=True)
    img = set_dir / "01.jpg"
    img.write_bytes(b"fake-image-payload")

    async def _fake_7z_pack(
        _seven_zip_exe: str,
        _source_dir: Path,
        archive_base_path: Path,
        _password: str,
        _split_mb: int,
    ) -> list[Path]:
        archive_base_path.parent.mkdir(parents=True, exist_ok=True)
        archive_base_path.write_bytes(b"7z-dummy-archive-bytes")
        return [archive_base_path]

    async def _fake_upload(
        client: Any,
        backup_channel: int,
        vol: Path,
        **_kwargs: Any,
    ) -> tuple[Any, Any]:
        return await client.send_file(backup_channel, str(vol)), client

    monkeypatch.setattr(archiver_core, "find_7zip_exe", lambda: "/usr/bin/7z")
    monkeypatch.setattr(archiver_core, "run_7zip_pack_async", _fake_7z_pack)
    monkeypatch.setattr(archiver_core, "upload_volume_with_watchdog", _fake_upload)
    monkeypatch.setattr(archiver_core, "export_master_index_csv", lambda *_a, **_kw: None)

    fake_client = _FakeMirrorClient(mirror_channel_id=-1009988776655)
    tg_mgr = _FakeMirrorTgManager(fake_client)

    bundle = archiver_core.StagedBundle(
        folder_name="Sample Creator - [abc]",
        staging_path=set_dir,
        source_site="telegram",
        post_date="2026-12-08T12:00:00+00:00",
        first_msg_id=50,
        last_msg_id=50,
        file_count=1,
        caption="Sample Creator",
        creator_name="Sample Creator",
        refcode_code="abc",
    )

    async def _run() -> dict[str, Any]:
        return await archiver_core.pack_upload_and_record(
            settings=cfg,
            db=db,
            tg_manager=tg_mgr,
            staging_dir=staged_dir,
            archive_dir=cfg.archive_dir,
            bundles=[bundle],
            client=fake_client,
        )

    res = asyncio.run(_run())
    assert len(res["volumes"]) == 1
    vol_rec = db.get_volume_record(volume_name=res["volumes"][0]["volume_name"])
    assert vol_rec is not None
    assert vol_rec["telegram_msg_id"] == 901
    assert vol_rec["mirror_channel_id"] == -1009988776655
    assert vol_rec["mirror_msg_id"] == 7001
    assert len(fake_client.forward_calls) == 1
    assert fake_client.forward_calls[0]["drop_author"] is True


def test_resumable_mirror_backfill_skips_completed_and_isolates_deleted(tmp_path: Path) -> None:
    cfg = _make_settings(tmp_path)
    crypto = CryptoManager(cfg.app_encryption_key)
    db = Database(cfg.db_path, crypto=crypto)
    db.init_schema()
    db.save_mirror_settings(enabled=True, channel_id="-1009988776655")
    _seed_batch_and_volumes(db, count=4)

    # Mark #1 already mirrored, #2 will fail as deleted MessageIdInvalidError, #3+#4 valid
    db.update_volume_mirror_link("photography_batch_0001.7z", -1009988776655, 6501)

    async def _run() -> None:
        client = _FakeMirrorClient(
            mirror_channel_id=-1009988776655,
            flood_wait_once=True,
            invalid_msg_ids={102},
        )
        # First pass: chunk_size=2 cancels right after first chunk (#2, #3) to verify resume!
        # Wait: chunk 1 contains [102, 103] -> raises MessageIdInvalidError -> isolates 102 (skip) & 103 (mirrored!)
        check_calls = 0

        async def _abort_after_chunk1() -> None:
            nonlocal check_calls
            check_calls += 1
            # Let chunk 1 complete and sleep check_control run right at start of chunk 2
            if db.get_volume_record(volume_name="photography_batch_0003.7z")["mirror_msg_id"] is not None and check_calls > 4:
                raise asyncio.CancelledError()

        with pytest.raises(asyncio.CancelledError):
            await run_mirror_backfill(
                client,
                cfg,
                db,
                chunk_size=2,
                pace_sec=0.0,
                check_control=_abort_after_chunk1,
            )

        # #1 kept untouched, #3 committed cleanly to SQLite before cancellation!
        assert db.get_volume_record(volume_name="photography_batch_0001.7z")["mirror_msg_id"] == 6501
        assert db.get_volume_record(volume_name="photography_batch_0002.7z")["mirror_msg_id"] is None
        assert db.get_volume_record(volume_name="photography_batch_0003.7z")["mirror_msg_id"] is not None
        assert db.get_volume_record(volume_name="photography_batch_0004.7z")["mirror_msg_id"] is None

        # Second pass: resumes without re-forwarding #1 or #3
        progress_updates: list[dict[str, Any]] = []

        async def _on_prog(p: dict[str, Any]) -> None:
            progress_updates.append(p)

        client.forward_calls.clear()
        client.flood_wait_once = False
        rep = await run_mirror_backfill(
            client,
            cfg,
            db,
            chunk_size=2,
            pace_sec=0.0,
            progress_cb=_on_prog,
        )
        # Remaining candidates were #2 (skipped invalid) and #4 (mirrored!)
        assert rep.total == 2
        assert rep.mirrored == 1
        assert rep.skipped == 1
        assert rep.failed == 0
        assert db.get_volume_record(volume_name="photography_batch_0004.7z")["mirror_msg_id"] is not None
        forwarded_ids = {mid for call in client.forward_calls for mid in call["msg_ids"]}
        assert 101 not in forwarded_ids
        assert 103 not in forwarded_ids
        assert 104 in forwarded_ids
        assert progress_updates[-1]["stage"] == "done"
        assert progress_updates[-1]["percent"] == 100.0

    asyncio.run(_run())


def test_download_fallback_to_mirror_direct_and_via_api(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    cfg = _make_settings(tmp_path)
    crypto = CryptoManager(cfg.app_encryption_key)
    db = Database(cfg.db_path, crypto=crypto)
    db.init_schema()
    _seed_batch_and_volumes(db, count=1)
    db.update_volume_mirror_link("photography_batch_0001.7z", -1009988776655, 7777)

    expected_bytes = b"7z\xbc\xaf\x27\x1cENCRYPTED_VOLUME_PAYLOAD_DATA"
    fake_client = _FakeMirrorClient(
        mirror_channel_id=-1009988776655,
        volume_payloads={
            (-1001000000007, 101): expected_bytes,
            (-1009988776655, 7777): expected_bytes,
        },
    )
    vol = db.get_volume_record(volume_name="photography_batch_0001.7z")
    assert vol is not None

    async def _direct_tests() -> None:
        # Case 1: primary available -> downloads from primary without fallback
        p1 = tmp_path / "dl1.7z"
        r1 = await download_archived_volume_from_telegram(fake_client, vol, p1)
        assert r1["source"] == "primary"
        assert r1["fallback_used"] is False
        assert p1.read_bytes() == expected_bytes

        # Case 2: primary raises/deleted -> seamless fallback to mirror channel
        fake_client.fail_primary_fetch = True
        p2 = tmp_path / "dl2.7z"
        warn_logs: list[str] = []

        async def _wlog(msg: str) -> None:
            warn_logs.append(msg)

        r2 = await download_archived_volume_from_telegram(fake_client, vol, p2, log_cb=_wlog)
        assert r2["source"] == "mirror"
        assert r2["fallback_used"] is True
        assert p2.read_bytes() == expected_bytes
        assert any("Mirror Fallback" in line for line in warn_logs)

    asyncio.run(_direct_tests())

    # HTTP API endpoint /api/volumes/{id}/download fallback headers + payload
    tg_mgr = _FakeMirrorTgManager(fake_client)
    ai_client = MultiProviderAIClient(db)
    fastapi_app = create_app(cfg, db, tg_mgr, ai_client=ai_client, start_worker=False)

    with TestClient(fastapi_app) as client:
        fake_client.fail_primary_fetch = True
        dl_resp = client.get(f"/api/volumes/{vol['id']}/download")
        assert dl_resp.status_code == 200
        assert dl_resp.content == expected_bytes
        assert dl_resp.headers["x-archive-volume-source"] == "mirror"
        assert dl_resp.headers["x-archive-fallback-used"] == "true"

        dl_by_name = client.get("/api/volumes/by-name/photography_batch_0001.7z/download")
        assert dl_by_name.status_code == 200
        assert dl_by_name.content == expected_bytes

        # Disk guard check returns HTTP 507 cleanly when free disk is below minimum
        monkeypatch.setattr(server_mod, "get_free_disk_gb", lambda _p: 4.0)
        low_disk = client.get(f"/api/volumes/{vol['id']}/download")
        assert low_disk.status_code == 507
