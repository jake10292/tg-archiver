"""Tests for MEGA 509 quota pause-and-resume, manifest/stdout partial cleanup, duplicate-skip exits, and cooldown controls."""

from __future__ import annotations

import asyncio
import dataclasses
import os
import stat
from pathlib import Path
from types import SimpleNamespace
from typing import Any

import pytest

from app.config import load_settings
from app.crypto import CryptoManager
from app.db import Database
from app.providers.base import BaseSiteProvider, JobContext, ProviderSchema
from app.providers.mega import (
    MegaProvider,
    MegaQuotaError,
    classify_megatools_error,
    is_mega_quota_error,
    run_megatools_dl,
)
from app.providers.registry import ProviderRegistry
from app.telegram_client import TelegramSessionManager
from app.worker import JobQueueManager


def _make_settings(tmp_path: Path, **overrides: Any) -> Any:
    base = dataclasses.replace(
        load_settings(tmp_path / "nonexistent.env"),
        base_dir=tmp_path,
        db_path=tmp_path / "archiver.db",
        session_path=tmp_path / "archiver_session",
        staging_dir=tmp_path / "temp_staging",
        archive_dir=tmp_path / "temp_archives",
        thumbnails_dir=tmp_path / "thumbnails",
        hosted_media_dir=tmp_path / "temp_hosted_media",
        index_csv_path=tmp_path / "master_index.csv",
        progress_json_path=tmp_path / "progress.json",
        parent_cache_json_path=tmp_path / "parent_cache.json",
        api_id=12345,
        api_hash="0123456789abcdef",
        zip_password="test-zip-password",
        app_encryption_key="test-master-secret",
        discord_webhook_url="",
        disk_guard_min_free_gb=0.01,
        parallel_external_lane=True,
        dashboard_user="",
        dashboard_password_hash="",
        session_secret="",
    )
    if overrides:
        return dataclasses.replace(base, **overrides)
    return base


def test_mega_quota_config_clamping_and_error_variants(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    env_file = tmp_path / "test.env"
    env_file.write_text("", encoding="utf-8")

    monkeypatch.delenv("MEGA_QUOTA_RETRY_MINUTES", raising=False)
    monkeypatch.delenv("MEGA_QUOTA_MAX_WAIT_HOURS", raising=False)
    defaults = load_settings(env_file)
    assert defaults.mega_quota_retry_minutes == 30
    assert defaults.mega_quota_max_wait_hours == 24

    monkeypatch.setenv("MEGA_QUOTA_RETRY_MINUTES", "1")
    monkeypatch.setenv("MEGA_QUOTA_MAX_WAIT_HOURS", "200")
    clamped = load_settings(env_file)
    assert clamped.mega_quota_retry_minutes == 5
    assert clamped.mega_quota_max_wait_hours == 72

    monkeypatch.setenv("MEGA_QUOTA_RETRY_MINUTES", "999")
    monkeypatch.setenv("MEGA_QUOTA_MAX_WAIT_HOURS", "0")
    clamped2 = load_settings(env_file)
    assert clamped2.mega_quota_retry_minutes == 360
    assert clamped2.mega_quota_max_wait_hours == 1

    # Quota error matching across variants
    for line in [
        "ERROR: Server returned 509 (over quota)",
        "HTTP 509 Bandwidth Limit Exceeded",
        "ERROR: Download failed: EOVERQUOTA",
        "ERROR: Transfer quota exceeded",
        "WARNING: Too many connections from this IP",
    ]:
        assert is_mega_quota_error([line])
        assert isinstance(classify_megatools_error([line], 1), MegaQuotaError)

    # Progress line containing "509 bytes" must NOT trigger false quota classification on unrelated error
    err = classify_megatools_error(
        [
            "img.jpg: 50.0% - 509 bytes of 1018 bytes (100 bytes/s)",
            "ERROR: API call 'g' failed: Server returned error ENOENT",
        ],
        1,
    )
    assert not isinstance(err, MegaQuotaError)


@pytest.mark.asyncio
async def test_mega_quota_pass1_509_preserves_complete_deletes_truncated_and_pass2_duplicate_skip_completes(
    tmp_path: Path,
) -> None:
    state_file = tmp_path / "pass_count.txt"
    dest_dir = tmp_path / "staging" / "job_1" / "set_one"
    fake_mega = tmp_path / "megatools"
    fake_mega.write_text(
        f"""#!/usr/bin/env python3
import os, pathlib, sys

subcmd = sys.argv[1]
if subcmd == "ls":
    print("Handle      Owner       T          Size Mod. Date            Filename")
    print("N001        .           0            12 2026-12-10 10:00:00 /PhotographyAlbum/FileA.bin")
    print("N002        .           0            15 2026-12-10 10:00:00 /PhotographyAlbum/FileB.bin")
    sys.exit(0)

dest = pathlib.Path(sys.argv[sys.argv.index("--path") + 1])
album = dest / "PhotographyAlbum"
album.mkdir(parents=True, exist_ok=True)
state = pathlib.Path({str(state_file)!r})
n = int(state.read_text()) + 1 if state.exists() else 1
state.write_text(str(n))

if n == 1:
    # Complete FileA (12 bytes), truncated FileB (4 of 15), .megatmp, and 0B junk
    (album / "FileA.bin").write_bytes(b"A" * 12)
    print(f"F {{album / 'FileA.bin'}}", flush=True)
    (album / "FileB.bin").write_bytes(b"BBBB")
    (album / ".megatmp.abc123").write_bytes(b"tmp")
    (album / "empty.jpg").write_bytes(b"")
    print("PhotographyAlbum/FileB.bin: 26.7% - 4 bytes of 15 bytes (10 B/s)", flush=True)
    print("ERROR: Download failed for 'PhotographyAlbum/FileB.bin': Server returned 509 Bandwidth Limit Exceeded", flush=True)
    sys.exit(1)
else:
    # FileA must still exist intact; FileB must have been wiped cleanly before retry
    assert (album / "FileA.bin").read_bytes() == b"A" * 12, "FileA was missing or altered!"
    assert not (album / "FileB.bin").exists(), "Truncated FileB was not deleted before retry!"
    assert not (album / ".megatmp.abc123").exists()
    assert not (album / "empty.jpg").exists()
    print(f"ERROR: File already exists at {{album / 'FileA.bin'}}", flush=True)
    (album / "FileB.bin").write_bytes(b"B" * 15)
    print("PhotographyAlbum/FileB.bin: 100.0% - done 15 bytes (avg. 15 B/s)", flush=True)
    print(f"F {{album / 'FileB.bin'}}", flush=True)
    # Real megatools exits 1 when any File already exists occurred
    sys.exit(1)
""",
        encoding="utf-8",
    )
    fake_mega.chmod(fake_mega.stat().st_mode | stat.S_IXUSR)

    cfg = _make_settings(tmp_path, megatools_path=str(fake_mega))
    logs: list[str] = []
    progress_updates: list[dict[str, Any]] = []

    async def _log(msg: str) -> None:
        logs.append(msg)

    async def _prog(p: dict[str, Any]) -> None:
        progress_updates.append(dict(p))

    printed = await run_megatools_dl(
        url="https://mega.nz/folder/Album123#Key123456",
        dest_dir=dest_dir,
        settings=cfg,
        log_cb=_log,
        progress_cb=_prog,
        retry_interval_sec=0.12,
        max_wait_sec=2.0,
        poll_step_sec=0.04,
    )

    assert state_file.read_text() == "2"
    assert (dest_dir / "PhotographyAlbum" / "FileA.bin").read_bytes() == b"A" * 12
    assert (dest_dir / "PhotographyAlbum" / "FileB.bin").read_bytes() == b"B" * 15
    assert any(p.get("stage") == "quota_wait" for p in progress_updates)
    q_prog = [p for p in progress_updates if p.get("stage") == "quota_wait"][0]
    assert "keeping 1 completed file(s)" in q_prog["status_text"]
    assert any("Resuming: skipped 1 completed file(s)" in ln for ln in logs)
    assert not any("File already exists at" in ln for ln in logs)
    assert len(printed) >= 2


@pytest.mark.asyncio
async def test_mega_quota_resume_anonymous_without_manifest_and_provider_pack_without_holding_upload_lock(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    # Real megatools returns error on `ls` for public links; verify stdout/progress tracking works cleanly
    state_file = tmp_path / "anon_pass.txt"
    fake_mega = tmp_path / "megatools"
    fake_mega.write_text(
        f"""#!/usr/bin/env python3
import pathlib, sys

if sys.argv[1] == "ls":
    print("ERROR: You must specify your mega.nz username (email)")
    sys.exit(1)

dest = pathlib.Path(sys.argv[sys.argv.index("--path") + 1])
root = dest / "AnonSet"
root.mkdir(parents=True, exist_ok=True)
state = pathlib.Path({str(state_file)!r})
n = int(state.read_text()) + 1 if state.exists() else 1
state.write_text(str(n))

if n == 1:
    # 01.jpg finishes cleanly, 02.jpg interrupts mid-download
    (root / "01.jpg").write_bytes(b"JPEG1" * 10)
    print("AnonSet/01.jpg: 100.0% - done 50 bytes (avg. 50 B/s)", flush=True)
    (root / "02.jpg").write_bytes(b"PART")
    print("AnonSet/02.jpg: 40.0% - 4 bytes of 10 bytes (4 B/s)", flush=True)
    print("ERROR: Server returned 509 (over quota)", flush=True)
    sys.exit(1)
else:
    assert (root / "01.jpg").exists()
    assert not (root / "02.jpg").exists()
    print(f"ERROR: File already exists at {{root / '01.jpg'}}", flush=True)
    (root / "02.jpg").write_bytes(b"JPEG2" * 10)
    print("AnonSet/02.jpg: 100.0% - done 50 bytes (avg. 50 B/s)", flush=True)
    sys.exit(1)
""",
        encoding="utf-8",
    )
    fake_mega.chmod(fake_mega.stat().st_mode | stat.S_IXUSR)

    cfg = _make_settings(tmp_path, megatools_path=str(fake_mega), disk_guard_min_free_gb=15.0)
    db = Database(cfg.db_path, crypto=CryptoManager(cfg.app_encryption_key))
    db.init_schema()

    # Keep disk guard satisfied (16.0 GB > 15.0 GB) yet within +2.0 GB proximity warning threshold!
    monkeypatch.setattr("app.providers.mega.get_free_disk_gb", lambda _p: 16.0)
    monkeypatch.setattr("app.worker.get_free_disk_gb", lambda _p: 16.0)
    monkeypatch.setattr("app.archiver_core.get_free_disk_gb", lambda _p: 16.0)
    monkeypatch.setattr("app.providers.mega.run_megatools_dl", _wrap_fast_mega(retry_sec=0.12, max_sec=2.0))

    class _NoopTgMgr:
        async def close(self) -> None:
            return None

    worker = JobQueueManager(settings=cfg, db=db, tg_manager=_NoopTgMgr(), registry=ProviderRegistry(db))
    await worker.start()
    upload_lock_acquired_during_wait = False

    try:
        job = await worker.enqueue_job(
            site_key="mega",
            destination="local",
            params={
                "urls": "https://mega.nz/folder/AnonFolder1#Key987654",
                "set_title": "AnonPhotography",
                "creator_override": "#Tester",
            },
        )
        # Wait until quota_wait begins, then verify telegram_upload_lock is NOT held
        for _ in range(100):
            cur = db.get_job(job["id"])
            if cur and (cur.get("progress") or {}).get("stage") == "quota_wait":
                assert not worker.telegram_upload_lock.locked()
                async with worker.telegram_upload_lock:
                    upload_lock_acquired_during_wait = True
                break
            await asyncio.sleep(0.02)

        for _ in range(100):
            cur = db.get_job(job["id"])
            if cur and cur["status"] in {"completed", "failed", "cancelled"}:
                break
            await asyncio.sleep(0.05)

        final_job = db.get_job(job["id"])
        assert final_job is not None
        assert final_job["status"] == "completed", worker.get_logs(job["id"])
        assert upload_lock_acquired_during_wait is True
        logs = worker.get_logs(job["id"])
        assert any("close to DISK_GUARD_MIN_FREE_GB" in ln for ln in logs)
        local_files = list((cfg.base_dir / "local_downloads" / "mega").rglob("*.jpg"))
        assert len(local_files) == 2
    finally:
        await worker.stop()


def _wrap_fast_mega(*, retry_sec: float, max_sec: float):
    orig = run_megatools_dl

    async def _runner(**kwargs: Any) -> list[str]:
        kwargs.setdefault("retry_interval_sec", retry_sec)
        kwargs.setdefault("max_wait_sec", max_sec)
        kwargs.setdefault("poll_step_sec", 0.04)
        return await orig(**kwargs)

    return _runner


@pytest.mark.asyncio
async def test_mega_quota_wait_cancel_and_manual_pause_resume_probe(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    state_file = tmp_path / "probe_pass.txt"
    fake_mega = tmp_path / "megatools"
    fake_mega.write_text(
        f"""#!/usr/bin/env python3
import pathlib, sys

if sys.argv[1] == "ls":
    sys.exit(1)

dest = pathlib.Path(sys.argv[sys.argv.index("--path") + 1])
root = dest / "FolderX"
root.mkdir(parents=True, exist_ok=True)
state = pathlib.Path({str(state_file)!r})
n = int(state.read_text()) + 1 if state.exists() else 1
state.write_text(str(n))

if n == 1:
    (root / "ok.jpg").write_bytes(b"OKDATA")
    print(f"F {{root / 'ok.jpg'}}", flush=True)
    print("ERROR: Server returned 509 Bandwidth Limit Exceeded", flush=True)
    sys.exit(1)
elif n == 2:
    # Second job or resume after manual pause/resume succeeds!
    (root / "final.jpg").write_bytes(b"FINAL")
    print(f"F {{root / 'final.jpg'}}", flush=True)
    sys.exit(0)
else:
    print("ERROR: Server returned 509 Bandwidth Limit Exceeded", flush=True)
    sys.exit(1)
""",
        encoding="utf-8",
    )
    fake_mega.chmod(fake_mega.stat().st_mode | stat.S_IXUSR)

    cfg = _make_settings(tmp_path, megatools_path=str(fake_mega))
    db = Database(cfg.db_path, crypto=CryptoManager(cfg.app_encryption_key))
    db.init_schema()
    monkeypatch.setattr("app.providers.mega.run_megatools_dl", _wrap_fast_mega(retry_sec=25.0, max_sec=60.0))

    class _NoopTgMgr:
        async def close(self) -> None:
            return None

    worker = JobQueueManager(settings=cfg, db=db, tg_manager=_NoopTgMgr(), registry=ProviderRegistry(db))
    await worker.start()
    try:
        # Subcase A: Manual Pause -> Resume triggers immediate probe without waiting 25s
        j1 = await worker.enqueue_job(
            site_key="mega",
            destination="local",
            params={"urls": "https://mega.nz/folder/Probe123#Key987654"},
        )
        for _ in range(100):
            cur = db.get_job(j1["id"])
            if cur and (cur.get("progress") or {}).get("stage") == "quota_wait":
                break
            await asyncio.sleep(0.02)
        assert (db.get_job(j1["id"])["progress"] or {}).get("stage") == "quota_wait"

        await worker.pause_job(j1["id"])
        await asyncio.sleep(0.08)
        await worker.resume_job(j1["id"])

        for _ in range(100):
            cur = db.get_job(j1["id"])
            if cur and cur["status"] == "completed":
                break
            await asyncio.sleep(0.03)
        assert db.get_job(j1["id"])["status"] == "completed"
        assert any("Manual resume detected during quota wait" in ln for ln in worker.get_logs(j1["id"]))

        # Subcase B: Cancel during quota_wait exits promptly and cleans staging dir
        j2 = await worker.enqueue_job(
            site_key="mega",
            destination="local",
            params={"urls": "https://mega.nz/folder/Cancel123#Key987654"},
        )
        for _ in range(100):
            cur = db.get_job(j2["id"])
            if cur and (cur.get("progress") or {}).get("stage") == "quota_wait":
                break
            await asyncio.sleep(0.02)
        assert (db.get_job(j2["id"])["progress"] or {}).get("stage") == "quota_wait"

        await worker.cancel_job(j2["id"])
        for _ in range(100):
            cur = db.get_job(j2["id"])
            if cur and cur["status"] == "cancelled" and j2["id"] not in worker._active_tasks:
                break
            await asyncio.sleep(0.02)
        assert db.get_job(j2["id"])["status"] == "cancelled"
        assert not (cfg.staging_dir / f"job_{j2['id']}").exists()
    finally:
        await worker.stop()


@pytest.mark.asyncio
async def test_mega_quota_exceeds_max_wait_hours_fails_cleanly(tmp_path: Path) -> None:
    calls_file = tmp_path / "calls.txt"
    fake_mega = tmp_path / "megatools"
    fake_mega.write_text(
        f"""#!/usr/bin/env python3
import pathlib, sys
if sys.argv[1] == "ls":
    sys.exit(1)
p = pathlib.Path({str(calls_file)!r})
n = int(p.read_text()) + 1 if p.exists() else 1
p.write_text(str(n))
dest = pathlib.Path(sys.argv[sys.argv.index("--path") + 1])
(dest / "kept.jpg").write_bytes(b"DATA")
print(f"F {{dest / 'kept.jpg'}}", flush=True)
print("ERROR: Server returned 509 Bandwidth Limit Exceeded", flush=True)
sys.exit(1)
""",
        encoding="utf-8",
    )
    fake_mega.chmod(fake_mega.stat().st_mode | stat.S_IXUSR)

    cfg = _make_settings(tmp_path, megatools_path=str(fake_mega))
    dest_dir = tmp_path / "staging" / "job_9" / "max_wait_test"
    logs: list[str] = []

    async def _log(m: str) -> None:
        logs.append(m)

    with pytest.raises(MegaQuotaError, match="cumulative max wait limit"):
        await run_megatools_dl(
            url="https://mega.nz/file/Always509#Key123456",
            dest_dir=dest_dir,
            settings=cfg,
            log_cb=_log,
            retry_interval_sec=0.08,
            max_wait_sec=0.14,
            poll_step_sec=0.04,
        )

    assert int(calls_file.read_text()) == 3
    assert any("Quota wait limit reached" in ln for ln in logs)
    assert not dest_dir.exists()


def test_classify_megatools_error_ignores_duplicate_file_exists() -> None:
    # Even when File already exists is the LAST line in output, surface the actual root-cause error
    err_mac = classify_megatools_error(
        [
            "ERROR: Download failed for '/folder/VIDS/corrupt.mp4': MAC mismatch",
            "ERROR: File already exists at /tmp/dest/VIDS/good_14.mp4",
        ],
        1,
    )
    assert "File already exists" not in str(err_mac)
    assert "MAC mismatch" in str(err_mac)

    err_not_found = classify_megatools_error(
        [
            "ERROR: Remote file not found: ENOENT",
            "ERROR: File already exists at /tmp/dest/VIDS/good_14.mp4",
        ],
        1,
    )
    assert "File already exists" not in str(err_not_found)
    assert "ENOENT" in str(err_not_found)


@pytest.mark.asyncio
async def test_mega_pass1_509_then_pass2_persistent_mac_mismatch_retries_once_skips_bad_and_completes(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    pass_file = tmp_path / "mac_passes.txt"
    fake_mega = tmp_path / "megatools"
    fake_mega.write_text(
        f"""#!/usr/bin/env python3
import pathlib, sys

if sys.argv[1] == "ls":
    sys.exit(1)

dest = pathlib.Path(sys.argv[sys.argv.index("--path") + 1])
root = dest / "SampleSet"
vids = root / "VIDS"
vids.mkdir(parents=True, exist_ok=True)
pf = pathlib.Path({str(pass_file)!r})
n = int(pf.read_text()) + 1 if pf.exists() else 1
pf.write_text(str(n))

if n == 1:
    # Pass 1: 3 valid files downloaded cleanly, then 509 quota limit
    for i in (1, 2, 3):
        p = vids / f"good_{{i}}.jpg"
        p.write_bytes(b"VALIDIMG" * 5)
        print(f"F {{p}}", flush=True)
    print("ERROR: Server returned 509 Bandwidth Limit Exceeded", flush=True)
    sys.exit(1)
elif n == 2:
    # Pass 2: skips good_1..3, completes good_4, hits MAC mismatch on 2 corrupt files
    for i in (1, 2, 3):
        print(f"ERROR: File already exists at {{vids / f'good_{{i}}.jpg'}}", flush=True)
    p4 = vids / "good_4.jpg"
    p4.write_bytes(b"VALIDIMG" * 5)
    print(f"F {{p4}}", flush=True)
    (vids / "bad_1.mp4").write_bytes(b"PARTIAL_BAD_1")
    (vids / ".megatmp.bad_2").write_bytes(b"TMP_BAD_2")
    print("ERROR: Download failed for 'SampleSet/VIDS/bad_1.mp4': MAC mismatch", flush=True)
    print("ERROR: Download failed for 'SampleSet/VIDS/bad_2.mp4': MAC mismatch", flush=True)
    sys.exit(1)
else:
    # Pass 3 (single retry attempt): good_1..4 skipped; bad_1 and bad_2 still fail MAC mismatch
    assert not (vids / "bad_1.mp4").exists()
    assert not (vids / ".megatmp.bad_2").exists()
    for i in (1, 2, 3, 4):
        print(f"ERROR: File already exists at {{vids / f'good_{{i}}.jpg'}}", flush=True)
    print("ERROR: Download failed for 'SampleSet/VIDS/bad_1.mp4': MAC mismatch", flush=True)
    print("ERROR: Download failed for 'SampleSet/VIDS/bad_2.mp4': MAC mismatch", flush=True)
    sys.exit(1)
""",
        encoding="utf-8",
    )
    fake_mega.chmod(fake_mega.stat().st_mode | stat.S_IXUSR)

    cfg = _make_settings(
        tmp_path,
        megatools_path=str(fake_mega),
        mega_skip_mac_mismatch=True,
        mega_mac_mismatch_retries=1,
    )
    db = Database(cfg.db_path, crypto=CryptoManager(cfg.app_encryption_key))
    db.init_schema()
    monkeypatch.setattr("app.providers.mega.run_megatools_dl", _wrap_fast_mega(retry_sec=0.1, max_sec=2.0))

    class _NoopTgMgr:
        async def close(self) -> None:
            return None

    worker = JobQueueManager(settings=cfg, db=db, tg_manager=_NoopTgMgr(), registry=ProviderRegistry(db))
    await worker.start()
    try:
        job = await worker.enqueue_job(
            site_key="mega",
            destination="local",
            params={"urls": "https://mega.nz/folder/DemoId01#DemoKey01"},
        )
        for _ in range(120):
            cur = db.get_job(job["id"])
            if cur and cur["status"] in {"completed", "failed", "cancelled"}:
                break
            await asyncio.sleep(0.04)

        final_job = db.get_job(job["id"])
        assert final_job is not None
        assert final_job["status"] == "completed", worker.get_logs(job["id"])
        assert int(pass_file.read_text()) == 3  # Pass 1 (509) + Pass 2 (MAC) + Pass 3 (1 retry)
        logs = worker.get_logs(job["id"])
        assert any("skipped 2 file(s) with persistent MAC mismatch" in ln and "continuing with 4 valid file(s)" in ln for ln in logs)

        saved_root = cfg.base_dir / "local_downloads" / "mega"
        manifests = list(saved_root.rglob("mega_skipped_mac_mismatch.txt"))
        assert len(manifests) == 1
        m_txt = manifests[0].read_text(encoding="utf-8")
        assert "bad_1.mp4" in m_txt and "bad_2.mp4" in m_txt
        saved_goods = sorted(p.name for p in saved_root.rglob("good_*.jpg"))
        assert saved_goods == ["good_1.jpg", "good_2.jpg", "good_3.jpg", "good_4.jpg"]
        assert not list(saved_root.rglob("bad_*.mp4"))
        # DB file_count reflects only valid files (excluding manifest), and live display_name updated to SampleSet
        assert final_job["display_name"] == "SampleSet • mega.nz/folder/DemoId01"
        search = db.search_sets()["items"][0]
        assert search["total_files"] == 4
    finally:
        await worker.stop()


@pytest.mark.asyncio
@pytest.mark.parametrize("retries", [0, 1, 2, 3])
async def test_mega_zero_valid_files_mac_mismatch_fails_cleanly(tmp_path: Path, retries: int) -> None:
    calls_file = tmp_path / "zero_valid_calls.txt"
    fake_mega = tmp_path / "megatools"
    fake_mega.write_text(
        f"""#!/usr/bin/env python3
import pathlib, sys
if sys.argv[1] == "ls":
    sys.exit(1)
pf = pathlib.Path({str(calls_file)!r})
pf.write_text(str((int(pf.read_text()) if pf.exists() else 0) + 1))
dest = pathlib.Path(sys.argv[sys.argv.index("--path") + 1])
(dest / "broken.mp4").write_bytes(b"CORRUPT")
print("ERROR: Download failed for 'broken.mp4': MAC mismatch", flush=True)
sys.exit(1)
""",
        encoding="utf-8",
    )
    fake_mega.chmod(fake_mega.stat().st_mode | stat.S_IXUSR)

    cfg = _make_settings(
        tmp_path,
        megatools_path=str(fake_mega),
        mega_skip_mac_mismatch=True,
        mega_mac_mismatch_retries=retries,
    )
    dest_dir = tmp_path / "staging" / "job_mac_fail" / "single"
    logs: list[str] = []

    async def _log(m: str) -> None:
        logs.append(m)

    with pytest.raises(RuntimeError, match="MAC mismatch"):
        await run_megatools_dl(
            url="https://mega.nz/file/BrokenSingle1#Key123456",
            dest_dir=dest_dir,
            settings=cfg,
            log_cb=_log,
            retry_interval_sec=0.05,
            max_wait_sec=0.5,
            poll_step_sec=0.02,
        )

    assert int(calls_file.read_text()) == 1 + retries
    assert not dest_dir.exists()
