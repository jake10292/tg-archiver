"""Tests for MEGA-only thumbnail generation cap, even pre-extraction sampling, fallback, and archive integrity."""

from __future__ import annotations

import dataclasses
import shutil
import stat
import subprocess
from pathlib import Path
from types import SimpleNamespace
from typing import Any

import pytest
from PIL import Image

import app.thumbnails as thumbnails_mod
from app.archiver_core import find_7zip_exe, pack_upload_and_record, save_local_bundles
from app.config import load_settings
from app.crypto import CryptoManager
from app.db import Database
from app.providers.base import JobContext, flush_staged_dir_bundle
from app.providers.mega import MegaProvider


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
        backup_channel=-1001000000007,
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


def _write_sample_png(path: Path, color: tuple[int, int, int] = (180, 90, 220)) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    img = Image.new("RGB", (64, 96), color=color)
    img.save(path, format="PNG")


def test_mega_max_thumbs_config_clamping(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    env_file = tmp_path / "cap.env"
    env_file.write_text("", encoding="utf-8")

    monkeypatch.delenv("MEGA_MAX_THUMBS_PER_SET", raising=False)
    assert load_settings(env_file).mega_max_thumbs_per_set == 100

    monkeypatch.setenv("MEGA_MAX_THUMBS_PER_SET", "-5")
    assert load_settings(env_file).mega_max_thumbs_per_set == 0

    monkeypatch.setenv("MEGA_MAX_THUMBS_PER_SET", "0")
    assert load_settings(env_file).mega_max_thumbs_per_set == 0

    monkeypatch.setenv("MEGA_MAX_THUMBS_PER_SET", "99999")
    assert load_settings(env_file).mega_max_thumbs_per_set == 5000


@pytest.mark.asyncio
async def test_mega_250_images_cap_20_even_sampling_pre_conversion_and_full_7z_pack(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    # Build source fixture once, then fake megatools copies all 250 images across subfolders into dest
    src_fixture = tmp_path / "fixture_250"
    sample_bytes_path = tmp_path / "tpl.png"
    _write_sample_png(sample_bytes_path)
    png_bytes = sample_bytes_path.read_bytes()
    for i in range(1, 251):
        sub = "SetA" if i <= 125 else "SetB"
        p = src_fixture / "BigMegaAlbum" / sub / f"img_{i:04d}.png"
        p.parent.mkdir(parents=True, exist_ok=True)
        p.write_bytes(png_bytes)

    fake_mega = tmp_path / "megatools"
    fake_mega.write_text(
        f"""#!/usr/bin/env python3
import pathlib, shutil, sys
if sys.argv[1] == "ls":
    sys.exit(1)
dest = pathlib.Path(sys.argv[sys.argv.index("--path") + 1])
shutil.copytree({str(src_fixture / 'BigMegaAlbum')!r}, dest / "BigMegaAlbum", dirs_exist_ok=True)
print("F " + str(dest / "BigMegaAlbum" / "SetA" / "img_0001.png"))
sys.exit(0)
""",
        encoding="utf-8",
    )
    fake_mega.chmod(fake_mega.stat().st_mode | stat.S_IXUSR)

    cfg = _make_settings(
        tmp_path,
        megatools_path=str(fake_mega),
        mega_max_thumbs_per_set=20,
    )
    db = Database(cfg.db_path, crypto=CryptoManager(cfg.app_encryption_key))
    db.init_schema()

    converted_calls: list[str] = []
    orig_img_fn = thumbnails_mod.create_webp_thumbnail_from_image

    def _counting_img_fn(image_path: Path, out_path: Path, **kw: Any) -> bool:
        converted_calls.append(image_path.name)
        return orig_img_fn(image_path, out_path, **kw)

    monkeypatch.setattr(thumbnails_mod, "create_webp_thumbnail_from_image", _counting_img_fn)

    copied_archive_copy = tmp_path / "captured_backup.7z"
    seven_zip_exe = find_7zip_exe()

    class _FakeTgClient:
        session = SimpleNamespace(dc_id=1, auth_key=b"k")

        def is_connected(self) -> bool:
            return True

        async def get_input_entity(self, target: Any) -> Any:
            return target

        async def upload_file(self, file: str, **_kw: Any) -> Any:
            src_vol = Path(file)
            if src_vol.exists() and not copied_archive_copy.exists():
                shutil.copy2(src_vol, copied_archive_copy)
            return SimpleNamespace(name=src_vol.name)

        async def send_file(self, _target: Any, file: Any, **_kw: Any) -> Any:
            return SimpleNamespace(id=777)

    class _FakeTgMgr:
        async def acquire(self):
            raise RuntimeError("unused")

    fake_client = _FakeTgClient()
    logs: list[str] = []

    async def _log(m: str) -> None:
        logs.append(m)

    async def _noop_prog(_p: dict[str, Any]) -> None:
        return None

    async def _noop_ctrl() -> None:
        return None

    job_staging = cfg.staging_dir / "job_1"
    job_archive = cfg.archive_dir / "job_1"
    job_staging.mkdir(parents=True, exist_ok=True)
    ctx = JobContext(
        job_id=1,
        settings=cfg,
        db=db,
        tg_manager=_FakeTgMgr(),  # type: ignore[arg-type]
        staging_dir=job_staging,
        archive_dir=job_archive,
        destination="telegram",
        mode="standard",
        log=_log,
        emit_progress=_noop_prog,
        check_control=_noop_ctrl,
    )

    bundles = await MegaProvider().run_job(
        ctx,
        {"urls": "https://mega.nz/folder/MegaBig250#Key123456", "set_title": "MegaBigSet"},
        None,
    )
    assert len(bundles) == 1
    assert bundles[0].file_count == 250
    assert bundles[0].max_thumbs == 20

    res = await pack_upload_and_record(
        settings=cfg,
        db=db,
        tg_manager=_FakeTgMgr(),  # type: ignore[arg-type]
        staging_dir=job_staging,
        archive_dir=job_archive,
        bundles=bundles,
        log_cb=_log,
        progress_cb=_noop_prog,
        check_control=_noop_ctrl,
        client=fake_client,
    )
    assert res["batch_num"] == 1

    # Verify Pillow was ONLY invoked on the 20 sampled images, including first and last
    assert len(converted_calls) == 20
    assert converted_calls[0] == "img_0001.png"
    assert converted_calls[-1] == "img_0250.png"
    assert any("MEGA cap active: generating 20 evenly-spaced previews out of 250 media files" in ln for ln in logs)

    # Verify DB & Archive Browser metadata still reflect ALL 250 files while storing 20 thumbnails
    search_res = db.search_sets()
    assert len(search_res["items"]) == 1
    card = search_res["items"][0]
    assert card["total_files"] == 250
    assert len(card["thumbs"]) == 20
    assert card["thumbs"][0]["filename"] == "img_0001.png"
    assert card["thumbs"][-1]["filename"] == "img_0250.png"

    # Verify ALL 250 PNG files were packed into the encrypted .7z archive
    ls_res = subprocess.run(
        [seven_zip_exe, "l", f"-p{cfg.zip_password}", str(copied_archive_copy)],
        capture_output=True,
        text=True,
        check=True,
    )
    archived_pngs = [ln for ln in ls_res.stdout.splitlines() if ".png" in ln]
    assert len(archived_pngs) == 250


def test_mega_cap_adjacent_fallback_on_corrupt_candidate(tmp_path: Path) -> None:
    bundle_dir = tmp_path / "bundle_mixed"
    out_dir = tmp_path / "thumbs_out"
    sample_png = tmp_path / "tpl.png"
    _write_sample_png(sample_png)
    valid_bytes = sample_png.read_bytes()

    for i in range(1, 51):
        p = bundle_dir / f"pic_{i:03d}.png"
        p.parent.mkdir(parents=True, exist_ok=True)
        # Corrupt the exact first sampled item (idx 0 -> pic_001) and a middle sampled item (idx 27 -> pic_028)
        if i in {1, 28}:
            p.write_bytes(b"NOT_AN_IMAGE_CORRUPT")
        else:
            p.write_bytes(valid_bytes)

    notes: list[str] = []
    thumbs, skipped = thumbnails_mod.generate_bundle_media_thumbnails(
        bundle_dir,
        out_dir,
        max_thumbs=10,
        log_notes=notes,
    )
    assert len(thumbs) == 10
    assert skipped == 2
    thumb_names = [t["filename"] for t in thumbs]
    assert "pic_002.png" in thumb_names
    assert "pic_029.png" in thumb_names
    assert notes and "10 evenly-spaced previews out of 50" in notes[0]
    for t in thumbs:
        assert Path(t["temp_path"]).exists()
        assert Path(t["temp_path"]).stat().st_size > 0


@pytest.mark.asyncio
async def test_mega_cap_zero_uncapped_and_other_providers_uncapped(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    src_25 = tmp_path / "fixture_25"
    tpl = tmp_path / "tpl.png"
    _write_sample_png(tpl)
    png_bytes = tpl.read_bytes()
    for i in range(1, 26):
        p = src_25 / f"p_{i:03d}.png"
        p.parent.mkdir(parents=True, exist_ok=True)
        p.write_bytes(png_bytes)

    fake_mega = tmp_path / "megatools"
    fake_mega.write_text(
        f"""#!/usr/bin/env python3
import pathlib, shutil, sys
if sys.argv[1] == "ls":
    sys.exit(1)
dest = pathlib.Path(sys.argv[sys.argv.index("--path") + 1])
shutil.copytree({str(src_25)!r}, dest / "Mega25", dirs_exist_ok=True)
sys.exit(0)
""",
        encoding="utf-8",
    )
    fake_mega.chmod(fake_mega.stat().st_mode | stat.S_IXUSR)

    # 1. MEGA_MAX_THUMBS_PER_SET=0 -> MEGA stays uncapped (all 25 thumbnails generated)
    cfg_zero = _make_settings(
        tmp_path / "mega_zero",
        megatools_path=str(fake_mega),
        mega_max_thumbs_per_set=0,
    )
    db_zero = Database(cfg_zero.db_path, crypto=CryptoManager(cfg_zero.app_encryption_key))
    db_zero.init_schema()
    ctx_zero = JobContext(
        job_id=10,
        settings=cfg_zero,
        db=db_zero,
        tg_manager=SimpleNamespace(),  # type: ignore[arg-type]
        staging_dir=cfg_zero.staging_dir / "job_10",
        archive_dir=cfg_zero.archive_dir / "job_10",
        destination="local",
        mode="standard",
        log=lambda _m: __import__("asyncio").sleep(0),
        emit_progress=lambda _p: __import__("asyncio").sleep(0),
        check_control=lambda: __import__("asyncio").sleep(0),
    )
    ctx_zero.staging_dir.mkdir(parents=True, exist_ok=True)
    bundles_zero = await MegaProvider().run_job(
        ctx_zero,
        {"urls": "https://mega.nz/folder/MegaUncapped#Key123456"},
        None,
    )
    assert bundles_zero[0].max_thumbs is None
    save_local_bundles(settings=cfg_zero, db=db_zero, bundles=bundles_zero)
    assert len(db_zero.search_sets()["items"][0]["thumbs"]) == 25

    # 2. Non-MEGA provider remains uncapped even when MEGA_MAX_THUMBS_PER_SET=5
    cfg_other = _make_settings(
        tmp_path / "other_uncapped",
        mega_max_thumbs_per_set=5,
    )
    db_other = Database(cfg_other.db_path, crypto=CryptoManager(cfg_other.app_encryption_key))
    db_other.init_schema()
    other_work = cfg_other.staging_dir / "job_11" / "mf_album"
    shutil.copytree(src_25, other_work)

    ctx_other = JobContext(
        job_id=11,
        settings=cfg_other,
        db=db_other,
        tg_manager=SimpleNamespace(),  # type: ignore[arg-type]
        staging_dir=cfg_other.staging_dir / "job_11",
        archive_dir=cfg_other.archive_dir / "job_11",
        destination="local",
        mode="standard",
        log=lambda _m: __import__("asyncio").sleep(0),
        emit_progress=lambda _p: __import__("asyncio").sleep(0),
        check_control=lambda: __import__("asyncio").sleep(0),
    )
    ok, fcnt, _info = await flush_staged_dir_bundle(
        ctx_other,
        work_dir=other_work,
        source_site="mediafire",
        source_url="https://www.mediafire.com/folder/mf123/test",
        set_group_key="mediafire:mf123",
        fallback_title="MediaFireAlbum",
        unpack_archives=False,
    )
    assert ok is True
    assert fcnt == 25
    card_other = db_other.search_sets()["items"][0]
    assert card_other["total_files"] == 25
    assert len(card_other["thumbs"]) == 25
