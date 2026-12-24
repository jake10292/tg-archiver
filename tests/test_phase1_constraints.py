"""Tests verifying core server constraints: .env defaults & 7-Zip encrypted split packing."""

from __future__ import annotations

import os
import shutil
import subprocess
from pathlib import Path

from app.config import load_settings


def test_env_preserves_pipeline_constraints(tmp_path: Path) -> None:
    settings = load_settings(tmp_path / "empty.env")
    assert settings.max_bundle_mb == 11000
    assert settings.max_batch_mb == 1750
    assert settings.split_volume_mb == 1000
    assert settings.disk_guard_min_free_gb == 15.0
    assert settings.source_channel == 0
    assert settings.backup_channel == 0
    assert settings.catalog_channel == 0


def test_7zip_store_encrypted_split_and_extract(tmp_path: Path) -> None:
    exe = shutil.which("7zz") or shutil.which("7z") or shutil.which("7za")
    assert exe is not None, "7-Zip binary must be installed"

    staging = tmp_path / "staging" / "set_01"
    staging.mkdir(parents=True)
    payload = os.urandom(256 * 1024)  # 256 KB random (incompressible)
    sample_file = staging / "sample.bin"
    sample_file.write_bytes(payload)
    fixed_ts = 1700000000.0
    os.utime(sample_file, (fixed_ts, fixed_ts))
    (staging / "info.txt").write_text("Creator: #Test\n", encoding="utf-8")

    out_dir = tmp_path / "archives"
    out_dir.mkdir()
    archive_base = out_dir / "test_backup.7z"
    password = "TestStrongPassword!"

    # Split every 100 KB to verify multi-volume split + -mx=0 + -mhe=on
    res = subprocess.run(
        [
            exe,
            "a",
            "-t7z",
            "-mx=0",
            f"-p{password}",
            "-mhe=on",
            "-v100k",
            str(archive_base),
            ".",
        ],
        cwd=str(tmp_path / "staging"),
        capture_output=True,
        text=True,
        check=False,
    )
    assert res.returncode == 0, res.stderr

    volumes = sorted(out_dir.glob("test_backup.7z.*"))
    assert len(volumes) >= 3

    # Verify wrong password fails (header encryption -mhe=on hides filenames too)
    bad = subprocess.run(
        [exe, "l", "-pWrongPassword", str(volumes[0])],
        capture_output=True,
        text=True,
        check=False,
    )
    assert bad.returncode != 0

    # Verify extraction with correct password restores payload & mtime
    extract_dir = tmp_path / "extracted"
    extract_dir.mkdir()
    ok = subprocess.run(
        [exe, "x", f"-p{password}", f"-o{extract_dir}", str(volumes[0])],
        capture_output=True,
        text=True,
        check=False,
    )
    assert ok.returncode == 0, ok.stderr
    extracted_bin = extract_dir / "set_01" / "sample.bin"
    assert extracted_bin.read_bytes() == payload
    assert abs(extracted_bin.stat().st_mtime - fixed_ts) < 2.0
