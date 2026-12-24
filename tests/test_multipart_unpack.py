"""Regression tests for multi-part archive grouping, MediaFire per-folder flush, and split unpack diagnostics."""

from __future__ import annotations

import base64
import dataclasses
import io
import subprocess
import zipfile
from pathlib import Path
from typing import Any
from unittest.mock import patch

import httpx
import pytest
from PIL import Image

from app.archiver_core import (
    DiskSpaceGuardTriggered,
    check_multipart_missing_volumes,
    find_7zip_exe,
    find_unrar_exe,
    parse_multipart_volume_name,
    unpack_archives_in_dir_async,
)
from app.config import Settings, load_settings
from app.crypto import CryptoManager
from app.db import Database
from app.providers.base import JobContext
from app.providers.mediafire import (
    MediaFireFile,
    MediaFireProvider,
    MediaFireTarget,
    _normalize_archive_filename,
    group_mediafire_download_units,
    parse_mediafire_url,
)
from app.telegram_client import TelegramSessionManager


def _make_settings(tmp_path: Path, **overrides: Any) -> Settings:
    kw: dict[str, Any] = {
        "base_dir": tmp_path,
        "db_path": tmp_path / "archiver.db",
        "session_path": tmp_path / "archiver_session",
        "staging_dir": tmp_path / "temp_staging",
        "archive_dir": tmp_path / "temp_archives",
        "thumbnails_dir": tmp_path / "thumbnails",
        "hosted_media_dir": tmp_path / "temp_hosted_media",
        "index_csv_path": tmp_path / "master_index.csv",
        "progress_json_path": tmp_path / "progress.json",
        "parent_cache_json_path": tmp_path / "parent_cache.json",
        "api_id": 12345,
        "api_hash": "0123456789abcdef",
        "zip_password": "test-zip-password",
        "app_encryption_key": "test-master-secret",
        "disk_guard_min_free_gb": 0.01,
        "dashboard_user": "",
        "dashboard_password_hash": "",
        "session_secret": "",
    }
    kw.update(overrides)
    return dataclasses.replace(load_settings(tmp_path / "nonexistent.env"), **kw)


def _write_test_png(path: Path, color: tuple[int, int, int] = (200, 90, 140), size: tuple[int, int] = (128, 128)) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    Image.new("RGB", size, color=color).save(path, format="PNG")


def _png_bytes(color: tuple[int, int, int] = (90, 140, 220)) -> bytes:
    buf = io.BytesIO()
    Image.new("RGB", (64, 96), color=color).save(buf, format="PNG")
    return buf.getvalue()


def _b64(url: str) -> str:
    return base64.b64encode(url.encode("utf-8")).decode("ascii")


def test_multipart_volume_name_parsing_and_normalization(tmp_path: Path) -> None:
    assert _normalize_archive_filename("%252302.part1.rar") == "#02.part1.rar"
    t = parse_mediafire_url("https://www.mediafire.com/file/abc123/%252302.part2.rar/file")
    assert t.slug == "#02.part2.rar"

    rar1 = parse_multipart_volume_name("#02.part1.rar")
    rar2 = parse_multipart_volume_name("#02.part02.rar")
    assert rar1 is not None and rar2 is not None
    assert rar1.kind == "rar_part" and rar1.group_key == rar2.group_key
    assert rar1.is_primary and not rar2.is_primary
    assert (rar1.part_num, rar2.part_num) == (1, 2)

    s7_1 = parse_multipart_volume_name("Album.7z.001")
    s7_2 = parse_multipart_volume_name("Album.7z.002")
    assert s7_1 is not None and s7_2 is not None
    assert s7_1.kind == "split_7z" and s7_1.group_key == s7_2.group_key
    assert s7_1.is_primary and not s7_2.is_primary and s7_2.is_continuation_ext

    sz_1 = parse_multipart_volume_name("Album.zip.001")
    sz_2 = parse_multipart_volume_name("Album.zip.002")
    assert sz_1 is not None and sz_2 is not None
    assert sz_1.kind == "split_zip_num" and sz_1.is_primary and not sz_2.is_primary

    old_rar = parse_multipart_volume_name("Old.rar")
    old_r00 = parse_multipart_volume_name("Old.r00")
    assert old_rar is not None and old_r00 is not None
    assert old_rar.group_key == old_r00.group_key and old_rar.is_primary and not old_r00.is_primary

    old_zip = parse_multipart_volume_name("Old.zip")
    old_z01 = parse_multipart_volume_name("Old.z01")
    assert old_zip is not None and old_z01 is not None
    assert old_zip.group_key == old_z01.group_key and old_zip.is_primary and not old_z01.is_primary

    assert parse_multipart_volume_name("photo_01.jpg") is None

    # Gap checks
    assert "part2" in (check_multipart_missing_volumes([tmp_path / "a.part1.rar", tmp_path / "a.part3.rar"]) or "").lower()
    assert ".002" in (check_multipart_missing_volumes([tmp_path / "b.7z.001", tmp_path / "b.7z.003"]) or "").lower()
    assert "only part1" in (check_multipart_missing_volumes([tmp_path / "c.part1.rar"]) or "").lower()
    assert check_multipart_missing_volumes([tmp_path / "d.part1.rar", tmp_path / "d.part2.rar"]) is None


@pytest.mark.asyncio
async def test_mediafire_multipart_folder_groups_parts_and_flushes_per_folder(tmp_path: Path) -> None:
    """Large .part1.rar + .part2.rar volumes stay in one unit across >1.5GB wave cap, and Folder A flushes before Folder B."""
    settings = _make_settings(tmp_path, max_batch_mb=1500)
    db = Database(settings.db_path, crypto=CryptoManager(settings.app_encryption_key))
    db.init_schema()

    big_part_bytes = 2_300 * 1024 * 1024  # 2.3 GB > 1.5 GB wave cap

    def handler(request: httpx.Request) -> httpx.Response:
        url = str(request.url)
        if "folder/get_info.php" in url:
            return httpx.Response(200, json={"response": {"result": "Success", "folder_info": {"name": "PhotographyPack"}}})
        if "folder/get_content.php" in url:
            qs = request.url.params
            fkey = qs.get("folder_key", "")
            ctype = qs.get("content_type", "")
            if fkey == "rootfld" and ctype == "folders":
                return httpx.Response(
                    200,
                    json={
                        "response": {
                            "result": "Success",
                            "folder_content": {
                                "more_chunks": "no",
                                "folders": [
                                    {"folderkey": "subA", "name": "FolderA"},
                                    {"folderkey": "subB", "name": "FolderB"},
                                ],
                            },
                        }
                    },
                )
            if fkey == "subA" and ctype == "files":
                return httpx.Response(
                    200,
                    json={
                        "response": {
                            "result": "Success",
                            "folder_content": {
                                "more_chunks": "no",
                                "files": [
                                    # Intentionally reversed API order: part2 before part1
                                    {
                                        "quickkey": "qka2",
                                        "filename": "#02.part2.rar",
                                        "size": str(big_part_bytes),
                                        "password_protected": "no",
                                        "links": {"normal_download": "https://www.mediafire.com/file/qka2/%252302.part2.rar/file"},
                                    },
                                    {
                                        "quickkey": "qka1",
                                        "filename": "#02.part1.rar",
                                        "size": str(big_part_bytes),
                                        "password_protected": "no",
                                        "links": {"normal_download": "https://www.mediafire.com/file/qka1/%252302.part1.rar/file"},
                                    },
                                ],
                            },
                        }
                    },
                )
            if fkey == "subB" and ctype == "files":
                return httpx.Response(
                    200,
                    json={
                        "response": {
                            "result": "Success",
                            "folder_content": {
                                "more_chunks": "no",
                                "files": [
                                    {
                                        "quickkey": "qkb1",
                                        "filename": "#03.part1.rar",
                                        "size": str(big_part_bytes),
                                        "password_protected": "no",
                                        "links": {"normal_download": "https://www.mediafire.com/file/qkb1/%252303.part1.rar/file"},
                                    },
                                    {
                                        "quickkey": "qkb2",
                                        "filename": "#03.part2.rar",
                                        "size": str(big_part_bytes),
                                        "password_protected": "no",
                                        "links": {"normal_download": "https://www.mediafire.com/file/qkb2/%252303.part2.rar/file"},
                                    },
                                ],
                            },
                        }
                    },
                )
            return httpx.Response(
                200,
                json={"response": {"result": "Success", "folder_content": {"more_chunks": "no", "folders": [], "files": []}}},
            )

        if "file/get_info.php" in url:
            return httpx.Response(404)
        for qk in ("qka1", "qka2", "qkb1", "qkb2"):
            if f"mediafire.com/file/{qk}" in url:
                dlink = f"https://download77.mediafire.com/{qk}/blob.rar"
                return httpx.Response(
                    200,
                    text=f'<a id="downloadButton" href="#" data-scrambled-url="{_b64(dlink)}">Download</a>',
                )
        return httpx.Response(404)

    timeline: list[tuple[str, Any]] = []
    job_staging = settings.staging_dir / "job_1"

    async def fake_stream(
        _client: Any,
        _url: str,
        dest_path: Path,
        **kw: Any,
    ) -> int:
        # Before FolderB's first volume starts downloading, FolderA must have been flushed and staging cleared!
        if dest_path.name == "#03.part1.rar":
            assert not any(p.is_file() for p in job_staging.rglob("*")), "Staging should be empty before next folder starts"
        dest_path.parent.mkdir(parents=True, exist_ok=True)
        dest_path.write_bytes(b"Rar!\x1a\x07\x01\x00dummy-part")
        timeline.append(("download", dest_path.name))
        return 20

    unrar_cmds: list[list[str]] = []

    async def fake_subproc(cmd: list[str], **_kw: Any) -> tuple[int, str, str]:
        timeline.append(("subproc", [Path(cmd[0]).name, *cmd[1:]]))
        unrar_cmds.append(cmd)
        if cmd[1] == "lt":
            if "-pexample.org" in cmd:
                target_arc = Path(cmd[-1])
                folder = "InnerA" if target_arc.name.startswith("#02") else "InnerB"
                return 0, f"Name: {folder}/01.png\nType: File\nSize: 512\nFlags: encrypted\nName: {folder}/02.png\nType: File\nSize: 512\nFlags: encrypted\n", ""
            return 11, "", "The specified password is incorrect."
        if cmd[1] == "x":
            assert "-pexample.org" in cmd
            target_arc = Path(cmd[-2])
            out_dir = Path(cmd[-1].rstrip("/"))
            folder = "InnerA" if target_arc.name.startswith("#02") else "InnerB"
            _write_test_png(out_dir / folder / "01.png", (200, 40, 80))
            _write_test_png(out_dir / folder / "02.png", (40, 180, 120))
            return 0, "All OK", ""
        return 1, "", "unexpected"

    logs: list[str] = []

    async def log_cb(m: str) -> None:
        logs.append(m)

    async def noop_prog(_p: dict[str, Any]) -> None:
        return None

    async def noop_ctrl() -> None:
        return None

    provider = MediaFireProvider(
        http_client_factory=lambda: httpx.AsyncClient(transport=httpx.MockTransport(handler)),
        resolve_delay_range=(0.0, 0.0),
    )
    ctx = JobContext(
        job_id=1,
        settings=settings,
        db=db,
        tg_manager=TelegramSessionManager(settings),
        staging_dir=job_staging,
        archive_dir=settings.archive_dir / "job_1",
        destination="local",
        mode="standard",
        log=log_cb,
        emit_progress=noop_prog,
        check_control=noop_ctrl,
    )

    with (
        patch("app.providers.mediafire.stream_http_download", side_effect=fake_stream),
        patch("app.archiver_core._run_subprocess_async", side_effect=fake_subproc),
    ):
        await provider.run_job(
            ctx,
            {
                "urls": "https://www.mediafire.com/folder/rootfld/PhotographyPack",
                "archive_password": "example.org",
                "unpack_archives": True,
            },
            None,
        )

    # Verify download order and immediate per-folder flush
    dl_order = [name for kind, name in timeline if kind == "download"]
    assert dl_order == ["#02.part1.rar", "#02.part2.rar", "#03.part1.rar", "#03.part2.rar"]

    # Extractor ran ONLY on .part1.rar (never separately on .part2.rar!)
    tested_or_extracted = [Path(c[-1] if c[1] == "lt" else c[-2]).name for c in unrar_cmds]
    assert all(name.endswith(".part1.rar") for name in tested_or_extracted), f"Unexpected volume passed to unrar: {tested_or_extracted}"

    # Verify FolderA unpacked+recorded as 1 set before FolderB
    rows = db.search_sets(limit=10)["items"]
    assert len(rows) == 2
    assert all(r["total_files"] == 2 for r in rows)
    assert all(len(r.get("thumbs") or []) == 2 for r in rows)
    assert not any(p.is_file() for p in job_staging.rglob("*"))


@pytest.mark.asyncio
async def test_mediafire_individual_file_urls_group_split_parts_together(tmp_path: Path) -> None:
    """Separately pasted /file/ URLs with double-encoded filenames for part2 & part1 group into one unit."""
    settings = _make_settings(tmp_path, max_batch_mb=1500)
    db = Database(settings.db_path, crypto=CryptoManager(settings.app_encryption_key))
    db.init_schema()

    big_part = 2_300 * 1024 * 1024
    solo_zip = _png_bytes((20, 210, 90))
    zip_buf = io.BytesIO()
    with zipfile.ZipFile(zip_buf, "w") as zf:
        zf.writestr("SoloDir/pic.png", solo_zip)
    solo_zip_bytes = zip_buf.getvalue()

    info_map = {
        "qkp2": {"quickkey": "qkp2", "filename": "%252302.part2.rar", "size": str(big_part), "password_protected": "no"},
        "qkp1": {"quickkey": "qkp1", "filename": "%252302.part1.rar", "size": str(big_part), "password_protected": "no"},
        "qksolo": {"quickkey": "qksolo", "filename": "SoloSet.zip", "size": str(len(solo_zip_bytes)), "password_protected": "no"},
    }

    def handler(request: httpx.Request) -> httpx.Response:
        url = str(request.url)
        if "file/get_info.php" in url:
            qk = request.url.params.get("quick_key", "")
            if qk in info_map:
                return httpx.Response(200, json={"response": {"result": "Success", "file_info": info_map[qk]}})
        for qk in info_map:
            if f"mediafire.com/file/{qk}" in url:
                dlink = f"https://download77.mediafire.com/{qk}/payload"
                return httpx.Response(200, text=f'<a id="downloadButton" href="{dlink}">Download</a>')
        return httpx.Response(404)

    dl_names: list[str] = []

    async def fake_stream(_c: Any, _url: str, dest_path: Path, **_kw: Any) -> int:
        dl_names.append(dest_path.name)
        dest_path.parent.mkdir(parents=True, exist_ok=True)
        if dest_path.name == "SoloSet.zip":
            dest_path.write_bytes(solo_zip_bytes)
            return len(solo_zip_bytes)
        dest_path.write_bytes(b"Rar!\x1a\x07\x01\x00part")
        return 20

    unrar_targets: list[str] = []

    from app.archiver_core import _run_subprocess_async as real_subproc

    async def fake_subproc(cmd: list[str], **kw: Any) -> tuple[int, str, str]:
        if Path(cmd[0]).name != "unrar":
            return await real_subproc(cmd, **kw)
        target_arc = Path(cmd[-1] if cmd[1] == "lt" else cmd[-2])
        unrar_targets.append(target_arc.name)
        if cmd[1] == "lt":
            return 0, "Name: #02_Images/p1.png\nType: File\nSize: 200\n", ""
        if cmd[1] == "x":
            out_dir = Path(cmd[-1].rstrip("/"))
            _write_test_png(out_dir / "#02_Images" / "p1.png")
            return 0, "All OK", ""
        return 1, "", "err"

    provider = MediaFireProvider(
        http_client_factory=lambda: httpx.AsyncClient(transport=httpx.MockTransport(handler)),
        resolve_delay_range=(0.0, 0.0),
    )

    async def noop_log(_m: str) -> None:
        return None

    async def noop_prog(_p: dict[str, Any]) -> None:
        return None

    async def noop_ctrl() -> None:
        return None

    ctx = JobContext(
        job_id=2,
        settings=settings,
        db=db,
        tg_manager=TelegramSessionManager(settings),
        staging_dir=settings.staging_dir / "job_2",
        archive_dir=settings.archive_dir / "job_2",
        destination="local",
        mode="standard",
        log=noop_log,
        emit_progress=noop_prog,
        check_control=noop_ctrl,
    )

    pasted = (
        "https://www.mediafire.com/file/qkp2/%252302.part2.rar/file\n"
        "https://www.mediafire.com/file/qkp1/%252302.part1.rar/file\n"
        "https://www.mediafire.com/file/qksolo/SoloSet.zip/file\n"
    )
    with (
        patch("app.providers.mediafire.stream_http_download", side_effect=fake_stream),
        patch("app.archiver_core._run_subprocess_async", side_effect=fake_subproc),
    ):
        await provider.run_job(ctx, {"urls": pasted, "unpack_archives": True}, None)

    assert dl_names == ["#02.part1.rar", "#02.part2.rar", "SoloSet.zip"]
    assert set(unrar_targets) == {"#02.part1.rar"}
    rows = db.search_sets(limit=10)["items"]
    assert len(rows) == 2
    assert all(len(r.get("thumbs") or []) == 1 for r in rows)


@pytest.mark.asyncio
async def test_mediafire_multipart_disk_guard_checks_combined_size(tmp_path: Path) -> None:
    """Combined split-archive size guards both pre-download and pre-unpack headroom."""
    settings = _make_settings(tmp_path, disk_guard_min_free_gb=15.0)
    db = Database(settings.db_path, crypto=CryptoManager(settings.app_encryption_key))
    db.init_schema()

    big_part = 2_300 * 1024 * 1024  # 4.6 GB combined for 2 parts
    info_map = {
        "q1": {"quickkey": "q1", "filename": "Huge.part1.rar", "size": str(big_part), "password_protected": "no"},
        "q2": {"quickkey": "q2", "filename": "Huge.part2.rar", "size": str(big_part), "password_protected": "no"},
    }

    def handler(request: httpx.Request) -> httpx.Response:
        url = str(request.url)
        if "file/get_info.php" in url:
            qk = request.url.params.get("quick_key", "")
            return httpx.Response(200, json={"response": {"result": "Success", "file_info": info_map[qk]}})
        for qk in info_map:
            if f"mediafire.com/file/{qk}" in url:
                return httpx.Response(200, text=f'<a id="downloadButton" href="https://download9.mediafire.com/{qk}/blob.rar">Download</a>')
        return httpx.Response(404)

    async def fake_stream(_c: Any, _url: str, dest_path: Path, **_kw: Any) -> int:
        dest_path.parent.mkdir(parents=True, exist_ok=True)
        dest_path.write_bytes(b"Rar!\x1a\x07\x01\x00raw")
        return 12

    logs: list[str] = []

    async def log_cb(m: str) -> None:
        logs.append(m)

    async def noop_prog(_p: dict[str, Any]) -> None:
        return None

    async def noop_ctrl() -> None:
        return None

    pasted = "https://www.mediafire.com/file/q1/Huge.part1.rar/file\nhttps://www.mediafire.com/file/q2/Huge.part2.rar/file"

    # Case A: 18 GB free -> 18.0 - 4.6 = 13.4 < 15.0 -> blocks download cleanly with DiskSpaceGuardTriggered
    provider_a = MediaFireProvider(
        http_client_factory=lambda: httpx.AsyncClient(transport=httpx.MockTransport(handler)),
        resolve_delay_range=(0.0, 0.0),
    )
    ctx_a = JobContext(
        job_id=3,
        settings=settings,
        db=db,
        tg_manager=TelegramSessionManager(settings),
        staging_dir=settings.staging_dir / "job_3",
        archive_dir=settings.archive_dir / "job_3",
        destination="local",
        mode="standard",
        log=log_cb,
        emit_progress=noop_prog,
        check_control=noop_ctrl,
    )
    with patch("app.archiver_core.get_free_disk_gb", return_value=18.0):
        with pytest.raises(DiskSpaceGuardTriggered):
            await provider_a.run_job(ctx_a, {"urls": pasted, "unpack_archives": True}, None)

    # Case B: 22 GB free before DL (headroom 7 GB > 4.6 GB), then 17.4 GB after DL -> 17.4 - 4.6 < 15.0 -> skips unpack cleanly and keeps raw volumes
    free_seq = iter([22.0, 17.4, 17.4, 17.4])
    with (
        patch("app.archiver_core.get_free_disk_gb", side_effect=lambda _p: next(free_seq, 22.0)),
        patch("app.providers.mediafire.stream_http_download", side_effect=fake_stream),
    ):
        await provider_a.run_job(ctx_a, {"urls": pasted, "unpack_archives": True}, None)

    assert any("skipping auto-extract" in line.lower() for line in logs)
    rows = db.search_sets(limit=10)["items"]
    assert len(rows) == 1
    assert rows[0]["total_files"] == 2  # both raw volumes archived intact


@pytest.mark.asyncio
async def test_real_7z_split_volumes_and_nested_zip_extraction_and_cleanup(tmp_path: Path) -> None:
    """Real /usr/bin/7z extracts .7z.001 + .7z.002 + nested .zip and removes all volume parts afterward."""
    settings = _make_settings(tmp_path)
    seven_zip = find_7zip_exe()
    assert seven_zip == "/usr/bin/7z"

    src_dir = tmp_path / "src_build"
    nested_src = tmp_path / "nested_src"
    _write_test_png(nested_src / "NestedSet" / "nested_img.png", (10, 200, 180), size=(240, 240))
    nested_zip = src_dir / "SplitSet" / "inner_bonus.zip"
    nested_zip.parent.mkdir(parents=True, exist_ok=True)
    with zipfile.ZipFile(nested_zip, "w") as zf:
        zf.write(nested_src / "NestedSet" / "nested_img.png", arcname="NestedSet/nested_img.png")

    # Add two larger incompressible noise PNGs so -v15k forces at least .7z.001 and .7z.002
    _write_test_png(src_dir / "SplitSet" / "p01.png", (250, 100, 100), size=(300, 300))
    import os
    (src_dir / "SplitSet" / "large.bin").write_bytes(os.urandom(32768))

    work_dir = tmp_path / "work_7z"
    work_dir.mkdir(parents=True)
    split_base = work_dir / "BundleSplit.7z"
    res = subprocess.run(
        [seven_zip, "a", "-t7z", "-mx=0", "-pMy7zPw", "-mhe=on", "-v15k", str(split_base), str(src_dir / "SplitSet")],
        capture_output=True,
        text=True,
        check=False,
    )
    assert res.returncode == 0, res.stderr
    vol_files = sorted(work_dir.glob("BundleSplit.7z.*"))
    assert len(vol_files) >= 2, f"Expected multi-part .7z.001/.7z.002 volumes, got {vol_files}"

    logs: list[str] = []

    async def log_cb(m: str) -> None:
        logs.append(m)

    cnt, inner = await unpack_archives_in_dir_async(
        work_dir,
        settings=settings,
        passwords=["My7zPw"],
        max_depth=2,
        log_cb=log_cb,
    )
    assert cnt == 2  # outer split 7z + inner nested zip
    assert inner == "SplitSet"
    assert not any(work_dir.glob("BundleSplit.7z.*"))
    assert not (work_dir / "SplitSet" / "inner_bonus.zip").exists()
    assert (work_dir / "SplitSet" / "p01.png").exists()
    assert (work_dir / "SplitSet" / "NestedSet" / "nested_img.png").exists()


@pytest.mark.asyncio
async def test_unpack_missing_volume_vs_wrong_password_diagnostics(tmp_path: Path) -> None:
    """Missing part2.rar logs explicit missing-volume diagnostic; genuine wrong password logs wrong-password diagnostic."""
    settings = _make_settings(tmp_path)
    seven_zip = find_7zip_exe()
    assert find_unrar_exe() == "/usr/local/bin/unrar"

    async def collect(logs: list[str]):
        async def _cb(m: str) -> None:
            logs.append(m)
        return _cb

    # 1. Lonely part1.rar -> explicit missing volume, NOT wrong password
    d1 = tmp_path / "missing_p2"
    d1.mkdir()
    (d1 / "album.part1.rar").write_bytes(b"Rar!\x1a\x07\x01\x00hdr")
    logs1: list[str] = []
    cnt1, _ = await unpack_archives_in_dir_async(d1, settings=settings, log_cb=await collect(logs1))
    assert cnt1 == 0
    assert (d1 / "album.part1.rar").exists()
    joined1 = "\n".join(logs1).lower()
    assert "missing archive volume" in joined1
    assert "wrong or missing password" not in joined1

    # 2. Gap part1.rar + part3.rar -> missing part2
    d2 = tmp_path / "gap_p2"
    d2.mkdir()
    (d2 / "album.part1.rar").write_bytes(b"Rar!1")
    (d2 / "album.part3.rar").write_bytes(b"Rar!3")
    logs2: list[str] = []
    cnt2, _ = await unpack_archives_in_dir_async(d2, settings=settings, log_cb=await collect(logs2))
    assert cnt2 == 0
    joined2 = "\n".join(logs2).lower()
    assert "missing archive volume" in joined2 and "part2" in joined2
    assert (d2 / "album.part1.rar").exists() and (d2 / "album.part3.rar").exists()

    # 3. Genuine wrong password on real encrypted .7z
    src3 = tmp_path / "src3"
    _write_test_png(src3 / "secret.png")
    d3 = tmp_path / "wrong_pw_7z"
    d3.mkdir()
    enc7z = d3 / "locked.7z"
    res = subprocess.run(
        [seven_zip, "a", "-t7z", "-pTruePw", "-mhe=on", str(enc7z), str(src3 / "secret.png")],
        capture_output=True,
        text=True,
        check=False,
    )
    assert res.returncode == 0, res.stderr
    logs3: list[str] = []
    cnt3, _ = await unpack_archives_in_dir_async(d3, settings=settings, passwords=["BadPw"], log_cb=await collect(logs3))
    assert cnt3 == 0
    assert enc7z.exists()
    joined3 = "\n".join(logs3).lower()
    assert "wrong or missing password" in joined3
    assert "missing archive volume" not in joined3

    # 4. Genuine wrong password on unrar multi-part (.part1.rar + .part2.rar present)
    d4 = tmp_path / "wrong_pw_rar"
    d4.mkdir()
    (d4 / "pack.part1.rar").write_bytes(b"Rar!1")
    (d4 / "pack.part2.rar").write_bytes(b"Rar!2")
    logs4: list[str] = []

    async def fake_wrong_unrar(_cmd: list[str], **_kw: Any) -> tuple[int, str, str]:
        return 11, "", "The specified password is incorrect."

    with patch("app.archiver_core._run_subprocess_async", side_effect=fake_wrong_unrar):
        cnt4, _ = await unpack_archives_in_dir_async(d4, settings=settings, passwords=["bad"], log_cb=await collect(logs4))
    assert cnt4 == 0
    joined4 = "\n".join(logs4).lower()
    assert "wrong or missing password" in joined4
    assert "missing archive volume" not in joined4
    assert (d4 / "pack.part1.rar").exists() and (d4 / "pack.part2.rar").exists()
