"""Tests for Discord video embed transcoding (<id>_embed.mp4), 80 MB compatible threshold, quota & Range streaming."""

from __future__ import annotations

import shutil
import subprocess
import time
from dataclasses import replace
from pathlib import Path

from fastapi.testclient import TestClient

from app.crypto import CryptoManager
from app.db import Database
from app.media_host import (
    compute_embed_encode_params,
    delete_hosted_item_and_files,
    needs_discord_embed_transcode,
    probe_video_metadata,
)
from app.server import create_app
from app.share_server import create_share_app
from tests.test_db_migration import _make_settings
from tests.test_phase3_worker_ws import _FakeTgManager


def test_discord_embed_decision_logic_and_bitrate_math(tmp_path: Path) -> None:
    mp4 = tmp_path / "sample.mp4"
    mkv = tmp_path / "sample.mkv"
    mp4.write_bytes(b"0")
    mkv.write_bytes(b"0")

    # Already-compatible 60 MB H.264/AAC MP4 stays under raised 80 MB threshold -> no re-encoding
    assert (
        needs_discord_embed_transcode(
            mp4,
            "video/mp4",
            60 * 1024 * 1024,
            meta={"video_codec": "h264", "pix_fmt": "yuv420p", "audio_codec": "aac"},
            discord_embed_max_mb=80.0,
        )
        is False
    )

    # 95 MB H.264 MP4 exceeds 80 MB threshold -> transcode needed
    assert (
        needs_discord_embed_transcode(
            mp4,
            "video/mp4",
            95 * 1024 * 1024,
            meta={"video_codec": "h264", "pix_fmt": "yuv420p", "audio_codec": "aac"},
            discord_embed_max_mb=80.0,
        )
        is True
    )

    # Non-H.264 codecs (HEVC, VP9, AV1) or non-MP4 container ALWAYS transcode
    for codec in ("hevc", "vp9", "av1"):
        assert (
            needs_discord_embed_transcode(
                mp4,
                "video/mp4",
                12 * 1024 * 1024,
                meta={"video_codec": codec, "pix_fmt": "yuv420p", "audio_codec": "aac"},
                discord_embed_max_mb=80.0,
            )
            is True
        )
    assert (
        needs_discord_embed_transcode(
            mkv,
            "video/x-matroska",
            20 * 1024 * 1024,
            meta={"video_codec": "h264", "pix_fmt": "yuv420p", "audio_codec": "aac"},
            discord_embed_max_mb=80.0,
        )
        is True
    )

    # Non-video never transcodes
    assert needs_discord_embed_transcode(mp4, "image/png", 100 * 1024 * 1024) is False

    # Bitrate/scaling math targets ~45-75 MB with safe floor and 720p scaling
    p_1080 = compute_embed_encode_params(200 * 1024 * 1024, 120.0, 1920, 1080)
    assert 45.0 <= p_1080["target_mb"] <= 75.0
    assert p_1080["scale_720p"] is True
    assert p_1080["video_kbps"] >= 250
    assert p_1080["use_crf"] is False

    p_long = compute_embed_encode_params(500 * 1024 * 1024, 36000.0, 1280, 720)
    assert p_long["video_kbps"] == 250  # Safe floor
    assert p_long["audio_kbps"] == 96


def test_background_embed_transcode_routes_quota_and_cleanup(tmp_path: Path) -> None:
    ffmpeg = shutil.which("ffmpeg") or "/usr/local/bin/ffmpeg"
    if not Path(ffmpeg).exists():
        raise AssertionError("ffmpeg must be installed on host")

    # Generate a tiny non-H.264 (mpeg4 in .avi/.mov or libx265/vp9? mpeg4 in .mp4 always triggers non-H.264 transcode)
    src_vid = tmp_path / "clip_hevc_or_mpeg4.mp4"
    res = subprocess.run(
        [
            ffmpeg,
            "-y",
            "-f",
            "lavfi",
            "-i",
            "testsrc=duration=1.5:size=640x360:rate=15",
            "-c:v",
            "mpeg4",
            str(src_vid),
        ],
        capture_output=True,
        check=False,
    )
    assert res.returncode == 0, res.stderr
    raw_bytes = src_vid.read_bytes()

    settings = replace(
        _make_settings(tmp_path),
        public_share_base_url="https://share.example.test",
        discord_embed_max_mb=80.0,
    )
    db = Database(settings.db_path, crypto=CryptoManager(settings.app_encryption_key))
    db.init_schema()
    app = create_app(
        settings=settings,
        db=db,
        tg_manager=_FakeTgManager(settings.staging_dir),
        start_worker=False,
    )
    share_app = create_share_app(settings=settings, db=db)

    with TestClient(app) as client, TestClient(share_app) as sclient:
        init_r = client.post(
            "/api/uploads/init",
            json={
                "upload_mode": "host",
                "total_bytes": len(raw_bytes),
                "file_count": 1,
                "is_public": True,
                "expiry_choice": "7d",
            },
        )
        assert init_r.status_code == 200
        uid = init_r.json()["upload_id"]

        put_r = client.put(
            f"/api/uploads/{uid}/chunk",
            params={"relpath": src_vid.name, "offset": 0},
            content=raw_bytes,
        )
        assert put_r.status_code == 200

        comp_r = client.post(f"/api/uploads/{uid}/complete")
        assert comp_r.status_code == 200
        item = comp_r.json()["item"]
        sid = item["short_id"]
        assert item["embed_status"] == "pending"

        # Wait for background ffmpeg task to finish creating <id>_embed.mp4
        ready_item = None
        for _ in range(80):
            cur = db.get_hosted_media(sid)
            if cur and cur["embed_status"] == "ready":
                ready_item = cur
                break
            time.sleep(0.1)
        assert ready_item is not None
        assert ready_item["embed_relpath"] == f"{sid}/{sid}_embed.mp4"
        assert ready_item["embed_size_bytes"] > 0

        embed_file = settings.hosted_media_dir / ready_item["embed_relpath"]
        assert embed_file.exists()
        embed_meta = probe_video_metadata(embed_file)
        assert embed_meta["video_codec"] == "h264"
        assert embed_meta["pix_fmt"] == "yuv420p"

        # Vault quota counts BOTH original size + preview size
        assert db.get_hosted_media_usage_bytes() == len(raw_bytes) + ready_item["embed_size_bytes"]

        # Share HTML meta tags point to <id>_embed.mp4, Download link points to /download (original bytes intact)
        page_r = sclient.get(f"/m/{sid}")
        assert page_r.status_code == 200
        expected_embed_url = f"https://share.example.test/m/{sid}/{sid}_embed.mp4"
        assert f'property="og:video" content="{expected_embed_url}"' in page_r.text
        assert f'property="og:video:secure_url" content="{expected_embed_url}"' in page_r.text
        assert f'name="twitter:player:stream" content="{expected_embed_url}"' in page_r.text
        assert f'href="/m/{sid}/download"' in page_r.text

        # HEAD + HTTP Range requests work cleanly on <id>_embed.mp4
        h_emb = sclient.head(f"/m/{sid}/{sid}_embed.mp4")
        assert h_emb.status_code == 200
        assert h_emb.headers.get("accept-ranges") == "bytes"
        assert int(h_emb.headers["content-length"]) == ready_item["embed_size_bytes"]

        r_emb = sclient.get(f"/m/{sid}/{sid}_embed.mp4", headers={"Range": "bytes=0-127"})
        assert r_emb.status_code == 206
        assert len(r_emb.content) == 128

        # Original Download button still returns untouched original file
        dl_r = sclient.get(f"/m/{sid}/download")
        assert dl_r.status_code == 200
        assert dl_r.content == raw_bytes

        # Delete cleans both original file and <id>_embed.mp4 + resets quota
        assert delete_hosted_item_and_files(settings, db, sid) is True
        assert not (settings.hosted_media_dir / sid).exists()
        assert db.get_hosted_media_usage_bytes() == 0
