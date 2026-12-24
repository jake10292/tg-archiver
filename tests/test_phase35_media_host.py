"""Tests for Phase 3.5: File Drop chunked uploads, Media Vault, Range/Zip downloads, Telegram promotion, and share_server."""

from __future__ import annotations

import io
import time
import zipfile
from dataclasses import replace
from datetime import datetime, timedelta, timezone
from pathlib import Path

from fastapi.testclient import TestClient
from PIL import Image

from app.crypto import CryptoManager
from app.db import Database
from app.media_host import purge_expired_hosted_media
from app.server import create_app
from app.share_server import create_share_app
from tests.test_db_migration import _make_settings
from tests.test_phase3_worker_ws import _FakeTgManager


def _make_png_bytes(width: int = 32, height: int = 24) -> bytes:
    buf = io.BytesIO()
    img = Image.new("RGB", (width, height), color=(120, 180, 240))
    img.save(buf, format="PNG")
    return buf.getvalue()


def test_chunked_upload_disk_guard_quota_and_cancel(tmp_path: Path) -> None:
    settings = _make_settings(tmp_path)
    db = Database(settings.db_path, crypto=CryptoManager(settings.app_encryption_key))
    app = create_app(settings=settings, db=db, tg_manager=_FakeTgManager(settings.staging_dir), start_worker=False)

    with TestClient(app) as client:
        # 1. Pre-flight disk guard blocks huge incoming upload
        too_big = client.post(
            "/api/uploads/init",
            json={"upload_mode": "host", "total_bytes": 500 * (1024 ** 3), "file_count": 1},
        )
        assert too_big.status_code == 507
        assert "disk guard" in too_big.json()["detail"].lower()

        # 2. Hosted quota cap enforcement
        tight_settings = replace(settings, hosted_media_max_gb=0.00001)
        tight_app = create_app(settings=tight_settings, db=db, tg_manager=_FakeTgManager(settings.staging_dir), start_worker=False)
        with TestClient(tight_app) as tight_client:
            over_q = tight_client.post(
                "/api/uploads/init",
                json={"upload_mode": "host", "total_bytes": 50_000, "file_count": 1},
            )
            assert over_q.status_code == 400
            assert "quota" in over_q.json()["detail"].lower()

        # 3. Upload init + chunk + cancel cleans up temp_staging
        init_c = client.post(
            "/api/uploads/init",
            json={"upload_mode": "host", "total_bytes": 100, "file_count": 1},
        ).json()
        uid_cancel = init_c["upload_id"]
        r_chunk = client.put(
            f"/api/uploads/{uid_cancel}/chunk",
            params={"relpath": "temp.bin", "offset": 0},
            content=b"0123456789",
        )
        assert r_chunk.status_code == 200
        assert (settings.staging_dir / f"upload_{uid_cancel}").exists()

        r_del = client.delete(f"/api/uploads/{uid_cancel}")
        assert r_del.status_code == 200
        assert r_del.json()["cancelled"] is True
        assert not (settings.staging_dir / f"upload_{uid_cancel}").exists()


def test_chunked_image_upload_range_and_folder_zip_download(tmp_path: Path) -> None:
    settings = _make_settings(tmp_path)
    db = Database(settings.db_path, crypto=CryptoManager(settings.app_encryption_key))
    app = create_app(settings=settings, db=db, tg_manager=_FakeTgManager(settings.staging_dir), start_worker=False)
    png_bytes = _make_png_bytes(40, 30)

    with TestClient(app) as client:
        # Multi-chunk upload of PNG image (private by default)
        init = client.post(
            "/api/uploads/init",
            json={
                "upload_mode": "host",
                "total_bytes": len(png_bytes),
                "file_count": 1,
                "is_public": False,
                "expiry_choice": "7d",
            },
        ).json()
        uid = init["upload_id"]
        mid = len(png_bytes) // 2
        assert client.put(
            f"/api/uploads/{uid}/chunk", params={"relpath": "photo.png", "offset": 0}, content=png_bytes[:mid]
        ).status_code == 200
        assert client.put(
            f"/api/uploads/{uid}/chunk", params={"relpath": "photo.png", "offset": mid}, content=png_bytes[mid:]
        ).status_code == 200

        comp = client.post(f"/api/uploads/{uid}/complete")
        assert comp.status_code == 200
        item = comp.json()["item"]
        sid = item["short_id"]
        assert item["width"] == 40
        assert item["height"] == 30
        assert item["mime_type"] == "image/png"
        assert item["is_public"] is False

        # HTTP Range 206 Partial Content on dashboard /raw
        r_range = client.get(f"/api/hosted/{sid}/raw", headers={"Range": "bytes=0-15"})
        assert r_range.status_code == 206
        assert r_range.headers["accept-ranges"] == "bytes"
        assert r_range.headers["content-range"] == f"bytes 0-15/{len(png_bytes)}"
        assert r_range.content == png_bytes[:16]

        # Out-of-bounds range -> 416
        assert client.get(f"/api/hosted/{sid}/raw", headers={"Range": "bytes=999999-"}).status_code == 416

        # Download attachment header
        r_dl = client.get(f"/api/hosted/{sid}/download")
        assert r_dl.status_code == 200
        assert "attachment" in r_dl.headers["content-disposition"]
        assert r_dl.content == png_bytes

        # Folder bundle upload & on-the-fly .zip streaming download
        init_f = client.post(
            "/api/uploads/init",
            json={
                "upload_mode": "host",
                "total_bytes": 12,
                "file_count": 2,
                "bundle_name": "demo_folder",
                "is_folder": True,
                "is_public": True,
            },
        ).json()
        fuid = init_f["upload_id"]
        client.put(f"/api/uploads/{fuid}/chunk", params={"relpath": "demo_folder/a.txt", "offset": 0}, content=b"hello ")
        client.put(f"/api/uploads/{fuid}/chunk", params={"relpath": "demo_folder/sub/b.txt", "offset": 0}, content=b"world!")
        f_comp = client.post(f"/api/uploads/{fuid}/complete").json()
        fsid = f_comp["item"]["short_id"]
        assert f_comp["item"]["is_bundle"] is True
        assert f_comp["item"]["file_count"] == 2

        z_resp = client.get(f"/api/hosted/{fsid}/download")
        assert z_resp.status_code == 200
        assert z_resp.headers["content-type"] == "application/zip"
        with zipfile.ZipFile(io.BytesIO(z_resp.content)) as zf:
            names = sorted(zf.namelist())
            assert names == ["demo_folder/a.txt", "demo_folder/sub/b.txt"]
            assert zf.read("demo_folder/a.txt") == b"hello "
            assert zf.read("demo_folder/sub/b.txt") == b"world!"


def test_share_server_isolation_opengraph_and_expiry(tmp_path: Path) -> None:
    settings = replace(
        _make_settings(tmp_path),
        public_share_base_url="https://share.example.com",
        discord_embed_max_mb=0.001,  # ~1 KB ceiling to test video embed cap cleanly
    )
    db = Database(settings.db_path, crypto=CryptoManager(settings.app_encryption_key))
    settings.hosted_media_dir.mkdir(parents=True, exist_ok=True)

    # Create 1 private image, 1 public image, 1 small public video, 1 large public video, 1 expired public file
    png = _make_png_bytes(64, 48)
    for sid, fname, mime, data, pub, exp in [
        ("priv0001", "secret.png", "image/png", png, False, None),
        ("pubimg01", "photography.png", "image/png", png, True, None),
        ("smallvid", "clip.mp4", "video/mp4", b"0" * 500, True, None),
        ("largevid", "movie.mp4", "video/mp4", b"0" * 5000, True, None),
        (
            "exp00001",
            "old.png",
            "image/png",
            png,
            True,
            (datetime.now(timezone.utc) - timedelta(hours=1)).isoformat(),
        ),
    ]:
        d = settings.hosted_media_dir / sid
        d.mkdir(parents=True, exist_ok=True)
        (d / fname).write_bytes(data)
        db.init_schema()
        db.create_hosted_media(
            short_id=sid,
            original_filename=fname,
            storage_relpath=f"{sid}/{fname}",
            mime_type=mime,
            size_bytes=len(data),
            width=64 if mime == "image/png" else 1280,
            height=48 if mime == "image/png" else 720,
            is_public=pub,
            expires_at=exp,
        )

    share_app = create_share_app(settings=settings, db=db)
    route_paths: set[str] = set()
    for r in share_app.routes:
        if hasattr(r, "path"):
            route_paths.add(r.path)
        if hasattr(r, "original_router"):
            route_paths.update(sub.path for sub in r.original_router.routes if hasattr(sub, "path"))
    assert route_paths == {"/m/{short_id}", "/m/{short_id}/raw", "/m/{short_id}/raw.{ext}", "/m/{short_id}/thumb", "/m/{short_id}/download", "/m/{short_id}/{filename}"}

    with TestClient(share_app) as sclient:
        # Private & expired return 404 on share_server
        assert sclient.get("/m/priv0001").status_code == 404
        assert sclient.get("/m/priv0001/raw").status_code == 404
        assert sclient.get("/m/exp00001").status_code == 404
        assert sclient.get("/api/sets").status_code == 404

        # Public image OpenGraph tags
        r_img = sclient.get("/m/pubimg01")
        assert r_img.status_code == 200
        assert 'property="og:image" content="https://share.example.com/m/pubimg01/raw"' in r_img.text
        assert 'property="og:image:width" content="64"' in r_img.text

        # Small public video includes og:video + og:video:url + twitter:player:stream
        r_sv = sclient.get("/m/smallvid")
        assert r_sv.status_code == 200
        assert 'property="og:video" content="https://share.example.com/m/smallvid/raw.mp4"' in r_sv.text
        assert 'property="og:video:url" content="https://share.example.com/m/smallvid/raw.mp4"' in r_sv.text
        assert 'name="twitter:card" content="player"' in r_sv.text
        assert 'name="twitter:player:stream" content="https://share.example.com/m/smallvid/raw.mp4"' in r_sv.text

        # Large public video omits og:video
        r_lv = sclient.get("/m/largevid")
        assert r_lv.status_code == 200
        assert 'property="og:video"' not in r_lv.text
        assert "inline embed limit" in r_lv.text

        # Public HEAD & Range streaming works (both /raw and /raw.mp4)
        assert sclient.head("/m/smallvid").status_code == 200
        h_raw = sclient.head("/m/smallvid/raw.mp4")
        assert h_raw.status_code == 200
        assert h_raw.headers["content-length"] == "500"
        r_raw = sclient.get("/m/smallvid/raw.mp4", headers={"Range": "bytes=0-99"})
        assert r_raw.status_code == 206
        assert len(r_raw.content) == 100

    # Expiry cleanup removes expired item from DB and disk
    removed = purge_expired_hosted_media(settings, db)
    assert removed == 1
    assert db.get_hosted_media("exp00001") is None
    assert not (settings.hosted_media_dir / "exp00001").exists()


def test_promote_hosted_media_to_telegram_keep_and_delete(tmp_path: Path) -> None:
    settings = _make_settings(tmp_path)
    db = Database(settings.db_path, crypto=CryptoManager(settings.app_encryption_key))
    tg_mgr = _FakeTgManager(settings.staging_dir)
    app = create_app(settings=settings, db=db, tg_manager=tg_mgr, start_worker=True)
    png = _make_png_bytes(16, 16)

    with TestClient(app) as client:
        # Helper to upload via chunked endpoint
        def upload_one(fname: str) -> str:
            u = client.post("/api/uploads/init", json={"upload_mode": "host", "total_bytes": len(png), "file_count": 1}).json()["upload_id"]
            client.put(f"/api/uploads/{u}/chunk", params={"relpath": fname, "offset": 0}, content=png)
            return client.post(f"/api/uploads/{u}/complete").json()["item"]["short_id"]

        sid_keep = upload_one("keep_me.png")
        sid_del = upload_one("delete_me.png")

        # 1. Promote & keep local copy
        arch1 = client.post(
            f"/api/hosted/{sid_keep}/archive",
            json={
                "destination": "telegram",
                "creator_name": "SampleUploader",
                "all_tags": "#photography",
                "caption": "Keep local copy test",
                "delete_local_after": False,
            },
        )
        assert arch1.status_code == 200
        jid1 = arch1.json()["job"]["id"]
        for _ in range(30):
            jobs = client.get("/api/jobs").json()["jobs"]
            j = next(x for x in jobs if x["id"] == jid1)
            if j["status"] in {"completed", "failed"}:
                break
            time.sleep(0.1)
        assert j["status"] == "completed", j.get("error_text")

        kept_item = db.get_hosted_media(sid_keep)
        assert kept_item is not None
        assert kept_item["archived_batch_num"] == 1
        assert kept_item["telegram_web_link"] == "https://t.me/c/1000000007/501"
        assert (settings.hosted_media_dir / sid_keep / "keep_me.png").exists()

        # 2. Promote & auto-delete local copy
        arch2 = client.post(
            f"/api/hosted/{sid_del}/archive",
            json={
                "destination": "telegram",
                "creator_name": "CleanupDemo",
                "all_tags": "#upload",
                "caption": "Delete local copy test",
                "delete_local_after": True,
            },
        )
        jid2 = arch2.json()["job"]["id"]
        for _ in range(30):
            jobs = client.get("/api/jobs").json()["jobs"]
            j2 = next(x for x in jobs if x["id"] == jid2)
            if j2["status"] in {"completed", "failed"}:
                break
            time.sleep(0.1)
        assert j2["status"] == "completed", j2.get("error_text")
        assert db.get_hosted_media(sid_del) is None
        assert not (settings.hosted_media_dir / sid_del).exists()

        # Verify both archived sets are searchable via FTS5 under source_site='upload'
        res = client.get("/api/sets", params={"source_site": "upload"}).json()
        assert res["total"] == 2
        assert settings.index_csv_path.exists()


def test_video_thumbnail_extraction_and_og_image(tmp_path: Path) -> None:
    import subprocess
    from app.media_host import find_ffmpeg_exe

    ffmpeg = find_ffmpeg_exe()
    assert ffmpeg is not None, "ffmpeg must be installed on host"

    sample_mp4 = tmp_path / "sample.mp4"
    res = subprocess.run(
        [
            ffmpeg,
            "-y",
            "-f",
            "lavfi",
            "-i",
            "color=c=blue:s=160x120:d=1.5",
            "-c:v",
            "libx264",
            "-pix_fmt",
            "yuv420p",
            str(sample_mp4),
        ],
        capture_output=True,
        check=False,
    )
    assert res.returncode == 0, res.stderr.decode("utf-8", errors="replace")
    mp4_bytes = sample_mp4.read_bytes()

    settings = replace(_make_settings(tmp_path), public_share_base_url="https://share.example.test")
    db = Database(settings.db_path, crypto=CryptoManager(settings.app_encryption_key))
    app = create_app(settings=settings, db=db, tg_manager=_FakeTgManager(settings.staging_dir), start_worker=False)
    share_app = create_share_app(settings=settings, db=db)

    with TestClient(app) as client, TestClient(share_app) as sclient:
        u = client.post(
            "/api/uploads/init",
            json={"upload_mode": "host", "total_bytes": len(mp4_bytes), "file_count": 1, "is_public": True},
        ).json()["upload_id"]
        client.put(f"/api/uploads/{u}/chunk", params={"relpath": "clip.mp4", "offset": 0}, content=mp4_bytes)
        comp = client.post(f"/api/uploads/{u}/complete").json()
        sid = comp["item"]["short_id"]
        assert comp["item"]["width"] == 160
        assert comp["item"]["height"] == 120

        page = sclient.get(f"/m/{sid}")
        assert page.status_code == 200
        assert f'property="og:video" content="https://share.example.test/m/{sid}/raw.mp4"' in page.text
        assert f'property="og:video:url" content="https://share.example.test/m/{sid}/raw.mp4"' in page.text
        assert f'name="twitter:player:stream" content="https://share.example.test/m/{sid}/raw.mp4"' in page.text
        assert f'property="og:image" content="https://share.example.test/m/{sid}/thumb"' in page.text
        assert 'property="og:image:width" content="160"' in page.text
        assert 'property="og:image:height" content="120"' in page.text

        # Remove cached thumb and verify lazy on-demand extraction on /thumb + HEAD
        (settings.hosted_media_dir / sid / "thumb.jpg").unlink()
        assert sclient.head(f"/m/{sid}/thumb").status_code == 200
        thumb = sclient.get(f"/m/{sid}/thumb")
        assert thumb.status_code == 200
        assert thumb.headers["content-type"] == "image/jpeg"
        assert thumb.content[:2] == b"\xff\xd8"  # JPEG SOI marker
