"""Tests for cookies parsing, BaseSiteProvider registry, custom sites, and provider parsers."""

from __future__ import annotations

import json
import time
from pathlib import Path

from fastapi.testclient import TestClient

from app.cookies import parse_cookies, temporary_netscape_cookie_file
from app.crypto import CryptoManager
from app.db import Database
from app.providers.reddit import normalize_reddit_target
from app.providers.registry import ProviderRegistry
from app.providers.telegram import parse_catalog_post
from app.providers.twitter import normalize_twitter_target
from app.server import create_app
from tests.test_db_migration import _make_settings


def test_netscape_and_json_cookie_parsing() -> None:
    future_ts = int(time.time()) + 86400
    past_ts = int(time.time()) - 86400

    netscape = (
        "# Netscape HTTP Cookie File\n"
        f"#HttpOnly_.x.com\tTRUE\t/\tTRUE\t{future_ts}\tauth_token\tabc123\n"
        f".x.com\tTRUE\t/\tTRUE\t{future_ts}\tct0\tdef456\n"
        f".x.com\tTRUE\t/\tTRUE\t{past_ts}\told_cookie\texpired\n"
    )
    res = parse_cookies(netscape)
    assert res.format == "netscape"
    assert len(res.entries) == 3
    assert res.valid_count == 2
    assert res.expired_count == 1
    assert res.valid is True

    meta = res.to_metadata(required_names={"auth_token", "ct0"})
    assert meta["valid"] is True
    assert meta["missing_names"] == []

    # JSON cookies array
    json_cookies = json.dumps([
        {"domain": ".reddit.com", "name": "reddit_session", "value": "xyz", "expirationDate": future_ts}
    ])
    res_j = parse_cookies(json_cookies)
    assert res_j.format == "json"
    assert res_j.valid is True
    with temporary_netscape_cookie_file(json_cookies) as p:
        assert p is not None and p.exists()
        txt = p.read_text(encoding="utf-8")
        assert "reddit_session\txyz" in txt
    assert not p.exists()


def test_provider_registry_and_custom_site_api(tmp_path: Path) -> None:
    settings = _make_settings(tmp_path)
    db = Database(settings.db_path, crypto=CryptoManager(settings.app_encryption_key))
    app = create_app(settings=settings, db=db, start_worker=False)

    with TestClient(app) as client:
        r = client.get("/api/providers")
        assert r.status_code == 200
        keys = [p["site_key"] for p in r.json()["providers"]]
        assert keys == [
            "telegram",
            "twitter",
            "reddit",
            "mega",
            "mediafire",
        ]

        # Create a custom site tab
        cr = client.post(
            "/api/providers/custom",
            json={
                "display_name": "gallery",
                "base_url": "https://gallery.example",
                "default_engine": "gallery-dl",
                "request_delay_sec": 2.0,
                "default_destination": "local",
            },
        )
        assert cr.status_code == 200
        custom_key = cr.json()["provider"]["site_key"]
        assert custom_key == "custom_gallery"

        # Verify custom site persists in /api/providers
        r2 = client.get("/api/providers")
        assert custom_key in [p["site_key"] for p in r2.json()["providers"]]

        # Save Twitter Netscape cookies missing ct0 -> reports missing_names
        future_ts = int(time.time()) + 3600
        bad_tw = f".x.com\tTRUE\t/\tTRUE\t{future_ts}\tauth_token\ttok1\n"
        put1 = client.put("/api/providers/twitter/credentials", json={"cookies_raw": bad_tw})
        assert put1.status_code == 200
        assert put1.json()["auth_status"]["valid"] is False
        assert put1.json()["auth_status"]["cookie_meta"]["missing_names"] == ["ct0"]

        # Save valid Twitter Netscape cookies + masked password
        good_tw = bad_tw + f".x.com\tTRUE\t/\tTRUE\t{future_ts}\tct0\tct0val\n"
        put2 = client.put(
            "/api/providers/twitter/credentials",
            json={"cookies_raw": good_tw, "credentials": {"username": "art", "password": "pw"}},
        )
        assert put2.status_code == 200
        assert put2.json()["auth_status"]["valid"] is True
        assert put2.json()["credentials"]["fields"]["password"] == "••••••••"

        # Delete custom site
        dr = client.delete(f"/api/providers/custom/{custom_key}")
        assert dr.status_code == 200


def test_site_parsers_and_url_normalizers(tmp_path: Path) -> None:
    assert normalize_twitter_target("@exampleartist") == "https://x.com/exampleartist/media"
    assert normalize_reddit_target("r/photography", "top", "month") == (
        "https://www.reddit.com/r/photography/top.json?t=month",
        "photography",
    )
    cat = parse_catalog_post("#archive #Z\n36 photos and 8 videos\nCode: refcodeDEMO123")
    assert cat["creator_name"] == "#Z"
    assert "#archive #Z" == cat["all_tags"]


def test_catalog_enrichment_updates_db_and_fts(tmp_path: Path) -> None:
    db = Database(tmp_path / "test.db", crypto=CryptoManager("k"))
    db.init_schema()
    with db.connect() as conn:
        b1 = db.get_or_create_batch(conn, 1, "backup_0001")
        conn.execute(
            """
            INSERT INTO archive_sets(
                batch_id, source_site, source_channel_id, post_date,
                first_msg_id, last_msg_id, file_count, folder_name,
                caption, refcode_code, set_group_key, created_at
            ) VALUES (?, 'telegram', -100, '2026-09-08', 1, 5, 5,
                      '2026-09-08_refcodeXYZ_id1', 'Code: refcodeXYZ', 'refcodeXYZ', 'refcode:refcodexyz', '2026-09-08')
            """,
            (b1,),
        )

    updated = db.apply_catalog_enrichment(
        {"refcodexyz": {"creator_name": "#NewStudio", "all_tags": "#archive #NewStudio", "catalog_caption": "#archive #NewStudio | refcodeXYZ"}}
    )
    assert updated == 1
    res = db.search_sets(query="NewStudio")
    assert res["total"] == 1
    assert res["items"][0]["creator_name"] == "#NewStudio"
