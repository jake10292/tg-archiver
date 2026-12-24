"""Tests for MediaFire API 1.5 lookup, curl_cffi TLS impersonation, Range resume, proxy wiring, and block errors."""

from __future__ import annotations

import asyncio
import base64
import dataclasses
import os
from pathlib import Path
from typing import Any

import httpx
import pytest

import app.providers.mediafire as mediafire_mod
from app.config import load_settings
from app.crypto import CryptoManager
from app.db import Database
from app.providers.base import JobContext
from app.providers.mediafire import (
    MediaFireBlockedError,
    MediaFireCurlSession,
    MediaFireError,
    MediaFireProvider,
    create_mediafire_session,
    download_mediafire_urls_to_dir,
    extract_mediafire_quick_key,
    fetch_mediafire_file_info,
    resolve_mediafire_file,
)
from app.telegram_client import TelegramSessionManager


def _make_settings(tmp_path: Path, **overrides: Any) -> Any:
    base = dataclasses.replace(
        load_settings(tmp_path / "none.env"),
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
        zip_password="pw",
        app_encryption_key="test-master-secret",
        discord_webhook_url="",
        disk_guard_min_free_gb=0.01,
        dashboard_user="",
        dashboard_password_hash="",
        session_secret="",
    )
    if overrides:
        return dataclasses.replace(base, **overrides)
    return base


@pytest.mark.asyncio
async def test_mediafire_api_1_5_metadata_and_quickkey_errors() -> None:
    assert extract_mediafire_quick_key("https://www.mediafire.com/file/demo12345678901/file") == "demo12345678901"
    assert extract_mediafire_quick_key("https://www.mediafire.com/download/abcd1234efgh") == "abcd1234efgh"
    assert extract_mediafire_quick_key("https://www.mediafire.com/folder/fld1234/set") == ""

    def handler(request: httpx.Request) -> httpx.Response:
        qk = request.url.params.get("quick_key")
        if qk == "demo12345678901":
            return httpx.Response(
                200,
                json={
                    "response": {
                        "result": "Success",
                        "file_info": {
                            "quickkey": "demo12345678901",
                            "filename": "[Demo] Test Set #01.rar",
                            "size": "1234567",
                            "password_protected": "no",
                            "ready": "yes",
                        },
                    }
                },
            )
        return httpx.Response(
            200,
            json={
                "response": {
                    "result": "Error",
                    "error": 110,
                    "message": "Unknown or Invalid QuickKey",
                }
            },
        )

    async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as c:
        info = await fetch_mediafire_file_info("demo12345678901", client=c)
        assert info is not None
        assert info["filename"] == "[Demo] Test Set #01.rar"
        assert info["size_bytes"] == 1234567
        assert info["password_protected"] is False

        with pytest.raises(MediaFireError, match="unavailable or deleted"):
            await fetch_mediafire_file_info("deadkey999", client=c)


@pytest.mark.asyncio
async def test_mediafire_curl_cffi_session_direct_and_scrambled_links_and_proxy_wiring(
    tmp_path: Path,
) -> None:
    # 1. Verify curl_cffi session configuration + scoped MEDIAFIRE_PROXY_URL isolation
    cfg = _make_settings(tmp_path, mediafire_proxy_url="socks5://127.0.0.1:40000")
    before_proxy_env = os.environ.get("ALL_PROXY")
    sess = create_mediafire_session(cfg)
    assert isinstance(sess, MediaFireCurlSession)
    assert sess.proxy_url == "socks5://127.0.0.1:40000"
    assert os.environ.get("ALL_PROXY") == before_proxy_env
    async with sess:
        assert sess._session is not None

    # 2. Verify all HTML direct link selectors: href, data-scrambled-url, and script URL fallback
    direct_a = "https://download1338.mediafire.com/tokA/real_a.png"
    scrambled_b = base64.b64encode(b"https://download2288.mediafire.com/tokB/real_b.png").decode()
    script_c = "https://download999.mediafire.com/tokC/real_c.png"

    def handler(request: httpx.Request) -> httpx.Response:
        u = str(request.url)
        if "get_info.php" in u:
            qk = request.url.params.get("quick_key")
            return httpx.Response(
                200,
                json={
                    "response": {
                        "result": "Success",
                        "file_info": {"quickkey": qk, "filename": f"{qk}.png", "size": "42", "password_protected": "no"},
                    }
                },
            )
        if "/file/keyA/" in u:
            return httpx.Response(200, text=f'<a id="downloadButton" href="{direct_a}">Download</a>')
        if "/file/keyB/" in u:
            return httpx.Response(200, text=f'<a id="downloadButton" href="#" data-scrambled-url="{scrambled_b}">DL</a>')
        if "/file/keyC/" in u:
            return httpx.Response(200, text=f'<script>window.mfUrl = "{script_c}";</script>')
        return httpx.Response(404, text="not found")

    async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as c:
        u1, n1, s1 = await resolve_mediafire_file("https://www.mediafire.com/file/keyA/file", client=c)
        assert (u1, n1, s1) == (direct_a, "keyA.png", 42)
        u2, n2, _ = await resolve_mediafire_file("https://www.mediafire.com/file/keyB/file", client=c)
        assert (u2, n2) == ("https://download2288.mediafire.com/tokB/real_b.png", "keyB.png")
        u3, n3, _ = await resolve_mediafire_file("https://www.mediafire.com/file/keyC/file", client=c)
        assert (u3, n3) == (script_c, "keyC.png")


@pytest.mark.asyncio
async def test_mediafire_cloudflare_vs_captcha_vs_deleted_error_classification() -> None:
    turnstile_calls = 0

    def handler(request: httpx.Request) -> httpx.Response:
        nonlocal turnstile_calls
        u = str(request.url)
        if "get_info.php" in u:
            return httpx.Response(404, text="skip")
        if "cf403" in u:
            return httpx.Response(
                403,
                headers={"cf-mitigated": "challenge", "server": "cloudflare"},
                text="<!DOCTYPE html><html><head><title>Just a moment...</title></head></html>",
            )
        if "turnstile" in u:
            turnstile_calls += 1
            return httpx.Response(
                200,
                text='<div class="cf-turnstile" data-sitekey="0xabc"></div>',
            )
        if "deleted" in u:
            return httpx.Response(200, text="<html><body>Invalid or Deleted File.</body></html>")
        return httpx.Response(404, text="missing")

    async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as c:
        with pytest.raises(MediaFireBlockedError, match="Cloudflare HTTP 403 challenge"):
            await resolve_mediafire_file(
                "https://www.mediafire.com/file/cf403key111/file",
                client=c,
                enable_playwright_fallback=False,
                retry_backoff_base=0.01,
            )

        with pytest.raises(MediaFireBlockedError, match="interactive Turnstile/CAPTCHA"):
            await resolve_mediafire_file(
                "https://www.mediafire.com/file/turnstile111/file",
                client=c,
                enable_playwright_fallback=False,
                retry_backoff_base=0.01,
            )
        # Interactive CAPTCHA fails immediately without retrying
        assert turnstile_calls == 1

        with pytest.raises(MediaFireError, match="expired or deleted"):
            await resolve_mediafire_file(
                "https://www.mediafire.com/file/deleted1111/file",
                client=c,
                enable_playwright_fallback=False,
            )


@pytest.mark.asyncio
async def test_mediafire_range_resume_and_multifile_jitter(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    cfg = _make_settings(tmp_path)
    full_part1 = b"PART1-" * 20  # 120 bytes
    full_part2 = b"PART2-" * 15  # 90 bytes
    split_pt = 48
    stream_calls_p1 = 0
    range_headers_seen: list[str] = []

    async def _fast_handler(request: httpx.Request) -> httpx.Response:
        nonlocal stream_calls_p1
        u = str(request.url)
        if "get_info.php" in u:
            qk = request.url.params.get("quick_key")
            sz = len(full_part1) if qk == "qkpart1key1" else len(full_part2)
            fn = "album.part1.bin" if qk == "qkpart1key1" else "album.part2.bin"
            return httpx.Response(
                200,
                json={"response": {"result": "Success", "file_info": {"quickkey": qk, "filename": fn, "size": str(sz), "password_protected": "no"}}},
            )
        if "/file/qkpart1key1/" in u:
            return httpx.Response(200, text='<a id="downloadButton" href="https://download10.mediafire.com/p1/album.part1.bin">DL</a>')
        if "/file/qkpart2key2/" in u:
            return httpx.Response(200, text='<a id="downloadButton" href="https://download10.mediafire.com/p2/album.part2.bin">DL</a>')
        if "download10.mediafire.com/p1/" in u:
            stream_calls_p1 += 1
            rng = request.headers.get("Range") or ""
            if rng:
                range_headers_seen.append(rng)
            if stream_calls_p1 == 1:
                # Truncated stream returning fewer bytes than Content-Length / API size
                return httpx.Response(
                    200,
                    content=full_part1[:split_pt],
                    headers={"content-type": "application/octet-stream", "content-length": str(len(full_part1))},
                )
            start = int(rng.replace("bytes=", "").rstrip("-")) if rng.startswith("bytes=") else 0
            chunk = full_part1[start:]
            return httpx.Response(
                206,
                content=chunk,
                headers={
                    "content-type": "application/octet-stream",
                    "content-length": str(len(chunk)),
                    "content-range": f"bytes {start}-{len(full_part1) - 1}/{len(full_part1)}",
                },
            )
        if "download10.mediafire.com/p2/" in u:
            return httpx.Response(
                200,
                content=full_part2,
                headers={"content-type": "application/octet-stream", "content-length": str(len(full_part2))},
            )
        return httpx.Response(404, text="not found")

    sleep_delays: list[float] = []
    orig_sleep = asyncio.sleep

    async def _tracking_sleep(sec: float) -> None:
        sleep_delays.append(float(sec))
        await orig_sleep(0)

    monkeypatch.setattr(mediafire_mod.asyncio, "sleep", _tracking_sleep)

    dest = tmp_path / "mf_dl"
    async with httpx.AsyncClient(transport=httpx.MockTransport(_fast_handler)) as c:
        paths, title = await download_mediafire_urls_to_dir(
            [
                "https://www.mediafire.com/file/qkpart1key1/file",
                "https://www.mediafire.com/file/qkpart2key2/file",
            ],
            dest_dir=dest,
            settings=cfg,
            client=c,
            resolve_delay_range=(1.5, 3.5),
        )

    assert len(paths) == 2
    assert (dest / "album.part1.bin").read_bytes() == full_part1
    assert (dest / "album.part2.bin").read_bytes() == full_part2
    assert any(r == f"bytes={split_pt}-" for r in range_headers_seen)
    assert any(1.5 <= d <= 3.5 for d in sleep_delays), f"Expected jitter in 1.5..3.5, got {sleep_delays}"


@pytest.mark.asyncio
async def test_mediafire_canonical_file_url_double_encoded_unicode_action_check_and_latin1_safety(
    tmp_path: Path,
) -> None:
    """Verify canonical `/file/<key>/file`, `?action=check` stripping, Unicode disk names, and latin-1 header safety."""
    from app.providers.base import stream_http_download
    from app.providers.mediafire import canonicalize_mediafire_file_url, extract_mediafire_inputs, parse_mediafire_url

    double_url = "https://www.mediafire.com/file/samplekey000001/Author%2540%25F0%259F%258C%25B2.part1.rar/file?action=check"
    raw_unicode_url = "https://www.mediafire.com/file/qkunic99999/Author@🌲🌲.zip/file?action=check"
    folder_check_url = "https://www.mediafire.com/folder/fld777/PackName?action=check"
    legacy_check_url = "https://www.mediafire.com/?legacyqk9999&action=check"

    extracted = extract_mediafire_inputs(f"{double_url}\n{raw_unicode_url}\n{folder_check_url}\n{legacy_check_url}")
    assert len(extracted) == 4
    assert all("action=check" not in u for u in extracted)

    t_double = parse_mediafire_url(double_url)
    assert t_double.normalized_url == "https://www.mediafire.com/file/samplekey000001/file"
    assert t_double.slug == "Author@🌲.part1.rar"

    t_uni = parse_mediafire_url(raw_unicode_url)
    assert t_uni.normalized_url == "https://www.mediafire.com/file/qkunic99999/file"
    assert t_uni.slug == "Author@🌲🌲.zip"

    t_leg = parse_mediafire_url(legacy_check_url)
    assert t_leg.kind == "file" and t_leg.key == "legacyqk9999"
    assert t_leg.normalized_url == "https://www.mediafire.com/file/legacyqk9999/file"
    assert canonicalize_mediafire_file_url(raw_unicode_url) == "https://www.mediafire.com/file/qkunic99999/file"

    # Folder-expanded double-encoded non-ASCII link must request ONLY canonical ASCII URL & Referer
    cfg = _make_settings(tmp_path)
    requested_urls: list[str] = []
    seen_referers: list[str] = []
    payload = b"RAR5_BYTES"

    def handler(request: httpx.Request) -> httpx.Response:
        u = str(request.url)
        requested_urls.append(u)
        if "Referer" in request.headers:
            seen_referers.append(request.headers["Referer"])
        if "folder/get_info.php" in u:
            return httpx.Response(200, json={"response": {"result": "Success", "folder_info": {"name": "Author@🌲 Gallery"}}})
        if "folder/get_content.php" in u:
            ct = request.url.params.get("content_type")
            if ct == "files":
                return httpx.Response(
                    200,
                    json={
                        "response": {
                            "result": "Success",
                            "folder_content": {
                                "more_chunks": "no",
                                "files": [
                                    {
                                        "quickkey": "samplekey000001",
                                        "filename": "Author%40%F0%9F%8C%B2.rar",
                                        "size": str(len(payload)),
                                        "password_protected": "no",
                                        "links": {
                                            "normal_download": "https://www.mediafire.com/file/samplekey000001/Author%2540%25F0%259F%258C%25B2.rar/file"
                                        },
                                    }
                                ],
                            },
                        }
                    },
                )
            return httpx.Response(200, json={"response": {"result": "Success", "folder_content": {"more_chunks": "no", "folders": []}}})
        if "file/get_info.php" in u:
            return httpx.Response(404)
        if u == "https://www.mediafire.com/file/samplekey000001/file":
            return httpx.Response(200, text='<a id="downloadButton" href="https://download19.mediafire.com/tok/Author_Archive.rar">DL</a>')
        if u == "https://download19.mediafire.com/tok/Author_Archive.rar":
            return httpx.Response(200, content=payload, headers={"content-type": "application/octet-stream", "content-length": str(len(payload))})
        return httpx.Response(404, text=f"unexpected url: {u}")

    dest = tmp_path / "canon_dl"
    async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as c:
        paths, title = await download_mediafire_urls_to_dir(
            [folder_check_url],
            dest_dir=dest,
            settings=cfg,
            client=c,
            resolve_delay_range=(0.0, 0.0),
        )

    assert len(paths) == 1
    assert paths[0].name == "Author@🌲.rar"
    assert paths[0].read_bytes() == payload
    assert title == "Author@🌲 Gallery"
    assert any(u == "https://www.mediafire.com/file/samplekey000001/file" for u in requested_urls)
    assert not any("%25" in u or "🌲" in u for u in requested_urls)
    for ref in seen_referers:
        ref.encode("latin-1")
        assert "%25" not in ref

    # Direct test of stream_http_download: raw Unicode Referer encodes cleanly; UnicodeEncodeError never triggers url_refresher
    captured_headers: dict[str, str] = {}

    def ok_handler(request: httpx.Request) -> httpx.Response:
        captured_headers.update(dict(request.headers))
        return httpx.Response(200, content=b"OK_DATA", headers={"content-type": "application/octet-stream"})

    async with httpx.AsyncClient(transport=httpx.MockTransport(ok_handler)) as c:
        n = await stream_http_download(
            c,
            "https://download.example.com/file.bin",
            tmp_path / "safe_header.bin",
            headers={"Referer": "https://www.mediafire.com/file/qk/Author@🌲🌲/file"},
            settings=cfg,
        )
    assert n == 7
    captured_headers["referer"].encode("latin-1")
    assert "%F0%9F%8C%B2" in captured_headers["referer"]

    refresher_called = 0

    async def _bomb_refresher() -> str:
        nonlocal refresher_called
        refresher_called += 1
        return "https://download.example.com/refreshed"

    class _UnicodeBoomClient:
        def stream(self, *_a: Any, **_kw: Any) -> Any:
            raise UnicodeEncodeError("latin-1", "🌲", 0, 1, "ordinal not in range(256)")

    with pytest.raises(UnicodeEncodeError):
        await stream_http_download(
            _UnicodeBoomClient(),
            "https://download.example.com/file.bin",
            tmp_path / "never.bin",
            settings=cfg,
            url_refresher=_bomb_refresher,
            max_attempts=3,
        )
    assert refresher_called == 0
