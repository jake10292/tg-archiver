"""Tests for ouo.io/ouo.press resolver, MediaFire provider, password-aware unpacker, and non-TG thumbnails."""

from __future__ import annotations

import base64
import dataclasses
import json
import subprocess
import zipfile
from pathlib import Path
from typing import Any
from unittest.mock import patch

import httpx
import pytest
from PIL import Image

from app.archiver_core import StagedBundle, find_7zip_exe, find_unrar_exe, save_local_bundles, unpack_archives_in_dir_async
from app.config import Settings, load_settings
from app.crypto import CryptoManager
from app.db import Database
from app.providers.base import JobContext, launch_playwright_browser
from app.providers.mediafire import (
    MediaFireError,
    MediaFireProvider,
    extract_mediafire_inputs,
    parse_mediafire_url,
    resolve_mediafire_file,
)
from app.providers.ouo import OuoCaptchaError, OuoError, is_ouo_url, normalize_ouo_url, resolve_ouo_link
from app.telegram_client import TelegramSessionManager


def _make_settings(tmp_path: Path) -> Settings:
    return dataclasses.replace(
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
        disk_guard_min_free_gb=0.01,
        dashboard_user="",
        dashboard_password_hash="",
        session_secret="",
    )


def _write_test_png(path: Path, color: tuple[int, int, int] = (220, 80, 120)) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    Image.new("RGB", (64, 96), color=color).save(path, format="PNG")


@pytest.mark.asyncio
async def test_ouo_http_fast_path_and_blocks() -> None:
    assert is_ouo_url("https://ouo.io/AbCd12")
    assert is_ouo_url("http://www.ouo.press/go/XyZ99")
    assert normalize_ouo_url("http://www.ouo.press/go/XyZ99") == "https://ouo.press/XyZ99"

    calls: list[tuple[str, str]] = []

    def handler(request: httpx.Request) -> httpx.Response:
        calls.append((request.method, str(request.url)))
        url = str(request.url)
        if request.method == "GET" and url == "https://ouo.io/abc123":
            return httpx.Response(302, headers={"Location": "https://ouo.press/abc123"})
        if request.method == "GET" and url == "https://ouo.press/abc123":
            html = '<form method="POST" action="https://ouo.press/go/abc123"><input type="hidden" name="_token" value="tok1"/></form>'
            return httpx.Response(200, text=html)
        if request.method == "POST" and url == "https://ouo.press/go/abc123":
            assert request.headers.get("origin") == "https://ouo.press"
            assert "_token=tok1" in request.content.decode()
            html2 = '<form method="POST" action="https://ouo.press/xreallcygo/abc123"><input type="hidden" name="_token" value="tok2"/></form>'
            return httpx.Response(200, text=html2)
        if request.method == "POST" and url == "https://ouo.press/xreallcygo/abc123":
            assert request.headers.get("origin") == "https://ouo.press"
            return httpx.Response(
                302,
                headers={"Location": "https://www.mediafire.com/file/mfkey999/SampleSet.rar/file"},
            )
        return httpx.Response(404, text="Not found")

    async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as client:
        dest = await resolve_ouo_link(
            "https://ouo.io/abc123",
            step_delay_sec=0.0,
            browser_fallback=False,
            client=client,
        )
    assert dest == "https://www.mediafire.com/file/mfkey999/SampleSet.rar/file"
    assert calls == [
        ("GET", "https://ouo.io/abc123"),
        ("GET", "https://ouo.press/abc123"),
        ("POST", "https://ouo.press/go/abc123"),
        ("POST", "https://ouo.press/xreallcygo/abc123"),
    ]


@pytest.mark.asyncio
async def test_ouo_playwright_fallback_and_captcha_error() -> None:
    # Non-gated JS-only page missing static form triggers Playwright fallback cleanly with reason
    def js_only_handler(request: httpx.Request) -> httpx.Response:
        return httpx.Response(200, text="<html><body><div id='js-timer'>Loading</div></body></html>")

    async with httpx.AsyncClient(transport=httpx.MockTransport(js_only_handler)) as client:
        with patch(
            "app.providers.ouo._resolve_ouo_playwright",
            return_value="https://www.mediafire.com/file/qk111/photo.zip/file",
        ) as pw_mock:
            out = await resolve_ouo_link(
                "https://ouo.press/pwfallback",
                browser_fallback=True,
                client=client,
            )
    assert out == "https://www.mediafire.com/file/qk111/photo.zip/file"
    assert pw_mock.await_count == 1
    assert "missing" in pw_mock.call_args.kwargs.get("reason", "").lower()

    # Cloudflare cf-mitigated challenge and Turnstile interactive CAPTCHA raise OuoCaptchaError immediately
    def cf_challenge_handler(request: httpx.Request) -> httpx.Response:
        return httpx.Response(
            403,
            headers={"cf-mitigated": "challenge"},
            text="<html><title>Just a moment...</title><script src='/cdn-cgi/challenge-platform/h/b'></script></html>",
        )

    logs_cf: list[str] = []

    async def cap_cf_log(m: str) -> None:
        logs_cf.append(m)

    async with httpx.AsyncClient(transport=httpx.MockTransport(cf_challenge_handler)) as client:
        with pytest.raises(OuoCaptchaError, match="cf-mitigated"):
            await resolve_ouo_link(
                "https://ouo.io/demo001",
                browser_fallback=True,
                client=client,
                log_cb=cap_cf_log,
            )
    assert any("cf-mitigated" in ln for ln in logs_cf)

    def turnstile_handler(request: httpx.Request) -> httpx.Response:
        return httpx.Response(200, text='<div class="cf-turnstile" data-sitekey="abc"></div>')

    async with httpx.AsyncClient(transport=httpx.MockTransport(turnstile_handler)) as client:
        with pytest.raises(OuoCaptchaError):
            await resolve_ouo_link("https://ouo.io/blocked", browser_fallback=True, client=client)

    # 404 dead link raises OuoError
    def dead_handler(request: httpx.Request) -> httpx.Response:
        return httpx.Response(404, text="This link does not exist")

    async with httpx.AsyncClient(transport=httpx.MockTransport(dead_handler)) as client:
        with pytest.raises(OuoError):
            await resolve_ouo_link("https://ouo.io/missing", browser_fallback=False, client=client)


@pytest.mark.asyncio
async def test_ouo_popup_isolation_and_browser_engine_fallback() -> None:
    import asyncio as _asyncio
    from unittest.mock import AsyncMock, MagicMock
    from app.providers.ouo import _resolve_ouo_playwright

    # 1. launch_playwright_browser falls back cleanly to Firefox if Chromium crashes on launch
    fake_ff_browser = MagicMock()
    fake_ff_browser.is_connected.return_value = True
    fake_pw = MagicMock()
    fake_pw.chromium.launch = AsyncMock(side_effect=RuntimeError("Chromium crashed on launch"))
    fake_pw.firefox.launch = AsyncMock(return_value=fake_ff_browser)

    browser_obj, engine_name = await launch_playwright_browser(fake_pw)
    assert browser_obj is fake_ff_browser
    assert engine_name == "playwright-firefox"

    # 2. Popup listener only closes popup pages (`new_page is not main_page`), never main_page
    events: dict[str, Any] = {}
    main_page = MagicMock()
    main_page.url = "https://ouo.io/demo001"
    main_page.is_closed.return_value = False
    main_page.close = AsyncMock()
    main_page.route = AsyncMock()
    main_page.unroute = AsyncMock()

    popup_page = MagicMock()
    popup_page.is_closed.return_value = False
    popup_page.close = AsyncMock()

    async def _goto(*_a: Any, **_kw: Any) -> None:
        cb = events.get("page")
        assert cb is not None
        # Firing with main_page must be ignored; firing with popup_page closes only popup_page
        cb(main_page)
        cb(popup_page)
        await _asyncio.sleep(0)

    main_page.goto = AsyncMock(side_effect=_goto)
    main_page.content = AsyncMock(
        return_value='<a id="btn-main" href="https://www.mediafire.com/file/mf123/Resolved.rar/file">Get Link</a>'
    )

    fake_ctx = MagicMock()
    fake_ctx.new_page = AsyncMock(return_value=main_page)
    fake_ctx.on = lambda ev, cb: events.__setitem__(ev, cb)
    fake_ctx.close = AsyncMock()

    fake_pw_browser = MagicMock()
    fake_pw_browser.new_context = AsyncMock(return_value=fake_ctx)
    fake_pw_browser.close = AsyncMock()

    fake_pw_cm = MagicMock()
    fake_pw_cm.__aenter__ = AsyncMock(return_value=fake_pw)
    fake_pw_cm.__aexit__ = AsyncMock(return_value=None)

    logs: list[str] = []

    async def _cap_log(msg: str) -> None:
        logs.append(msg)

    with patch("playwright.async_api.async_playwright", return_value=fake_pw_cm):
        with patch("app.providers.ouo.launch_playwright_browser", AsyncMock(return_value=(fake_pw_browser, "playwright-chromium"))):
            resolved = await _resolve_ouo_playwright(
                "https://ouo.io/demo001",
                timeout_sec=10.0,
                reason="HTML form missing",
                log_cb=_cap_log,
            )

    assert resolved == "https://www.mediafire.com/file/mf123/Resolved.rar/file"
    assert main_page.close.await_count == 0
    assert popup_page.close.await_count == 1
    assert main_page.route.await_count == 1
    assert any("playwright-chromium" in ln and "HTML form missing" in ln for ln in logs)


def test_mediafire_url_parsing_and_snippet_extraction() -> None:
    snippet = (
        "Check this set: https://ouo.io/short1 and "
        "https://www.mediafire.com/file/abc12345/SetA.zip/file or "
        "folder https://www.mediafire.com/folder/fold99/SummerSet "
        "or legacy https://www.mediafire.com/?legacykey12345"
    )
    extracted = extract_mediafire_inputs(snippet)
    assert len(extracted) == 4
    t_file = parse_mediafire_url(extracted[1])
    assert t_file.kind == "file" and t_file.key == "abc12345"
    t_fold = parse_mediafire_url(extracted[2])
    assert t_fold.kind == "folder" and t_fold.key == "fold99"
    t_leg = parse_mediafire_url(extracted[3])
    assert t_leg.kind == "file" and t_leg.key == "legacykey12345"


@pytest.mark.asyncio
async def test_mediafire_scrambled_url_and_recursive_folder_with_thumbnails(tmp_path: Path) -> None:
    settings = _make_settings(tmp_path)
    db = Database(settings.db_path, crypto=CryptoManager(settings.app_encryption_key))
    db.init_schema()

    # Build a small PNG zipped archive in memory so unpacking + per-media thumbnails run end-to-end
    src_img = tmp_path / "src_img.png"
    _write_test_png(src_img)
    zip_buf_path = tmp_path / "payload.zip"
    with zipfile.ZipFile(zip_buf_path, "w") as zf:
        zf.write(src_img, arcname="CreatorInner/01.png")
    zip_bytes = zip_buf_path.read_bytes()

    scrambled = base64.b64encode(b"https://download22.mediafire.com/directtoken/InnerSet.zip").decode()

    def handler(request: httpx.Request) -> httpx.Response:
        url = str(request.url)
        if "get_info.php" in url:
            return httpx.Response(
                200,
                json={"response": {"result": "Success", "folder_info": {"name": "RootPhotographyFolder"}}},
            )
        if "get_content.php" in url:
            fk = request.url.params.get("folder_key")
            ct = request.url.params.get("content_type")
            chunk = request.url.params.get("chunk", "1")
            if fk == "rootfolder" and ct == "files" and chunk == "1":
                return httpx.Response(
                    200,
                    json={
                        "response": {
                            "result": "Success",
                            "folder_content": {
                                "more_chunks": "yes",
                                "files": [],
                            },
                        }
                    },
                )
            if fk == "rootfolder" and ct == "files" and chunk == "2":
                return httpx.Response(
                    200,
                    json={
                        "response": {
                            "result": "Success",
                            "folder_content": {
                                "more_chunks": "no",
                                "files": [],
                            },
                        }
                    },
                )
            if fk == "rootfolder" and ct == "folders":
                return httpx.Response(
                    200,
                    json={
                        "response": {
                            "result": "Success",
                            "folder_content": {
                                "more_chunks": "no",
                                "folders": [{"folderkey": "sub1", "name": "Part1"}],
                            },
                        }
                    },
                )
            if fk == "sub1" and ct == "files":
                return httpx.Response(
                    200,
                    json={
                        "response": {
                            "result": "Success",
                            "folder_content": {
                                "more_chunks": "no",
                                "files": [
                                    {
                                        "quickkey": "qksub1",
                                        "filename": "InnerSet.zip",
                                        "size": str(len(zip_bytes)),
                                        "password_protected": "no",
                                        "links": {"normal_download": "https://www.mediafire.com/file/qksub1/InnerSet.zip/file"},
                                    }
                                ],
                            },
                        }
                    },
                )
            return httpx.Response(
                200,
                json={"response": {"result": "Success", "folder_content": {"more_chunks": "no", "folders": [], "files": []}}},
            )

        if "mediafire.com/file/qksub1" in url:
            html = (
                f'<a id="downloadButton" href="#" data-scrambled-url="{scrambled}">Download</a>'
                '<div class="dl-btn-label" title="InnerSet.zip">InnerSet.zip</div>'
            )
            return httpx.Response(200, text=html)
        if "download22.mediafire.com/directtoken/InnerSet.zip" in url:
            return httpx.Response(200, content=zip_bytes, headers={"content-type": "application/zip"})
        return httpx.Response(404, text="Not found")

    provider = MediaFireProvider(
        http_client_factory=lambda: httpx.AsyncClient(transport=httpx.MockTransport(handler))
    )

    async def noop_log(_m: str) -> None:
        return None

    async def noop_prog(_p: dict[str, Any]) -> None:
        return None

    async def noop_ctrl() -> None:
        return None

    # Test single scrambled link resolver directly
    async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as c:
        dlink, fname, _sz = await resolve_mediafire_file(
            "https://www.mediafire.com/file/qksub1/InnerSet.zip/file",
            client=c,
        )
        assert dlink == "https://download22.mediafire.com/directtoken/InnerSet.zip"
        assert fname == "InnerSet.zip"

    ctx = JobContext(
        job_id=1,
        settings=settings,
        db=db,
        tg_manager=TelegramSessionManager(settings),
        staging_dir=settings.staging_dir / "job_1",
        archive_dir=settings.archive_dir / "job_1",
        destination="local",
        mode="standard",
        log=noop_log,
        emit_progress=noop_prog,
        check_control=noop_ctrl,
    )
    await provider.run_job(
        ctx,
        {"urls": "https://www.mediafire.com/folder/rootfolder/RootPhotographyFolder", "unpack_archives": True},
        None,
    )
    rows = db.search_sets(query="mediafire")["items"]
    assert len(rows) == 1
    assert rows[0]["source_site"] == "mediafire"
    # Outer zip unpacked -> 1 inner PNG -> 1 per-media WebP thumbnail!
    assert len(rows[0].get("thumbs") or []) == 1


@pytest.mark.asyncio
async def test_unpacker_encrypted_7z_zip_slip_disk_guard_and_unrar_binary(tmp_path: Path) -> None:
    settings = _make_settings(tmp_path)
    seven_zip = find_7zip_exe()
    assert find_unrar_exe() == "/usr/local/bin/unrar"

    # 1. Password-protected 7z with header encryption (-mhe=on)
    src_dir = tmp_path / "src_files"
    _write_test_png(src_dir / "GalleryDir" / "shot01.png")
    arch_7z = tmp_path / "work1" / "secret.7z"
    arch_7z.parent.mkdir(parents=True)
    subprocess.run(
        [seven_zip, "a", "-t7z", "-pMySecretPw", "-mhe=on", str(arch_7z), str(src_dir / "GalleryDir")],
        check=True,
        stdout=subprocess.DEVNULL,
    )

    # Wrong password -> stays intact
    logs: list[str] = []
    cnt_wrong, _ = await unpack_archives_in_dir_async(
        arch_7z.parent,
        settings=settings,
        passwords=["wrong"],
        log_cb=logs.append,
    )
    assert cnt_wrong == 0
    assert arch_7z.exists()

    # Correct password -> extracts and deletes outer .7z
    cnt_ok, inner_name = await unpack_archives_in_dir_async(
        arch_7z.parent,
        settings=settings,
        passwords=["MySecretPw"],
        log_cb=logs.append,
    )
    assert cnt_ok == 1
    assert inner_name == "GalleryDir"
    assert not arch_7z.exists()
    assert (arch_7z.parent / "GalleryDir" / "shot01.png").exists()

    # 2. Zip-slip traversal protection
    evil_zip = tmp_path / "work2" / "evil.zip"
    evil_zip.parent.mkdir(parents=True)
    with zipfile.ZipFile(evil_zip, "w") as zf:
        zf.writestr("../../outside_escape.txt", "bad")
    cnt_evil, _ = await unpack_archives_in_dir_async(evil_zip.parent, settings=settings, log_cb=logs.append)
    assert cnt_evil == 0
    assert evil_zip.exists()
    assert not (tmp_path / "outside_escape.txt").exists()

    # 3. Disk space guard keeps archive intact when free space below requirement
    tight_settings = dataclasses.replace(_make_settings(tmp_path), disk_guard_min_free_gb=999999.0)
    guarded_zip = tmp_path / "work3" / "ok.zip"
    guarded_zip.parent.mkdir(parents=True)
    with zipfile.ZipFile(guarded_zip, "w") as zf:
        zf.write(src_dir / "GalleryDir" / "shot01.png", arcname="safe.png")
    cnt_guard, _ = await unpack_archives_in_dir_async(guarded_zip.parent, settings=tight_settings, log_cb=logs.append)
    assert cnt_guard == 0
    assert guarded_zip.exists()

    # 4. Non-Telegram Twitter-style bundle saves per-media WebP thumbnail cleanly
    db = Database(settings.db_path, crypto=CryptoManager(settings.app_encryption_key))
    db.init_schema()
    tw_stage = settings.staging_dir / "tw_test" / "2026-12-09_TestCreator"
    _write_test_png(tw_stage / "01.png", color=(40, 200, 140))
    bundle = StagedBundle(
        folder_name=tw_stage.name,
        staging_path=tw_stage,
        source_site="twitter",
        source_url="https://x.com/example/status/1",
        post_date="2026-12-09 00:00:00",
        file_count=1,
        caption="Test tweet",
        creator_name="#TestCreator",
        all_tags="#TestCreator #twitter",
        set_group_key="tw:1",
    )
    save_local_bundles(settings=settings, db=db, bundles=[bundle])
    tw_rows = db.search_sets(query="twitter")["items"]
    assert len(tw_rows) == 1
    assert len(tw_rows[0].get("thumbs") or []) == 1

    # 5. Password-protected .rar command wiring via unrar (RAR3/RAR5) + wrong-pw skip
    rar_dir = tmp_path / "work4"
    rar_dir.mkdir(parents=True)
    rar_file = rar_dir / "pack.rar"
    rar_file.write_bytes(b"Rar!\x1a\x07\x01\x00dummy")
    unrar_calls: list[list[str]] = []

    async def fake_subproc(cmd: list[str], **_kw: Any) -> tuple[int, str, str]:
        unrar_calls.append(cmd)
        if cmd[1] == "lt":
            if "-pexample.org" in cmd:
                return 0, "Name: InnerRar/img01.png\nType: File\nSize: 512\nFlags: encrypted\n", ""
            return 11, "", "Incorrect password"
        if cmd[1] == "x":
            if "-pexample.org" in cmd:
                out_dir = Path(cmd[-1].rstrip("/"))
                _write_test_png(out_dir / "InnerRar" / "img01.png")
                return 0, "All OK", ""
            return 11, "", "Incorrect password"
        return 1, "", "unexpected"

    with patch("app.archiver_core._run_subprocess_async", side_effect=fake_subproc):
        cnt_rar, rar_folder = await unpack_archives_in_dir_async(
            rar_dir,
            settings=settings,
            passwords=["example.org"],
            log_cb=logs.append,
        )
    assert cnt_rar == 1
    assert rar_folder == "InnerRar"
    assert not rar_file.exists()
    assert (rar_dir / "InnerRar" / "img01.png").exists()
    assert any(c[0] == "/usr/local/bin/unrar" and c[1] == "x" and "-ol-" in c for c in unrar_calls)
