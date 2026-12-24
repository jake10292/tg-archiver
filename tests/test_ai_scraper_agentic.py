"""Tests for the upgraded AI Scraper & Importer: deterministic harvester, auto-escalation, agentic nav, fallback, and UI."""

from __future__ import annotations

import json
import socket
import threading
import time
from contextlib import contextmanager
from http.server import BaseHTTPRequestHandler, HTTPServer
from pathlib import Path
from typing import Any

import httpx
import pytest
import uvicorn
from fastapi.testclient import TestClient

from app.ai_client import AIConfig, AIContentBlockedError, MultiProviderAIClient
from app.ai_scraper import (
    AIScraperEngine,
    apply_domain_recipe,
    download_ai_scraped_media,
    fetch_page_for_ai,
    harvest_media_deterministic,
)
from app.crypto import CryptoManager
from app.db import Database
from app.server import create_app
from tests.test_db_migration import _make_settings
from tests.test_phase35_media_host import _make_png_bytes
from tests.test_phase3_worker_ws import _FakeTgManager


def test_deterministic_harvester_fullres_json_and_noise_filter() -> None:
    html = """
    <html>
      <head>
        <title>Photography Set</title>
        <script id="__NEXT_DATA__" type="application/json">
          {"props":{"pageProps":{"images":["https://cdn.example.com/next/01.jpg","https://cdn.example.com/next/02.webp"]}}}
        </script>
      </head>
      <body>
        <header>
          <img src="/logo.png" alt="site logo" width="120" height="40" />
          <img src="/icons/home.png" width="24" height="24" />
        </header>
        <main class="entry-content">
          <div class="elementor-widget" data-settings='{"gallery":["https://cdn.example.com/el/03.jpg"]}'>
            <a href="https://site.example.com/uploads/wrapped.jpg">
              <img src="https://site.example.com/uploads/wrapped-300x200.jpg" alt="Wrapped full" />
            </a>
            <img data-full-url="https://site.example.com/uploads/fullurl.jpg" src="data:image/gif;base64,R0lGODlhAQABAAAAACw=" />
            <img data-large-file="https://site.example.com/uploads/largefile.png" src="/images/placeholder.gif" />
            <img data-original="https://site.example.com/uploads/orig.jpg" src="/thumb/orig.jpg" />
            <img data-lazy-src="https://site.example.com/uploads/lazy.webp" src="data:image/png;base64,AAAA" />
            <img srcset="https://site.example.com/uploads/ss-300x200.jpg 300w, https://site.example.com/uploads/ss.jpg 1800w" />
            <picture>
              <source srcset="https://site.example.com/uploads/pic-small.avif 400w, https://site.example.com/uploads/pic-hd.avif 1600w" />
              <img src="https://site.example.com/uploads/pic-small.jpg" />
            </picture>
            <video poster="https://site.example.com/uploads/poster.jpg">
              <source src="https://site.example.com/uploads/clip.mp4" type="video/mp4" />
            </video>
            <div style="background-image: url('https://site.example.com/uploads/bg.jpg')"></div>
            <!-- Noise that must be skipped -->
            <img src="https://site.example.com/ads/banner.png" />
            <img src="https://site.example.com/tracker.png" width="1" height="1" />
            <img src="https://site.example.com/images/blank.gif" />
            <img src="https://site.example.com/favicon.ico" />
          </div>
          <p>
            <a href="https://mega.nz/s/ABC123">Mega</a>
            <a href="https://mega.nz/folder/XYZ#KEY">MEGA</a>
            <a href="https://www.mediafire.com/file/def/file">MF</a>
          </p>
        </main>
        <a rel="next noopener" href="/set/page/2">Next</a>
      </body>
    </html>
    """
    rep = harvest_media_deterministic(html, "https://site.example.com/set/page/1")
    urls = [it.url for it in rep.items]

    # Full-res winners present
    assert "https://site.example.com/uploads/wrapped.jpg" in urls
    assert "https://site.example.com/uploads/wrapped-300x200.jpg" not in urls
    assert "https://site.example.com/uploads/fullurl.jpg" in urls
    assert "https://site.example.com/uploads/largefile.png" in urls
    assert "https://site.example.com/uploads/orig.jpg" in urls
    assert "https://site.example.com/uploads/lazy.webp" in urls
    assert "https://site.example.com/uploads/ss.jpg" in urls
    assert "https://site.example.com/uploads/ss-300x200.jpg" not in urls
    assert "https://site.example.com/uploads/pic-hd.avif" in urls
    assert "https://site.example.com/uploads/clip.mp4" in urls
    assert "https://site.example.com/uploads/poster.jpg" in urls
    assert "https://site.example.com/uploads/bg.jpg" in urls
    assert "https://cdn.example.com/next/01.jpg" in urls
    assert "https://cdn.example.com/next/02.webp" in urls
    assert "https://cdn.example.com/el/03.jpg" in urls

    # Noise excluded
    assert all("logo.png" not in u for u in urls)
    assert all("icons/home.png" not in u for u in urls)
    assert all("ads/banner.png" not in u for u in urls)
    assert all("tracker.png" not in u for u in urls)
    assert all("blank.gif" not in u for u in urls)
    assert all("favicon.ico" not in u for u in urls)
    assert all(not u.startswith("data:") for u in urls)

    # Multi-token rel="next noopener" and external download hosts detected
    assert "https://site.example.com/set/page/2" in rep.next_page_urls
    assert "https://mega.nz/s/ABC123" in rep.external_links
    assert "https://mega.nz/folder/XYZ#KEY" in rep.external_links
    assert "https://www.mediafire.com/file/def/file" in rep.external_links
    # Elementor widget wrapper must NOT be misclassified as sidebar noise
    main_urls = [it.url for it in rep.main_items]
    assert "https://site.example.com/uploads/wrapped.jpg" in main_urls
    assert "https://site.example.com/uploads/fullurl.jpg" in main_urls
    assert "https://site.example.com/uploads/clip.mp4" in main_urls

    # apply_domain_recipe prefers parent <a href> and data-full-url
    rec_res = apply_domain_recipe(
        url="https://site.example.com/set/page/1",
        html=html,
        recipe={"media_selector": ".elementor-widget img", "next_page_selector": "a[rel~='next']"},
    )
    rec_urls = [it.url for it in rec_res.media_items]
    assert "https://site.example.com/uploads/wrapped.jpg" in rec_urls
    assert "https://site.example.com/uploads/fullurl.jpg" in rec_urls
    assert "https://site.example.com/set/page/2" in rec_res.next_page_urls


@pytest.mark.asyncio
async def test_gemini_response_schema_and_400_fallback() -> None:
    seen_payloads: list[dict[str, Any]] = []

    def handler(request: httpx.Request) -> httpx.Response:
        body = json.loads(request.content.decode("utf-8"))
        seen_payloads.append(body)
        if "responseSchema" in body.get("generationConfig", {}):
            return httpx.Response(400, text="Unknown field responseSchema")
        return httpx.Response(
            200,
            json={"candidates": [{"content": {"parts": [{"text": '{"action":"done","media_items":[]}'}]}}]},
        )

    async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as hc:
        client = MultiProviderAIClient(
            AIConfig("gemini", "gemini-3.5-flash-lite", "k", "", False),
            http_client=hc,
        )
        res = await client.complete_json_with_meta(
            system_prompt="sys",
            user_prompt="usr",
            response_schema={"type": "OBJECT", "properties": {"action": {"type": "STRING"}}},
        )
    assert res["data"]["action"] == "done"
    assert len(seen_payloads) == 2
    assert "responseSchema" in seen_payloads[0]["generationConfig"]
    assert "responseSchema" not in seen_payloads[1]["generationConfig"]


@pytest.mark.asyncio
async def test_auto_escalation_js_scroll_xhr_and_hotlink_headers(tmp_path: Path) -> None:
    png = _make_png_bytes(400, 400)
    seen_media_headers: list[dict[str, str]] = []

    class _Handler(BaseHTTPRequestHandler):
        def do_GET(self):
            if self.path == "/spa":
                body = """
                <html><head><title>SPA Gallery</title></head>
                <body>
                  <div id="root"></div>
                  <div style="height:2200px">Scroll down</div>
                  <div id="lazy-slot"></div>
                  <script>
                    const g = document.getElementById('root');
                    const img1 = document.createElement('img');
                    img1.src = '/assets/js_01.png';
                    g.appendChild(img1);

                    fetch('/api/gallery').then(r => r.json()).then(d => {
                      window.__loaded = d;
                    });

                    window.addEventListener('scroll', () => {
                      if (!document.getElementById('lazy-img')) {
                        const img2 = document.createElement('img');
                        img2.id = 'lazy-img';
                        img2.src = '/assets/lazy_02.png';
                        document.getElementById('lazy-slot').appendChild(img2);
                      }
                    });
                  </script>
                </body></html>
                """.encode("utf-8")
                self.send_response(200)
                self.send_header("Content-Type", "text/html; charset=utf-8")
                self.end_headers()
                self.wfile.write(body)
            elif self.path == "/api/gallery":
                payload = json.dumps({
                    "items": [
                        {"url": "/assets/xhr_03.png"},
                        {"video_url": "/assets/xhr_04.mp4"},
                    ]
                }).encode("utf-8")
                self.send_response(200)
                self.send_header("Content-Type", "application/json")
                self.end_headers()
                self.wfile.write(payload)
            elif self.path == "/protected_403":
                # 403 for plain httpx without browser cookie header check; Playwright gets 200 if cookie or UA check
                if "Mozilla" in (self.headers.get("User-Agent") or "") and "Sec-Ch-Ua" in self.headers:
                    self.send_response(200)
                    self.send_header("Content-Type", "text/html")
                    self.end_headers()
                    self.wfile.write(b"<html><body><img src='/assets/js_01.png'/><img src='/assets/lazy_02.png'/><img src='/assets/xhr_03.png'/></body></html>")
                else:
                    self.send_response(403)
                    self.send_header("Content-Type", "text/html")
                    self.end_headers()
                    self.wfile.write(b"<html><body>Forbidden</body></html>")
            elif self.path.startswith("/assets/"):
                seen_media_headers.append({k.lower(): v for k, v in self.headers.items()})
                # Enforce Referer check on hotlink download test
                if self.path == "/assets/js_01.png" and self.headers.get("X-Require-Ref") == "1":
                    if not self.headers.get("Referer"):
                        self.send_response(403)
                        self.end_headers()
                        return
                self.send_response(200)
                self.send_header("Content-Type", "video/mp4" if self.path.endswith(".mp4") else "image/png")
                self.end_headers()
                self.wfile.write(png)
            else:
                self.send_response(404)
                self.end_headers()

        def log_message(self, format, *args):
            pass

    srv = HTTPServer(("127.0.0.1", 0), _Handler)
    port = srv.server_address[1]
    t = threading.Thread(target=srv.serve_forever, daemon=True)
    t.start()
    try:
        spa_url = f"http://127.0.0.1:{port}/spa"
        page = await fetch_page_for_ai(spa_url, strategy="auto")
        assert page.fetch_method.startswith("playwright-")
        assert "escalated to Browser" in page.escalation_reason

        rep = harvest_media_deterministic(
            page.html,
            page.final_url,
            network_media_urls=page.network_media_urls,
            json_payloads=page.json_payloads,
            live_dims=page.live_dims,
            bg_urls=page.bg_urls,
        )
        urls = [m.url for m in rep.items]
        assert f"http://127.0.0.1:{port}/assets/js_01.png" in urls
        assert f"http://127.0.0.1:{port}/assets/lazy_02.png" in urls
        assert f"http://127.0.0.1:{port}/assets/xhr_03.png" in urls
        assert f"http://127.0.0.1:{port}/assets/xhr_04.mp4" in urls

        # HTTP 403 triggers auto escalation to Playwright
        p403 = await fetch_page_for_ai(f"http://127.0.0.1:{port}/protected_403", strategy="auto")
        assert p403.fetch_method.startswith("playwright-")
        assert "403" in p403.escalation_reason

        # Verify download_ai_scraped_media forwards Referer, User-Agent, and cookies
        seen_media_headers.clear()
        logs: list[str] = []

        async def _log(msg: str) -> None:
            logs.append(msg)

        saved = await download_ai_scraped_media(
            urls=[f"http://127.0.0.1:{port}/assets/js_01.png"],
            dest_dir=tmp_path / "dl",
            creds=None,
            log_cb=_log,
            referer=spa_url,
            user_agent="CustomAgent/1.0",
            extra_cookies={"age_ok": "1"},
        )
        assert saved == 1
        assert seen_media_headers[0].get("referer") == spa_url
        assert seen_media_headers[0].get("user-agent") == "CustomAgent/1.0"
        assert "age_ok=1" in (seen_media_headers[0].get("cookie") or "")
    finally:
        srv.shutdown()


@pytest.mark.asyncio
async def test_agentic_navigation_confirmation_pagination_and_explore(tmp_path: Path) -> None:
    png = _make_png_bytes(400, 400)

    class _Handler(BaseHTTPRequestHandler):
        def do_GET(self):
            if self.path == "/welcome":
                body = """
                <html><head><title>Confirmation</title></head><body>
                  <button id="enter-btn" onclick="document.cookie='confirmed=1; path=/'; location.href='/gallery/p1';">Continue</button>
                </body></html>
                """.encode("utf-8")
                self.send_response(200)
                self.send_header("Content-Type", "text/html")
                self.end_headers()
                self.wfile.write(body)
            elif self.path == "/gallery/p1":
                body = """
                <html><head><title>Set P1</title></head><body>
                  <main>
                    <img src="/img/p1_a.png" /><img src="/img/p1_b.png" /><img src="/img/p1_c.png" />
                    <a rel="next" href="/gallery/p2">Next</a>
                  </main>
                </body></html>
                """.encode("utf-8")
                self.send_response(200)
                self.send_header("Content-Type", "text/html")
                self.end_headers()
                self.wfile.write(body)
            elif self.path == "/gallery/p2":
                body = """
                <html><head><title>Set P2</title></head><body>
                  <main>
                    <img src="/img/p2_a.png" /><img src="/img/p2_b.png" /><img src="/img/p2_c.png" />
                    <a rel="next" href="/gallery/p3">Next</a>
                  </main>
                </body></html>
                """.encode("utf-8")
                self.send_response(200)
                self.send_header("Content-Type", "text/html")
                self.end_headers()
                self.wfile.write(body)
            elif self.path == "/gallery/p3":
                body = """
                <html><head><title>Set P3</title></head><body>
                  <main>
                    <img src="/img/p3_a.png" /><img src="/img/p3_b.png" /><img src="/img/p3_c.png" />
                  </main>
                </body></html>
                """.encode("utf-8")
                self.send_response(200)
                self.send_header("Content-Type", "text/html")
                self.end_headers()
                self.wfile.write(body)
            elif self.path == "/index":
                body = """
                <html><head><title>Index</title></head><body>
                  <main>
                    <a href="/gallery/p1"><img src="/img/thumb1.png" /></a>
                    <a href="/gallery/p2"><img src="/img/thumb2.png" /></a>
                    <a href="/gallery/p3"><img src="/img/thumb3.png" /></a>
                  </main>
                </body></html>
                """.encode("utf-8")
                self.send_response(200)
                self.send_header("Content-Type", "text/html")
                self.end_headers()
                self.wfile.write(body)
            elif self.path.startswith("/img/"):
                self.send_response(200)
                self.send_header("Content-Type", "image/png")
                self.end_headers()
                self.wfile.write(png)
            else:
                self.send_response(404)
                self.end_headers()

        def log_message(self, format, *args):
            pass

    srv = HTTPServer(("127.0.0.1", 0), _Handler)
    port = srv.server_address[1]
    t = threading.Thread(target=srv.serve_forever, daemon=True)
    t.start()
    try:
        settings = _make_settings(tmp_path)
        db = Database(settings.db_path, crypto=CryptoManager(settings.app_encryption_key))
        db.init_schema()

        # (a) Confirmation click + pagination P1 -> P2 -> P3
        class _NavAI:
            def __init__(self) -> None:
                self.step = 0

            async def complete_json_with_meta(self, *, system_prompt: str, user_prompt: str, **kwargs: Any) -> dict[str, Any]:
                self.step += 1
                if "/welcome" in user_prompt and "btn_1" in user_prompt:
                    return {"data": {"action": "click", "target_control_id": "btn_1", "reason": "Pass confirmation"}}
                if f"http://127.0.0.1:{port}/gallery/p2" in user_prompt and '"url": "http://127.0.0.1:' + str(port) + '/gallery/p1"' in user_prompt:
                    return {
                        "data": {
                            "action": "follow_links",
                            "urls_to_follow": [f"http://127.0.0.1:{port}/gallery/p2"],
                            "set_title": "Paginated Set",
                        }
                    }
                if f"http://127.0.0.1:{port}/gallery/p3" in user_prompt and '"url": "http://127.0.0.1:' + str(port) + '/gallery/p2"' in user_prompt:
                    return {
                        "data": {
                            "action": "follow_links",
                            "urls_to_follow": [f"http://127.0.0.1:{port}/gallery/p3"],
                        }
                    }
                return {"data": {"action": "done", "creator_name": "#AgentTest"}}

        engine = AIScraperEngine(settings, db, ai_client=_NavAI())  # type: ignore[arg-type]
        res_welcome = await engine.analyze_url(
            f"http://127.0.0.1:{port}/welcome",
            crawl_mode="pagination",
            max_steps=5,
        )
        urls_age = [m.url for m in res_welcome.media_items]
        assert any("Continue" in line for line in res_welcome.step_trace)
        assert f"http://127.0.0.1:{port}/img/p1_a.png" in urls_age
        assert f"http://127.0.0.1:{port}/img/p2_a.png" in urls_age
        assert f"http://127.0.0.1:{port}/img/p3_a.png" in urls_age
        assert res_welcome.creator_name == "#AgentTest"

        # (b) Explore mode from index page obeys max_steps=3 cap
        class _ExploreAI:
            async def complete_json_with_meta(self, *, system_prompt: str, user_prompt: str, **kwargs: Any) -> dict[str, Any]:
                if "/index" in user_prompt:
                    return {
                        "data": {
                            "action": "follow_links",
                            "urls_to_follow": [
                                f"http://127.0.0.1:{port}/gallery/p1",
                                f"http://127.0.0.1:{port}/gallery/p2",
                                f"http://127.0.0.1:{port}/gallery/p3",
                            ],
                        }
                    }
                return {"data": {"action": "select_media"}}

        engine_exp = AIScraperEngine(settings, db, ai_client=_ExploreAI())  # type: ignore[arg-type]
        res_exp = await engine_exp.analyze_url(
            f"http://127.0.0.1:{port}/index",
            crawl_mode="explore",
            max_steps=3,
            fetch_strategy="httpx",
        )
        assert res_exp.pages_visited <= 3
        exp_urls = [m.url for m in res_exp.media_items]
        assert f"http://127.0.0.1:{port}/img/p1_a.png" in exp_urls
        assert f"http://127.0.0.1:{port}/img/p2_a.png" in exp_urls
    finally:
        srv.shutdown()


def test_prohibited_content_fallback_and_recipe_guard(tmp_path: Path) -> None:
    class _Handler(BaseHTTPRequestHandler):
        def do_GET(self):
            if self.path == "/p1":
                body = """
                <html><head><title>Author: TrailStudio | Alpine Trail Set</title></head><body>
                  <aside class="sidebar"><img src="/side/other1.jpg" /><img src="/side/other2.jpg" /></aside>
                  <main class="entry-content">
                    <h1>Author: TrailStudio | Alpine Trail Set</h1>
                    <img src="/set/01.jpg" /><img src="/set/02.jpg" /><img src="/set/03.jpg" />
                    <a rel="next" href="/p2">Next</a>
                  </main>
                </body></html>
                """.encode("utf-8")
                self.send_response(200)
                self.send_header("Content-Type", "text/html")
                self.end_headers()
                self.wfile.write(body)
            elif self.path == "/p2":
                body = """
                <html><head><title>Author: TrailStudio | Alpine Trail Set P2</title></head><body>
                  <main class="entry-content">
                    <img src="/set/04.jpg" /><img src="/set/05.jpg" /><img src="/set/06.jpg" />
                  </main>
                </body></html>
                """.encode("utf-8")
                self.send_response(200)
                self.send_header("Content-Type", "text/html")
                self.end_headers()
                self.wfile.write(body)
            elif self.path == "/empty":
                self.send_response(200)
                self.send_header("Content-Type", "text/html")
                self.end_headers()
                self.wfile.write(b"<html><body><img src='/ads/banner.png'/><p>No photos here.</p></body></html>")
            else:
                self.send_response(404)
                self.end_headers()

        def log_message(self, format, *args):
            pass

    srv = HTTPServer(("127.0.0.1", 0), _Handler)
    port = srv.server_address[1]
    t = threading.Thread(target=srv.serve_forever, daemon=True)
    t.start()
    try:
        class _BlockedAI:
            async def complete_json_with_meta(self, **kwargs: Any) -> dict[str, Any]:
                raise AIContentBlockedError("Gemini blocked response (PROHIBITED_CONTENT)", block_reason="PROHIBITED_CONTENT")

        settings = _make_settings(tmp_path)
        db = Database(settings.db_path, crypto=CryptoManager(settings.app_encryption_key))
        app = create_app(
            settings=settings,
            db=db,
            tg_manager=_FakeTgManager(settings.staging_dir),
            ai_client=_BlockedAI(),  # type: ignore[arg-type]
            start_worker=False,
        )
        with TestClient(app) as client:
            r = client.post(
                "/api/ai/analyze",
                json={
                    "urls": [f"http://127.0.0.1:{port}/p1"],
                    "fetch_strategy": "httpx",
                    "crawl_mode": "pagination",
                    "max_steps": 4,
                },
            )
            assert r.status_code == 200
            res = r.json()["results"][0]
            assert res["fallback_mode"] is True
            assert "PROHIBITED_CONTENT" in res["fallback_reason"]
            urls = [m["url"] for m in res["media_items"]]
            assert f"http://127.0.0.1:{port}/set/01.jpg" in urls
            assert f"http://127.0.0.1:{port}/set/04.jpg" in urls
            assert all("/side/" not in u for u in urls)  # main-content scoring dropped sidebar junk
            assert res["pages_visited"] == 2
            assert res["creator_name"] == "#TrailStudio"

            # Empty page returns diagnostics & no recipe
            r_empty = client.post(
                "/api/ai/analyze",
                json={"urls": [f"http://127.0.0.1:{port}/empty"], "fetch_strategy": "httpx"},
            )
            assert r_empty.status_code == 200
            res_e = r_empty.json()["results"][0]
            assert res_e["media_items"] == []
            assert res_e["domain_recipe"] is None
            assert res_e["diagnostics"]["http_status"] == 200
            assert res_e["diagnostics"]["raw_imgs"] == 1
            assert res_e["diagnostics"]["filtered_noise"] >= 1

            # Recipe guard rejects 0-item or empty media_selector recipes
            assert client.post(
                "/api/ai/recipes",
                json={"domain": "bad.example", "recipe": {"media_selector": "img"}, "item_count": 0},
            ).status_code == 400
            assert client.post(
                "/api/ai/recipes",
                json={"domain": "bad.example", "recipe": {"media_selector": ""}},
            ).status_code == 400
    finally:
        srv.shutdown()


@contextmanager
def _run_ai_ui_server(tmp_path: Path, sample_port: int):
    class _BlockedAI:
        async def complete_json_with_meta(self, **kwargs: Any) -> dict[str, Any]:
            raise AIContentBlockedError("PROHIBITED_CONTENT", block_reason="PROHIBITED_CONTENT")

    settings = _make_settings(tmp_path)
    db = Database(settings.db_path, crypto=CryptoManager(settings.app_encryption_key))
    app = create_app(
        settings=settings,
        db=db,
        tg_manager=_FakeTgManager(settings.staging_dir),
        ai_client=_BlockedAI(),  # type: ignore[arg-type]
        start_worker=False,
    )
    sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    sock.bind(("127.0.0.1", 0))
    port = sock.getsockname()[1]
    sock.close()
    server = uvicorn.Server(uvicorn.Config(app, host="127.0.0.1", port=port, log_level="error"))
    th = threading.Thread(target=server.run, daemon=True)
    th.start()
    try:
        deadline = time.monotonic() + 8.0
        while not server.started and time.monotonic() < deadline:
            time.sleep(0.05)
        assert server.started
        yield f"http://127.0.0.1:{port}", f"http://127.0.0.1:{sample_port}"
    finally:
        server.should_exit = True
        th.join(timeout=4.0)


def test_ai_importer_ui_studio_and_classic_desktop_mobile(tmp_path: Path) -> None:
    from playwright.sync_api import sync_playwright

    png = _make_png_bytes(64, 64)

    class _SampleHandler(BaseHTTPRequestHandler):
        def do_GET(self):
            if self.path == "/empty":
                self.send_response(200)
                self.send_header("Content-Type", "text/html")
                self.end_headers()
                self.wfile.write(b"<html><body><img src='/ads/banner.png'/></body></html>")
            elif self.path == "/gallery":
                self.send_response(200)
                self.send_header("Content-Type", "text/html")
                self.end_headers()
                self.wfile.write(
                    b"<html><body><main><img src='/media/a.png'/>"
                    b"<img src='/media/b.png'/><img src='/media/c.png'/>"
                    b"<a href='https://mega.nz/s/TEST'>Mega</a></main></body></html>"
                )
            elif self.path in {"/media/a.png", "/media/b.png", "/media/c.png"}:
                self.send_response(200)
                self.send_header("Content-Type", "image/png")
                self.end_headers()
                self.wfile.write(png)
            else:
                self.send_response(404)
                self.end_headers()

        def log_message(self, format, *args):
            pass

    srv = HTTPServer(("127.0.0.1", 0), _SampleHandler)
    sample_port = srv.server_address[1]
    t = threading.Thread(target=srv.serve_forever, daemon=True)
    t.start()
    try:
        with _run_ai_ui_server(tmp_path, sample_port) as (app_url, sample_base):
            with sync_playwright() as pw:
                browser = pw.chromium.launch(headless=True, args=["--no-sandbox", "--disable-dev-shm-usage"])
                try:
                    for layout in ("studio", "classic"):
                        for vp in ({"width": 1440, "height": 900}, {"width": 390, "height": 844}):
                            ctx = browser.new_context(viewport=vp)
                            page = ctx.new_page()
                            errors: list[str] = []
                            page.on("pageerror", lambda e: errors.append(str(e)))
                            page.on("console", lambda m: errors.append(m.text) if m.type == "error" else None)

                            page.goto(app_url, wait_until="domcontentloaded")
                            page.evaluate(f"() => {{ localStorage.setItem('tg_archiver_ui_layout', '{layout}'); }}")
                            page.reload(wait_until="domcontentloaded")

                            # Open AI Importer tab
                            if vp["width"] <= 640:
                                toggle = page.locator("#mobileMenuToggleBtn, #sidebarToggleBtn, .mobile-menu-btn").first
                                if toggle.is_visible():
                                    toggle.click()
                            page.locator("[data-tab-id='ai']").first.click()
                            page.wait_for_selector("#aiCrawlMode", state="visible", timeout=5000)

                            assert page.locator("#aiCrawlMode").input_value() == "pagination"
                            assert page.locator("#aiMaxSteps").input_value() == "5"

                            # Test fallback banner + step trace + external link
                            page.locator("#aiFetchStrategy").select_option("httpx")
                            page.locator("#aiUrlsInput").fill(f"{sample_base}/gallery")
                            page.locator("#aiAnalyzeBtn").click()
                            page.wait_for_selector(".ai-trace-drawer", state="visible", timeout=6000)
                            assert "Deterministic / heuristic mode ran" in page.locator("#aiPreviewContainer").inner_text()
                            assert "mega.nz/s/TEST" in page.locator("#aiPreviewContainer").inner_text()

                            # Test 0-item diagnostics line (no Save Rule button)
                            page.locator("#aiUrlsInput").fill(f"{sample_base}/empty")
                            page.locator("#aiAnalyzeBtn").click()
                            page.wait_for_selector(".ai-diagnostics-bar", state="visible", timeout=6000)
                            assert "Diagnostics:" in page.locator(".ai-diagnostics-bar").inner_text()
                            assert page.locator("button:has-text('Save Extraction Rule')").count() == 0

                            overflow = page.evaluate("() => document.documentElement.scrollWidth - window.innerWidth")
                            assert overflow <= 1, f"Horizontal overflow in {layout} {vp}: {overflow}px"
                            assert not errors, f"Console/page errors in {layout} {vp}: {errors}"
                            ctx.close()
                finally:
                    browser.close()
    finally:
        srv.shutdown()
