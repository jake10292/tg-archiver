"""Tests for Phase 4: Multi-provider LLM client, AI Scraper Engine, Domain Recipes, Playwright & E2E flow."""

from __future__ import annotations

import json
import threading
import time
from http.server import BaseHTTPRequestHandler, HTTPServer
from pathlib import Path
from typing import Any

import httpx
import pytest
from fastapi.testclient import TestClient

from app.ai_client import (
    AIConfig,
    MultiProviderAIClient,
    extract_json_from_llm_text,
)
from app.ai_scraper import (
    AIScraperEngine,
    apply_domain_recipe,
    clean_html_for_llm,
    fetch_page_for_ai,
)
from app.crypto import CryptoManager
from app.db import Database
from app.server import create_app
from tests.test_db_migration import _make_settings
from tests.test_phase35_media_host import _make_png_bytes
from tests.test_phase3_worker_ws import _FakeTgManager


def test_extract_json_from_llm_text_recovery_and_errors() -> None:
    fenced = 'Sure! Here is the JSON:\n```json\n{"creator_name": "#Demo", "media_items": []}\n```\n'
    assert extract_json_from_llm_text(fenced)["creator_name"] == "#Demo"

    wrapped = 'Result: {"ok": true, "count": 2} end'
    assert extract_json_from_llm_text(wrapped) == {"ok": True, "count": 2}

    with pytest.raises(ValueError):
        extract_json_from_llm_text("not json at all")


@pytest.mark.asyncio
async def test_multi_provider_llm_payloads_and_errors() -> None:
    recorded: list[tuple[str, str, dict[str, Any]]] = []

    def handler(request: httpx.Request) -> httpx.Response:
        body = json.loads(request.content.decode("utf-8"))
        recorded.append((request.url.host, str(request.url.path), body))

        if "generativelanguage.googleapis.com" in request.url.host:
            assert request.url.params.get("key") == "gem-key"
            return httpx.Response(200, json={"candidates": [{"content": {"parts": [{"text": '{"ok": true}'}]}}]})
        if "api.anthropic.com" in request.url.host:
            assert request.headers.get("x-api-key") == "ant-key"
            return httpx.Response(200, json={"content": [{"type": "text", "text": '{"ok": true}'}]})
        if "api.openai.com" in request.url.host:
            assert request.headers.get("authorization") == "Bearer oai-key"
            return httpx.Response(200, json={"choices": [{"message": {"content": '{"ok": true}'}}]})
        if "openrouter.ai" in request.url.host:
            assert request.headers.get("authorization") == "Bearer or-key"
            return httpx.Response(200, json={"choices": [{"message": {"content": '{"ok": true}'}}]})
        if request.url.host == "127.0.0.1":
            return httpx.Response(200, json={"message": {"content": '{"ok": true}'}})
        return httpx.Response(500, text="Unexpected host")

    transport = httpx.MockTransport(handler)
    async with httpx.AsyncClient(transport=transport) as http_client:
        for prov, key, model in [
            ("gemini", "gem-key", "gemini-2.5-flash"),
            ("anthropic", "ant-key", "claude-3-5-sonnet-latest"),
            ("openai", "oai-key", "gpt-4o-mini"),
            ("openrouter", "or-key", "google/gemini-2.5-flash"),
            ("ollama", "", "qwen2.5:7b"),
        ]:
            cfg = AIConfig(
                provider=prov,
                model=model,
                api_key=key,
                ollama_base_url="http://127.0.0.1:11434",
                vision_enabled=True,
            )
            client = MultiProviderAIClient(cfg, http_client=http_client)
            res = await client.complete_json(
                system_prompt="sys", user_prompt="usr", image_base64_png="AAAA"
            )
            assert res == {"ok": True}

        # Missing API key fails fast
        with pytest.raises(RuntimeError):
            await MultiProviderAIClient(
                AIConfig("gemini", "gemini-2.5-flash", "", "", False),
                http_client=http_client,
            ).complete_json(system_prompt="s", user_prompt="u")

    assert len(recorded) == 5


def test_clean_html_and_domain_recipe_extraction() -> None:
    html = """
    <html><head><title>Set Title</title><script>var bad='ad';</script></head>
    <body>
      <h1 class="post-title">Nature Photography</h1>
      <a class="creator" href="/c/yuri">Yuri</a>
      <a class="tag" href="/t/nature">Nature</a>
      <div class="gallery">
        <img data-src="/full/01.jpg" src="/thumb/01.jpg" alt="photo 1" />
        <img srcset="/small/02.jpg 300w, /full/02.jpg 1600w" />
        <video><source src="https://cdn.example.com/clip.mp4" /></video>
      </div>
      <a rel="next" href="/page/2">Next</a>
    </body></html>
    """
    cleaned = clean_html_for_llm(html, "https://photography.example.com/set/1", network_media_urls=["https://cdn.example.com/stream.m3u8"])
    assert "var bad" not in cleaned
    assert "https://photography.example.com/full/01.jpg" in cleaned
    assert "https://photography.example.com/full/02.jpg" in cleaned
    assert "https://cdn.example.com/stream.m3u8" in cleaned

    recipe_res = apply_domain_recipe(
        url="https://photography.example.com/set/1",
        html=html,
        recipe={
            "title_selector": "h1.post-title",
            "creator_selector": "a.creator",
            "tags_selector": "a.tag",
            "media_selector": ".gallery img, .gallery video source",
            "url_regex": r"/(full|clip)\b|clip\.mp4",
            "next_page_selector": "a[rel='next']",
        },
    )
    assert recipe_res.creator_name == "#Yuri"
    assert recipe_res.set_title == "Nature Photography"
    assert recipe_res.tags == ["#Nature"]
    assert len(recipe_res.media_items) == 3
    assert recipe_res.next_page_urls == ["https://photography.example.com/page/2"]


@pytest.mark.asyncio
async def test_playwright_smoke_and_httpx_fallback(monkeypatch) -> None:
    # 1. Verify Playwright Chromium works on the test host
    from playwright.async_api import async_playwright

    async with async_playwright() as pw:
        browser = await pw.chromium.launch(headless=True)
        page = await browser.new_page()
        await page.set_content("<html><body><img src='https://example.com/a.jpg'/></body></html>")
        assert "a.jpg" in await page.content()
        await browser.close()

    # 2. Verify graceful fallback to httpx if Playwright fails
    async def broken_pw(*args, **kwargs):
        raise RuntimeError("Simulated browser crash")

    async def fake_httpx(url, headers, cookies, timeout_sec=25.0):
        from app.ai_scraper import FetchedPage
        assert cookies.get("session") == "xyz"
        return FetchedPage(url=url, final_url=url, html="<html><body>ok</body></html>", fetch_method="httpx")

    monkeypatch.setattr("app.ai_scraper._fetch_via_playwright", broken_pw)
    monkeypatch.setattr("app.ai_scraper._fetch_via_httpx", fake_httpx)

    res = await fetch_page_for_ai(
        "https://example.com/gallery",
        creds={"cookies_raw": ".example.com\tTRUE\t/\tFALSE\t1999999999\tsession\txyz\n"},
        strategy="playwright",
    )
    assert res.fetch_method == "httpx"
    assert "ok" in res.html


class _FakeAIClient:
    def __init__(self) -> None:
        self.calls = 0

    async def complete_json(self, *, system_prompt: str, user_prompt: str, image_base64_png: str | None = None, timeout_sec: float = 60.0) -> dict[str, Any]:
        self.calls += 1
        return {
            "creator_name": "StudioDemo",
            "set_title": "AI Scraped Nature Set",
            "tags": ["#AI", "photography"],
            "media_items": [
                {"url": "/media/01.png", "media_type": "image", "filename_hint": "01.png"},
                {"url": "/media/02.png", "media_type": "image", "filename_hint": "02.png"},
            ],
            "next_page_urls": [],
            "domain_recipe": {
                "title_selector": "h1",
                "creator_selector": ".creator_tag",
                "tags_selector": ".tag",
                "media_selector": ".gallery img",
                "url_regex": r"/media/\d+\.png",
                "next_page_selector": "",
            },
        }

    async def test_connection(self) -> dict[str, Any]:
        return {"ok": True, "provider": "gemini", "model": "gemini-2.5-flash", "message": "Mock OK"}


def test_e2e_ai_settings_recipes_preview_and_telegram_archive(tmp_path: Path) -> None:
    png = _make_png_bytes(32, 32)

    class _Handler(BaseHTTPRequestHandler):
        def do_GET(self):
            if self.path == "/set/1":
                body = (
                    "<html><body><h1>AI Scraped Nature Set</h1>"
                    "<span class='creator_tag'>StudioDemo</span><a class='tag'>#photography</a>"
                    "<div class='gallery'><img src='/media/01.png'/><img src='/media/02.png'/></div>"
                    "<img src='/ads/banner.png'/></body></html>"
                ).encode("utf-8")
                self.send_response(200)
                self.send_header("Content-Type", "text/html; charset=utf-8")
                self.end_headers()
                self.wfile.write(body)
            elif self.path in {"/media/01.png", "/media/02.png"}:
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
        fake_ai = _FakeAIClient()
        app = create_app(
            settings=settings,
            db=db,
            tg_manager=_FakeTgManager(settings.staging_dir),
            ai_client=fake_ai,  # type: ignore[arg-type]
            start_worker=True,
        )

        with TestClient(app) as client:
            # 1. Encrypted AI settings roundtrip
            put_cfg = client.put(
                "/api/ai/settings",
                json={
                    "provider": "gemini",
                    "models": {"gemini": "gemini-2.5-flash"},
                    "api_keys": {"gemini": "secret-ai-studio-key-123"},
                    "vision_enabled": False,
                },
            )
            assert put_cfg.status_code == 200
            assert put_cfg.json()["has_keys"]["gemini"] is True
            with db.connect() as conn:
                raw_enc = conn.execute("SELECT value FROM app_settings WHERE key = 'ai_settings_enc'").fetchone()["value"]
                assert "secret-ai-studio-key-123" not in raw_enc

            assert client.post("/api/ai/test").json()["ok"] is True

            # 2. Analyze URL via AI (1st call uses LLM)
            target_url = f"http://127.0.0.1:{port}/set/1"
            an1 = client.post(
                "/api/ai/analyze",
                json={"urls": [target_url], "prompt": "Only photos, skip ads", "fetch_strategy": "httpx"},
            )
            assert an1.status_code == 200
            res1 = an1.json()["results"][0]
            assert fake_ai.calls == 1
            assert res1["used_recipe"] is False
            assert res1["creator_name"] == "#StudioDemo"
            assert len(res1["media_items"]) == 2

            # 3. Save domain recipe -> 2nd analyze reuses recipe with 0 extra LLM calls!
            save_rec = client.post(
                "/api/ai/recipes",
                json={"domain": res1["domain"], "recipe": res1["domain_recipe"]},
            )
            assert save_rec.status_code == 200
            an2 = client.post(
                "/api/ai/analyze",
                json={"urls": [target_url], "fetch_strategy": "httpx", "force_ai": False},
            )
            assert an2.status_code == 200
            res2 = an2.json()["results"][0]
            assert res2["used_recipe"] is True
            assert fake_ai.calls == 1

            # 4. Edit metadata & download selected item -> pack 7z -> Telegram -> FTS5
            dl = client.post(
                "/api/ai/download",
                json={
                    "site_key": "ai_importer",
                    "destination": "telegram",
                    "source_url": target_url,
                    "creator_name": "#StudioEditors",
                    "all_tags": "#AI #photography",
                    "set_title": "Edited Set",
                    "selected_urls": [res2["media_items"][0]["url"]],
                },
            )
            assert dl.status_code == 200
            jid = dl.json()["job"]["id"]
            for _ in range(30):
                jobs = client.get("/api/jobs").json()["jobs"]
                j = next(x for x in jobs if x["id"] == jid)
                if j["status"] in {"completed", "failed"}:
                    break
                time.sleep(0.1)
            assert j["status"] == "completed", j.get("error_text")

            found = client.get("/api/sets", params={"q": "StudioEditors"}).json()
            assert found["total"] == 1
            assert found["items"][0]["volumes"][0]["web_link"] == "https://t.me/c/1000000007/501"

            # 5. Per-tab AI Scrape Mode on twitter tab (local destination)
            tab_ai = client.post(
                "/api/jobs",
                json={
                    "site_key": "twitter",
                    "mode": "ai",
                    "destination": "local",
                    "params": {"urls": target_url, "fetch_strategy": "httpx", "ai_prompt": "Grab images"},
                },
            )
            assert tab_ai.status_code == 200
            jid2 = tab_ai.json()["job"]["id"]
            for _ in range(30):
                jobs = client.get("/api/jobs").json()["jobs"]
                j2 = next(x for x in jobs if x["id"] == jid2)
                if j2["status"] in {"completed", "failed"}:
                    break
                time.sleep(0.1)
            assert j2["status"] == "completed", j2.get("error_text")

            # 6. Delete domain recipe cleanly
            assert client.delete(f"/api/ai/recipes/{res1['domain']}").status_code == 200
    finally:
        srv.shutdown()
