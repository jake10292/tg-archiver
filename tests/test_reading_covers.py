"""Offline covers for existing lists, new imports and both reading layouts."""
import asyncio
import io
import json
import time

import httpx
import pytest
from fastapi.testclient import TestClient
from PIL import Image

from app.reading_catalog import MangaUpdates, ReadingCatalog
from tests.test_reading_upgrades import API, _app
from tests.test_ui_themes import _browser

CDN = "https://cdn.mangaupdates.com/image/thumb/"


@pytest.fixture
def covers(monkeypatch):
    calls = []

    async def send(self, request, **kwargs):
        assert request.url.host == "api.mangaupdates.com"
        records = [
            {"series_id": i, "title": title, "image": {"url": {"thumb": f"{CDN}i{i}.jpg"}}}
            for i, title in enumerate(("Night", "Moon", "Moon", "Sun"), start=1)
        ]
        records.append({"series_id": 5, "title": "Unsafe",
                        "image": {"url": {"thumb": "https://cdn.mangaupdates.com.evil.example/i5.jpg"}}})
        if request.method == "POST":
            query = json.loads(request.content)["search"]
            calls.append(query)
            matching = [r for r in records if r["title"] == query or query == "Alias"]
            data = {"results": [{"record": r} for r in matching]}
        else:
            sid = int(request.url.path.split("/")[-1])
            calls.append(sid)
            data = records[sid - 1]
        return httpx.Response(200, json=data, request=request)

    monkeypatch.setattr(httpx.AsyncClient, "send", send)
    monkeypatch.setattr(MangaUpdates, "spacing", 0)
    monkeypatch.setenv("READING_AUTO_COVERS", "true")
    return calls


def _settled(client):
    for _ in range(120):
        listing = client.get(API).json()
        if not listing["covers_pending"]:
            return listing
        time.sleep(.02)
    pytest.fail("Cover lookups did not finish")


def test_backfill_new_imports_deduplication_and_manual_corrections(tmp_path, covers):
    with TestClient(_app(tmp_path, reading_auto_covers=False)) as client:
        old = client.post(API, json={"title": "Night", "status": "dropped", "chapter": 4.5}).json()
        assert not covers
    with TestClient(_app(tmp_path)) as client:
        data = _settled(client)
        assert not data["daily"] and data["items"] == [old] and not data["series"]
        assert data["covers"] == {"1": CDN + "i1.jpg"}
        preview = client.post(API + "/preview?format=txt", content="Sun\nMoon\nUnsafe\nNight").json()
        assert covers == ["Night"]
        client.post(API + "/import", json=preview["items"]).raise_for_status()
        data = _settled(client)
        assert data["covers"] == {"1": CDN + "i1.jpg", "2": CDN + "i4.jpg", "3": "", "4": ""}
        assert sorted(covers) == ["Moon", "Night", "Sun", "Unsafe"]
        assert client.post(API + "/import", json=preview["items"]).json()["unchanged"] == 4
        path = API + "/series/3"
        for sid in (2, 3):
            client.post(path, json={"action": "pin", "series_id": sid}).raise_for_status()
            assert _settled(client)["covers"]["3"] == f"{CDN}i{sid}.jpg"
        client.post(path, json={"action": "off"}).raise_for_status()
        assert "3" not in _settled(client)["covers"]
        client.put(API + "/2?revision=1", json={"title": "Alias", "aliases": "Sun"}).raise_for_status()
        assert _settled(client)["covers"]["2"] == CDN + "i4.jpg"
        assert covers[-1] == "Alias"
        assert all("cover" not in item for item in client.get(API + "/export").json())
    with TestClient(_app(tmp_path)) as client:
        assert "3" not in _settled(client)["covers"]
        assert len(covers) == 7


@pytest.mark.asyncio
async def test_late_cover_cannot_replace_a_new_pin(tmp_path, covers, monkeypatch):
    app = _app(tmp_path)
    db = app.state.db
    with db.connect() as con:
        con.execute("""INSERT INTO reading_titles(title_key,title,chapter,status,notes,author,tags,aliases,url)
                     VALUES ('night','Night',0,'waiting','','','','','')""")
    catalog = ReadingCatalog(db, app.state.settings)
    started, resume = asyncio.Event(), asyncio.Event()
    search = catalog.source.search

    async def delayed(query):
        result = await search(query)
        started.set()
        await resume.wait()
        return result

    monkeypatch.setattr(catalog.source, "search", delayed)
    task = asyncio.create_task(catalog.cover(1))
    await asyncio.wait_for(started.wait(), 3)
    await catalog.check(1, pin=4)
    resume.set()
    await task
    with db.connect() as con:
        assert con.execute("SELECT cover_url FROM reading_covers").fetchone()[0] == CDN + "i4.jpg"
        con.execute("DELETE FROM reading_titles")
        assert not con.execute("SELECT * FROM reading_covers").fetchall()


def test_covers_ui_both_layouts_and_image_failure(tmp_path, covers):
    out = io.BytesIO()
    Image.new("RGB", (90, 128), "#267d67").save(out, "JPEG")
    with _browser(tmp_path) as (page, url):
        def image(route):
            if route.request.url.endswith("i4.jpg"):
                route.abort()
            else:
                route.fulfill(body=out.getvalue(), content_type="image/jpeg")
        page.route(CDN + "*", image)
        page.request.post(url + API + "/import", data=[{"title": "Night"}, {"title": "Sun"}])
        for _ in range(80):
            if not page.request.get(url + API).json()["covers_pending"]:
                break
            time.sleep(.02)
        page.goto(url + "/?tab=reading", wait_until="networkidle")
        for layout, width in (("studio", 1440), ("classic", 390)):
            page.set_viewport_size({"width": width, "height": 850})
            page.click(f'#layoutModeSeg [data-layout="{layout}"]')
            night = page.locator('.rt-row:has-text("Night") .rt-art')
            assert night.locator("img").evaluate("img => img.naturalWidth") == 90
            assert night.bounding_box()["width"] >= 56
            assert page.locator('.rt-row:has-text("Sun") .rt-art svg').is_visible()
            assert not page.locator('.rt-row:has-text("Sun") .rt-art img').count()
            assert page.evaluate("document.documentElement.scrollWidth <= innerWidth")
            night.click()
            page.wait_for_selector("#rtCoverPreview img")
            page.keyboard.press("Escape")
