"""Temporary SQLite and offline provider responses only."""
import asyncio
import io
import json
import zipfile
import time

import httpx
import pytest
from fastapi import HTTPException
from fastapi.testclient import TestClient

from app.reading_ai import MAX_AI_BYTES
from app.reading_catalog import CatalogError, MangaUpdates, ReadingCatalog, publication
from app.server import create_app
from tests.test_pass2_ui_studio_and_classic import _DummyTgManager, _make_settings
from tests.test_ui_themes import _browser

API = "/api/reading"
PREVIEW = API + "/preview?format=ai"
CONSENT = {"X-Reading-AI": "preview"}
KEY = "synthetic-abc-key"


def _app(tmp_path, **settings):
    return create_app(_make_settings(tmp_path, **settings), tg_manager=_DummyTgManager(), start_worker=False)


@pytest.fixture
def catalog(monkeypatch):
    requests = []
    records = {
        1: dict(series_id=1, title="Night", year="2023", type="Manhwa", status="3 Volumes (Ongoing)",
                latest_chapter="14.5", url="https://www.mangaupdates.com/series/aaa/night"),
        2: dict(series_id=2, title="Moon", status="On hiatus", latest_chapter="?", url="javascript:test"),
        3: dict(series_id=3, title="Moon", status="1 Volume (Complete)", latest_chapter="30"),
    }

    async def send(self, request, **kwargs):
        requests.append(request)
        assert request.url.host == "api.mangaupdates.com"
        if request.url.path == "/v1/series/search":
            query = json.loads(request.content)["search"]
            if query == "Limit":
                return httpx.Response(429, headers={"Retry-After": "90"}, request=request)
            items = [dict(record=r) for r in records.values() if r["title"] == query]
            return httpx.Response(200, json={"results": items}, request=request)
        record = records.get(int(request.url.path.split("/")[-1]))
        return httpx.Response(200 if record else 404, json=record, request=request)

    monkeypatch.setattr(httpx.AsyncClient, "send", send)
    monkeypatch.setattr(MangaUpdates, "spacing", 0)
    return requests


def test_published_status_and_progress_are_independent(tmp_path, catalog):
    with TestClient(_app(tmp_path)) as client:
        personal = client.post(API, json=dict(title="Night", status="dropped", chapter=8, latest=8,
                                              notes="private")).json()
        url = API + "/series/1"
        assert client.post(url, json={"action": "refresh"}).is_success
        assert client.post(url, json={"action": "refresh"}).is_success
        assert len(catalog) == 2 and json.loads(catalog[0].content) == {"search": "Night"}
        result = client.get(API + "?status=dropped&publication=Ongoing&behind=true&sort=unread").json()
        assert result["items"] == [personal]
        assert result["series"]["1"]["reported_chapter"] == 14.5
        assert "publication" not in client.get(API + "/export").json()[0]
        assert client.post(url, json={"action": "pin", "series_id": 999}).status_code == 503
        assert client.get(API).json()["series"] == result["series"]
        assert client.put(API + "/1?revision=1", json={"title": "Other"}).is_success
        assert client.get(API).json()["series"] == {}
    assert publication("12 volumes (Cancelled)") == "Cancelled"
    assert publication("3 Volumes") == "Unknown"


def test_ambiguous_search_pin_unlink_and_throttle(tmp_path, catalog):
    with TestClient(_app(tmp_path)) as client:
        client.post(API, json={"title": "Moon"})
        url = API + "/series/1"
        search = API + "/series/search"
        assert client.post(url, json={"action": "refresh"}).is_success
        assert client.get(API + "?publication=review").json()["series"]["1"]["series_id"] is None
        assert client.post(search, json={"query": "Moon"}).json()["items"][0]["url"] == ""
        assert len(catalog) == 1
        assert client.post(url, json={"action": "pin", "series_id": 2}).is_success
        result = client.get(API).json()["series"]["1"]
        assert result["publication"] == "Hiatus" and result["reported_chapter"] is None
        assert client.post(url, json={"action": "pin", "series_id": 3}).is_success
        assert client.post(url, json={"action": "refresh"}).is_success
        result = client.get(API).json()["series"]["1"]
        assert result["publication"] == "Completed" and result["mode"] == "pinned"
        assert client.post(url, json={"action": "off"}).is_success
        assert client.get(API).json()["series"]["1"]["mode"] == "off"
        assert client.post(search, json={"query": "Limit"}).status_code == 503
        n = len(catalog)
        assert client.post(search, json={"query": "Night"}).status_code == 503
        assert len(catalog) == n


def test_daily_scheduler_restarts_and_only_checks_due_titles(tmp_path, catalog):
    with TestClient(_app(tmp_path)) as client:
        client.post(API, json={"title": "Night", "status": "reading"})
        assert not client.get(API).json()["daily"] and not catalog
        assert client.put(API + "/series/daily?enabled=true").is_success
        for _ in range(100):
            result = client.get(API).json()
            if result["series"]:
                break
            time.sleep(.02)
        assert result["series"]["1"]["publication"] == "Ongoing"
        assert len(catalog) == 2
    with TestClient(_app(tmp_path)) as client:
        assert client.get(API).json()["daily"]
        client.post(API, json={"title": "Moon"})
        for _ in range(100):
            result = client.get(API).json()
            if len(result["series"]) == 2:
                break
            time.sleep(.02)
        assert len(catalog) == 3 and result["series"]["2"]["issue"]
        assert client.put(API + "/series/daily?enabled=false").is_success
        assert not client.get(API).json()["daily"]


@pytest.mark.asyncio
async def test_late_result_does_not_restore_unlinked_match(tmp_path, catalog, monkeypatch):
    app = _app(tmp_path)
    db = app.state.db
    with db.connect() as con:
        con.execute("""INSERT INTO reading_titles(title_key,title,chapter,status,notes,author,tags,aliases,url)
                     VALUES ('night','Night',0,'waiting','','','','','')""")
    service = ReadingCatalog(db, app.state.settings)
    service.configure(True)
    await service.check(1, pin=1)
    started, resume = asyncio.Event(), asyncio.Event()

    async def delayed(_):
        started.set()
        await resume.wait()
        raise CatalogError("failure")

    monkeypatch.setattr(service.source, "details", delayed)
    with db.connect() as con:
        con.execute("UPDATE reading_series SET retry_at=0")
    task = asyncio.create_task(service.check(1, automatic=True))
    await started.wait()
    await service.check(1, off=True)
    resume.set()
    with pytest.raises(HTTPException) as err:
        await task
    assert err.value.status_code == 409 and service._snapshot(1)["mode"] == "off"
    assert service._due() is None


def test_ai_uses_env_only_and_reuses_preview_and_duplicate_rules(tmp_path, monkeypatch):
    calls = []

    async def send(self, request):
        calls.append(request)
        assert request.headers["x-goog-api-key"] == KEY and KEY not in str(request.url)
        assert "Moon" in request.content.decode()
        items = [{"title": "Moon", "chapter": 9.5}, {"title": "Night"}, {"title": "NIGHT", "chapter": 4}]
        return httpx.Response(200, json={"candidates": [{"content": {"parts": [
            {"text": json.dumps({"items": items})}
        ]}}]})

    monkeypatch.setattr(httpx.AsyncHTTPTransport, "handle_async_request", send)
    with TestClient(_app(tmp_path, gemini_api_key=KEY)) as client:
        source = "<reading><title>Moon</title>9.5<title>Night</title>4</reading>"
        client.post(API, json={"title": " Moon ", "status": "dropped", "chapter": 12})
        assert client.post(PREVIEW, content=source).status_code == 400
        assert client.post(API + "/preview?format=txt", content="Night").is_success
        assert not calls
        preview = client.post(PREVIEW, content=source, headers=CONSENT)
        assert KEY not in preview.text
        result = preview.json()
        assert result["duplicates"] == result["existing"] == 1
        assert client.get(API).json()["total"] == 1
        for count in (1, 0):
            assert client.post(API + "/import?merge=true", json=result["items"]).json()["added"] == count
        rows = client.get(API + "?sort=title").json()["items"]
        assert [(r["chapter"], r["status"]) for r in rows] == [(12, "dropped"), (4, "reading")]
        assert len(calls) == 1


def test_ai_errors_are_private_and_fail_closed(tmp_path, monkeypatch):
    with TestClient(_app(tmp_path)) as client:
        assert client.post(PREVIEW, content="Moon", headers=CONSENT).status_code == 503

    async def fake(self, *, system_prompt, user_prompt):
        if "Failure" in user_prompt:
            raise RuntimeError(KEY)
        return {"items": [{"title": "Invented"}]}

    monkeypatch.setattr("app.reading_ai.MultiProviderAIClient.complete_json", fake)
    with TestClient(_app(tmp_path, openai_api_key=KEY, ai_provider="openai")) as client:
        for data, code in [(b"Moon", 422), (b"Failure", 502), (b"\x00binary", 422),
                           (b"password: secret", 422), (b"x" * (MAX_AI_BYTES + 1), 413)]:
            resp = client.post(PREVIEW, content=data, headers=CONSENT)
            assert resp.status_code == code and KEY not in resp.text
        assert client.get(API).json()["total"] == 0


def test_catalog_and_ai_controls_in_browser(tmp_path, catalog, monkeypatch):
    monkeypatch.setenv("GEMINI_API_KEY", KEY)

    async def fake(self, **kwargs):
        return {"items": [{"title": "Moon", "status": "on_hold", "chapter": 3}]}

    monkeypatch.setattr("app.reading_ai.MultiProviderAIClient.complete_json", fake)
    with _browser(tmp_path) as (page, url):
        page.goto(url + "/?tab=reading", wait_until="networkidle")
        page.click("#rtImport")
        page.set_input_files("#rtFile", {"name": "titles.xml", "mimeType": "application/xml",
                                         "buffer": b"<book>Moon</book>3"})
        page.click("#rtAiPreview")
        page.wait_for_selector("#rtReview")
        page.click("#rtConfirm")
        page.click(".rt-series-btn")
        page.click("#rtRefresh")
        page.click('[data-pin="3"]')
        page.wait_for_selector('.rt-series-btn:has-text("Completed")')
        assert page.input_value(".rt-row select") == "on_hold"
        page.click('#layoutModeSeg [data-layout="classic"]')
        page.set_viewport_size({"width": 390, "height": 844})
        page.click(".rt-series-btn")
        page.wait_for_selector('#rtMatch:has-text("Pinned")')
        page.click("#rtUnlink")
        page.wait_for_selector('.rt-series-btn:has-text("Checks off")')
        assert page.evaluate("document.documentElement.scrollWidth <= innerWidth")


def test_workbook_only_sends_cell_values_and_checks_ai_chapters(tmp_path, monkeypatch):
    output = io.BytesIO()
    with zipfile.ZipFile(output, "w", zipfile.ZIP_DEFLATED) as archive:
        archive.writestr("xl/sharedStrings.xml", "<sst><si><t>Moon</t></si><si><t>Private</t></si></sst>")
        archive.writestr("xl/worksheets/sheet1.xml", """<worksheet xmlns="urn:x"><sheetData>
            <row><c r="A1" t="s"><v>0</v></c><c r="B1"><f>Private()</f><v>8.5</v></c></row>
            </sheetData></worksheet>""")
        archive.writestr("xl/worksheets/sheet2.xml", "Private")
    sent = []

    async def fake(self, **kwargs):
        sent.append(kwargs["user_prompt"])
        return {"items": [{"title": "Moon", "chapter": 8.5 if len(sent) == 1 else 999}]}

    monkeypatch.setattr("app.reading_ai.MultiProviderAIClient.complete_json", fake)
    with TestClient(_app(tmp_path, gemini_api_key=KEY)) as client:
        result = client.post(PREVIEW, content=output.getvalue(), headers=CONSENT)
        assert result.json()["items"][0]["chapter"] == 8.5
        assert "Private" not in sent[0] and "Moon" in sent[0]
        assert client.post(PREVIEW, content=output.getvalue(), headers=CONSENT).status_code == 422
        assert client.post(PREVIEW, content=b"PK\x03\x04bad", headers=CONSENT).status_code == 422
