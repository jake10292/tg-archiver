"""Archive Browser selection across pages, with isolated database and browser."""
from fastapi.testclient import TestClient

from app.db import Database
from app.server import create_app
from tests.test_pass2_ui_studio_and_classic import _make_settings, _DummyTgManager
from tests.test_ui_themes import _browser


def _seed(db):
    with db.connect() as con:
        for n in (301, 302):
            bid = db.get_or_create_batch(con, n, f"fixture-{n}", source_site="example",
                                         created_at="2026-10-01")
            con.execute("""INSERT INTO archive_volumes(batch_id,volume_name,size_bytes,web_link)
                           VALUES (?,?,1048576,?)""", (bid, f"part-{n}", f"https://example.org/{n}"))
            for i in range(27 if n == 301 else 2):
                con.execute("""INSERT INTO archive_sets(batch_id,source_site,folder_name,
                               set_group_key, file_count, created_at,is_comment)
                               VALUES (?, 'example', ?, ?, ?, '2026-10-01', ?)""",
                            (bid, f"example-{n}-{i}", "example:shared" if i < 2 else f"example:{i}",
                             0 if n == 302 and i == 1 else 2, int(n == 302 and i == 1)))


def test_selection_manifest_matches_browser(tmp_path):
    app = create_app(_make_settings(tmp_path), tg_manager=_DummyTgManager(), start_worker=False)
    _seed(app.state.db)
    with TestClient(app) as client:
        for grouped in (True, False):
            for filters in ({"batch_num":301}, {"source_site":"example"}, {"favorites_only":True},
                            {"q":"example"}, {"media_type":"video"}, {"uncategorized_only":True}):
                params = dict(filters, grouped=grouped, sort="shuffle", seed="test")
                page = client.get("/api/sets", params=dict(params,limit=100)).json()
                all_rows = client.get("/api/sets", params=dict(params, selection=True, offset=99, limit=1)).json()
                assert all_rows["total"] == page["total"]
                assert {i["card_key"]:(i["total_files"], i["part_count"]) for i in all_rows["items"]} == {
                    i["card_key"]:(i["total_files"], i["part_count"]) for i in page["items"]}
                assert all("thumbs" not in i and "parts" not in i for i in all_rows["items"])
                if "batch_num" in filters:
                    assert len(all_rows["batches"]) == (2 if grouped else 1)
                    assert sum(i["total_files"] for i in all_rows["items"]) == (56 if grouped else 54)


def test_select_across_pages_and_adjust_individual_cards(tmp_path):
    with _browser(tmp_path) as (page, url):
        # Seed through the isolated server's database path.
        _seed(Database(tmp_path / "archiver.db"))
        page.goto(url + "/?batch=301", wait_until="networkidle")
        page.click("#bulkSelectToggleBtn")
        page.click("#bulkSelectPageBtn")
        assert "24 selected" in page.inner_text("#bulkSelectedCount")
        page.click("#bulkSelectAllBtn")
        page.wait_for_selector('#bulkSelectedCount:has-text("27 selected")')
        assert page.inner_text("#bulkStorage") == "1.0 MB"
        assert "54 files" in page.inner_text("#bulkTotals")
        assert "26 groups" in page.inner_text("#bulkTotals")
        page.click("#paginationTop button:last-child")
        page.wait_for_function("document.querySelectorAll('.set-card.is-selected').length === 3")
        page.locator(".card-select-chk").last.click()
        assert "26 selected" in page.inner_text("#bulkSelectedCount")
        assert "52 files" in page.inner_text("#bulkTotals")
        assert page.locator(".set-card.is-selected").count() == 2
        page.click("#bulkClearSelectionBtn")
        assert not page.locator(".set-card.is-selected").count()
        page.click('#layoutModeSeg [data-layout="classic"]')
        page.set_viewport_size({"width":390,"height":844})
        page.click("#bulkSelectAllBtn")
        page.wait_for_selector('#bulkSelectedCount:has-text("27 selected")')
        assert page.locator("#bulkActionBar").evaluate("e => e.scrollWidth <= e.clientWidth")
        page.click("#bulkDoneBtn")
        assert not page.is_visible("#bulkActionBar")


def test_large_selection_splits_bulk_actions_and_ignores_late_responses(tmp_path):
    with _browser(tmp_path) as (page, url):
        with Database(tmp_path / "archiver.db").connect() as con:
            con.executemany("""INSERT INTO archive_sets(source_site,folder_name,set_group_key,file_count,created_at)
                               VALUES ('many',?,?,1,'2026-01-01')""",
                            [(str(i), f"many:{i}") for i in range(501)])
        page.goto(url + "/?source=many", wait_until="networkidle")
        page.click("#bulkSelectToggleBtn")
        page.click("#bulkSelectAllBtn")
        page.wait_for_selector('#bulkSelectedCount:has-text("501 selected")')
        assert "Size unavailable" in page.inner_text("#bulkStorage")
        sent = []

        def bulk(route):
            keys = route.request.post_data_json["set_group_keys"]
            sent.append(keys)
            route.fulfill(json={"updated_groups": len(keys)})

        page.route("**/api/sets/bulk-update", bulk)
        page.click("#bulkFavBtn")
        page.wait_for_function("document.querySelector('.toast')?.textContent.includes('501 groups')")
        assert [len(keys) for keys in sent] == [500, 1]
        assert len(set(sent[0] + sent[1])) == 501
        page.wait_for_load_state("networkidle")
        page.click("#bulkClearSelectionBtn")
        page.evaluate("""() => {
            const original = window.fetch;
            window.fetch = (url, ...rest) => String(url).includes('selection=true')
              ? new Promise(resolve => {window.finishSelection = () => resolve(new Response(JSON.stringify({
                  items:[{card_key:'late', set_group_key:'late', batch_ids:[]}], batches:{}
              })))}) : original(url, ...rest);
        }""")
        page.click("#bulkSelectAllBtn")
        page.click("#bulkClearSelectionBtn")
        page.evaluate("window.finishSelection()")
        assert "0 selected" in page.inner_text("#bulkSelectedCount")
