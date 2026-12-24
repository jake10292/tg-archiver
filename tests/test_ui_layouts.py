"""Package D layout and interaction checks using the temporary Chromium fixture."""

from tests.test_ui_themes import _browser


GROUP = '.set-card[data-group-key="mega:VOk123"]'


def _gallery(page, url):
    page.goto(url, wait_until="networkidle")
    page.click("#groupedToggleBtn")
    page.wait_for_function("s => document.querySelectorAll(s).length === 1", arg=GROUP)
    return page.locator(GROUP)


def _fits(page):
    assert page.evaluate("document.documentElement.scrollWidth <= innerWidth")


def test_source_search_and_catalog_density(tmp_path):
    with _browser(tmp_path) as (page, url):
        card = _gallery(page, url)
        page.fill("#sourceSearch", "  Mega ")
        assert page.locator('[data-group="sources"] [data-tab-id]:visible').count() == 1
        assert page.locator('[data-tab-id="provider:mega"]').is_visible()
        assert page.locator('[data-tab-id="jobs"]').is_visible()
        assert page.locator(".nav-tab-add").is_visible()
        stage = card.locator(".card-thumb-stage")
        header = card.locator(".card-header")
        assert stage.bounding_box()["y"] < header.bounding_box()["y"]
        page.click('[data-layout="classic"]')
        assert page.locator('[data-group="sources"] [data-tab-id]:visible').count() > 1
        assert page.locator('[data-tab-id="archive"]').get_attribute("aria-current") == "page"
        assert page.locator("#mobileHeaderMoreBtn").is_hidden()
        widths = []
        for density in ("compact", "comfortable", "large"):
            page.click(f'#gridDensitySeg [data-density="{density}"]')
            box = stage.bounding_box()
            assert box["x"] + box["width"] < header.bounding_box()["x"]
            widths.append(box["width"])
            _fits(page)
        assert widths[0] < widths[1] < widths[2]
        page.click("#bulkSelectToggleBtn")
        assert page.locator(".card-select-chk").evaluate_all("""buttons => buttons.every(btn => {
            const card = btn.closest(".set-card").getBoundingClientRect();
            const box = btn.getBoundingClientRect();
            return box.width > 0 && box.top >= card.top && box.bottom <= card.bottom;
        })""")
        page.click("#bulkSelectToggleBtn")
        page.click('[data-layout="studio"]')
        assert page.locator("#cardsContainer").get_attribute("data-density") == "large"
        assert card.count() == 1


def test_lane_filters_and_live_log_updates(tmp_path):
    with _browser(tmp_path) as (page, url):
        page.goto(url, wait_until="networkidle")
        page.click('[data-tab-id="jobs"]')
        page.evaluate("""() => {
            upsertLocalJob({...state.jobs[0], id: 91, lane: 'telegram', site_key: 'telegram',
                display_name: 'Channel A', status: 'running', error_text: '', logs: ['One']});
            upsertLocalJob({...state.jobs[0], id: 92, status: 'paused_for_restart'});
        }""")
        lane = page.locator('[data-job-lane="telegram"]')
        assert "1 paused" in lane.inner_text()
        assert page.locator(".job-card").first.get_attribute("data-job-id") == "91"
        lane.click()
        assert page.locator(".job-card").count() == 2
        job = page.locator('.job-card[data-job-id="91"]')
        job.locator("summary", has_text="Job log").click()
        job.evaluate("node => window.originalJob = node")
        page.evaluate("""() => {
            upsertLocalJob({...state.jobs.find(j => j.id === 91), display_name: 'Channel B'});
            appendJobLogIncremental(91, 'Two');
            appendJobLogIncremental(1, 'Filtered out');
        }""")
        assert job.evaluate("node => node === window.originalJob")
        assert "Channel B" in lane.inner_text()
        assert job.locator(".job-log-box").text_content() == "One\nTwo"
        assert job.locator(".job-log-box").is_hidden()
        page.click('#jobStatusFilterSeg [data-filter="finished"]')
        assert page.locator(".empty-state:visible").count() == 1
        lane.click()
        assert page.locator('.job-card[data-job-status="failed"]').is_visible()
        page.click('#jobStatusFilterSeg [data-filter="active"]')
        assert job.locator(".job-log-box").is_hidden()
        for width in (320, 390, 820, 1440):
            page.set_viewport_size({"width": width, "height": 844})
            _fits(page)
            rail = page.locator(".queue-monitor").bounding_box()
            jobs = page.locator("#jobsListContainer").bounding_box()
            if width < 1190:
                assert rail["y"] + rail["height"] <= jobs["y"]
            else:
                assert jobs["x"] + jobs["width"] <= rail["x"]


def test_viewer_keyboard_focus_and_mobile_tools(tmp_path):
    with _browser(tmp_path) as (page, url):
        card = _gallery(page, url)
        for layout in ("studio", "classic"):
            page.click(f'[data-layout="{layout}"]')
            for width in (320, 390):
                page.set_viewport_size({"width": width, "height": 844})
                _fits(page)
                assert page.locator("#gridDensitySeg").is_visible()
                assert page.locator("#appTopbar").bounding_box()["height"] < 135
                if layout == "studio":
                    assert page.locator("#activeViewTitle").bounding_box()["width"] >= 40
                page.click("#diskPillBtn")
                assert page.locator("#diskWidget").is_visible()
                page.keyboard.press("Escape")
                page.click("#mobileHeaderMoreBtn")
                assert page.locator("#maintenanceMenuBtn").is_visible()
                page.keyboard.press("Escape")
            opener = card.locator(".stage-lightbox-btn")
            opener.click()
            assert page.evaluate("document.activeElement.id") == "closeLightboxBtn"
            page.keyboard.press("End")
            assert page.inner_text("#lightboxCounter") == "320 / 320"
            page.keyboard.press("Home")
            page.focus("#lightboxScrub")
            page.keyboard.press("ArrowRight")
            assert page.inner_text("#lightboxCounter") == "2 / 320"
            page.click("#lightboxZoomInBtn")
            page.keyboard.press("0")
            assert page.inner_text("#lightboxZoomResetBtn") == "100%"
            page.click("#filmstripToggle")
            assert page.locator("#lightboxFilmstrip").is_hidden()
            page.click("#filmstripToggle")
            assert page.locator(".filmstrip-tile").count() == 25
            page.focus(".filmstrip-tile.active")
            page.keyboard.press("ArrowRight")
            assert page.evaluate("document.activeElement.matches('.filmstrip-tile.active')")
            page.keyboard.press("Tab")
            assert page.evaluate("thumbLightboxModal.contains(document.activeElement)")
            page.click("#lightboxEditBtn")
            page.click("#editSetCreator")
            page.keyboard.press("Escape")
            assert page.locator("#editSetModal").is_hidden()
            assert page.evaluate("document.activeElement.id") == "lightboxEditBtn"
            page.set_viewport_size({"width": 740, "height": 320})
            assert page.locator("#lightboxStage").bounding_box()["height"] > 130
            assert page.evaluate("thumbLightboxModal.scrollHeight <= innerHeight")
            page.keyboard.press("Escape")
            assert opener.evaluate("el => el === document.activeElement")
