"""Theme regressions on the isolated Studio/Classic fixture and loopback server."""

from contextlib import contextmanager

from playwright.sync_api import sync_playwright

from tests.test_pass2_ui_studio_and_classic import _run_test_server

THEMES = ("graphite", "midnight", "ember", "sakura", "fjord", "daylight")


@contextmanager
def _browser(tmp_path):
    with _run_test_server(tmp_path) as (url, settings, _, _), sync_playwright() as pw:
        browser = pw.chromium.launch(
            executable_path=settings.playwright_chromium_path or None,
            args=["--no-sandbox", "--disable-dev-shm-usage"],
        )
        try:
            context = browser.new_context(viewport={"width": 1440, "height": 900})
            page = context.new_page()
            page.set_default_timeout(5000)
            errors = []
            page.on("pageerror", lambda error: errors.append(str(error)))
            yield page, url
            assert not errors
        finally:
            browser.close()


def _contrast(a, b):
    def luminance(value):
        channels = [int(value[i:i + 2], 16) / 255 for i in (1, 3, 5)]
        linear = [v / 12.92 if v <= .04045 else ((v + .055) / 1.055) ** 2.4 for v in channels]
        return sum(c * w for c, w in zip(linear, (.2126, .7152, .0722)))

    low, high = sorted([luminance(a), luminance(b)])
    return (high + .05) / (low + .05)


def test_theme_palettes_both_layouts_and_gallery_state(tmp_path):
    with _browser(tmp_path) as (page, url):
        page.goto(url, wait_until="networkidle")
        root = page.locator("html")
        assert root.get_attribute("data-ui-theme") == "graphite"
        palettes = {}
        for layout in ("studio", "classic"):
            page.click(f'#layoutModeSeg [data-layout="{layout}"]')
            page.wait_for_selector(".set-card")
            page.evaluate("""() => {
                window.originalCard = document.querySelector('.set-card');
                document.querySelector('#searchInput').value = 'unfinished search';
            }""")
            page.click("#themeBtn")
            assert page.get_by_role("radio").count() == len(THEMES)
            for theme in ("midnight", "graphite", *THEMES[2:]):
                page.check(f'#themeChoices input[value="{theme}"]')
                assert root.get_attribute("data-ui-theme") == theme
                assert page.evaluate("localStorage.getItem('tg_archiver_ui_theme')") == theme
                assert page.evaluate("document.body.dataset.uiLayout") == layout
                colors = page.evaluate("""() => {
                    const style = getComputedStyle(document.body);
                    return Object.fromEntries(['bg','surface','surface-2','text','text-muted',
                        'accent','green','red','amber','purple','accent-fill'].map(
                            k => [k,style.getPropertyValue('--'+k).trim()]));
                }""")
                assert palettes.setdefault(theme, colors) == colors
                for token in ("text", "text-muted", "accent", "green", "red", "amber", "purple"):
                    for surface in ("bg", "surface", "surface-2"):
                        assert _contrast(colors[token], colors[surface]) >= 4.5, (theme, token, surface)
                assert _contrast("#ffffff", colors["accent-fill"]) >= 4.5
                assert page.evaluate("getComputedStyle(document.body).colorScheme") == (
                    "light" if theme == "daylight" else "dark"
                )
                assert page.evaluate("getComputedStyle(document.querySelector('.card-thumb-stage')).backgroundColor") == "rgb(8, 10, 16)"
            page.keyboard.press("Escape")
            assert not page.locator("#themeDialog").is_visible()
            assert page.evaluate("document.activeElement.id") == "themeBtn"
            assert page.evaluate("window.originalCard === document.querySelector('.set-card')")
            assert page.input_value("#searchInput") == "unfinished search"
        assert len({palette["bg"] for palette in palettes.values()}) == len(THEMES)
        page.reload(wait_until="networkidle")
        assert root.get_attribute("data-ui-theme") == "daylight"
        assert page.evaluate("document.body.dataset.uiLayout") == "classic"


def test_keyboard_storage_fallback_and_cross_tab_sync(tmp_path):
    with _browser(tmp_path) as (page, url):
        page.goto(url, wait_until="networkidle")
        page.evaluate("localStorage.setItem('tg_archiver_ui_theme','constructor')")
        page.reload(wait_until="networkidle")
        assert page.evaluate("document.documentElement.dataset.uiTheme") == "graphite"
        other = page.context.new_page()
        other.goto(url, wait_until="networkidle")
        page.focus("#themeBtn")
        page.keyboard.press("Enter")
        page.keyboard.press("ArrowRight")
        other.wait_for_function("document.documentElement.dataset.uiTheme === 'midnight'", timeout=3000)
        other.evaluate("localStorage.removeItem('tg_archiver_ui_theme')")
        page.wait_for_function("document.documentElement.dataset.uiTheme === 'graphite'")
        page.add_init_script("""Object.defineProperty(window, 'localStorage', {
            get() { throw new DOMException('Storage disabled', 'SecurityError'); }
        })""")
        page.reload(wait_until="networkidle")
        page.click("#themeBtn")
        page.get_by_role("radio", name="Sakura").check()
        page.get_by_role("button", name="Close theme chooser").click()
        assert page.evaluate("document.documentElement.dataset.uiTheme") == "sakura"


def test_theme_chooser_phone_and_tablet(tmp_path):
    with _browser(tmp_path) as (page, url):
        page.goto(url, wait_until="networkidle")
        for width in (390, 660, 768, 980, 1024, 1280):
            page.set_viewport_size({"width": width, "height": 844})
            assert page.locator("#activeViewTitle").bounding_box()["width"] >= 40
            if page.locator("#mobileHeaderMoreBtn").is_visible():
                page.click("#mobileHeaderMoreBtn")
            page.click("#themeBtn")
            box = page.locator("#themeDialog").bounding_box()
            assert 0 <= box["x"] and box["x"] + box["width"] <= width
            page.get_by_role("radio", name="Fjord").check()
            page.keyboard.press("Escape")
            assert page.evaluate("document.documentElement.scrollWidth <= innerWidth")
            assert page.locator("#mobileHeaderMoreBtn").get_attribute("aria-expanded") == "false"
        page.set_viewport_size({"width": 390, "height": 844})
        page.click('#layoutModeSeg [data-layout="classic"]')
        page.click("#themeBtn")
        page.get_by_role("radio", name="Daylight").check()
        page.keyboard.press("Escape")
        assert page.evaluate("document.documentElement.scrollWidth <= innerWidth")
