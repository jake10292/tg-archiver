"""Async resolver for ouo.io and ouo.press short links (HTTP fast path + Playwright fallback)."""

from __future__ import annotations

import asyncio
import inspect
import re
import time
from typing import Any, Awaitable, Callable
from urllib.parse import urljoin, urlparse

import httpx
from bs4 import BeautifulSoup

from app.providers.base import (
    DEFAULT_BROWSER_HEADERS,
    DEFAULT_BROWSER_UA,
    has_interactive_captcha_marker,
    is_cloudflare_js_challenge,
    launch_playwright_browser,
)

OUO_HOSTS = {"ouo.io", "www.ouo.io", "ouo.press", "www.ouo.press"}
OUO_URL_RE = re.compile(
    r"https?://(?:www\.)?ouo\.(?:io|press)/(?:go/|xreallcygo/)?[A-Za-z0-9_-]{3,}(?:[?#][^\s\"'<>)\]]*)?",
    re.IGNORECASE,
)

_AD_POPUP_HOST_RE = re.compile(
    r"(doubleclick\.net|googlesyndication\.com|googleadservices\.com|adservice\.google|"
    r"popads\.net|popcash\.net|propellerads\.com|adsterra\.com|onclickads\.net|"
    r"acscdn\.com|richpush\.com|"
    r"googletagmanager\.com|google-analytics\.com|mc\.yandex\.ru)",
    re.IGNORECASE,
)
_META_REFRESH_RE = re.compile(
    r'<meta[^>]+http-equiv=["\']?refresh["\']?[^>]+content=["\'][^"\']*url=([^"\'>;\s]+)',
    re.IGNORECASE,
)


class OuoError(RuntimeError):
    """Base error raised when an ouo.io / ouo.press link cannot be resolved."""


class OuoCaptchaError(OuoError):
    """Raised when ouo.io / ouo.press presents an interactive CAPTCHA or Turnstile block."""


class _NeedPlaywrightFallback(Exception):
    """Internal signal to escalate from plain HTTP flow to headless browser fallback."""


def is_ouo_url(url: str) -> bool:
    """Return True if URL belongs to ouo.io or ouo.press."""
    try:
        parsed = urlparse((url or "").strip())
    except Exception:
        return False
    return parsed.scheme.lower() in {"http", "https"} and parsed.netloc.lower() in OUO_HOSTS


def normalize_ouo_url(url: str) -> str:
    """Normalize an ouo.io/ouo.press URL to `https://<host>/<slug>`."""
    raw = (url or "").strip()
    if not raw:
        return ""
    parsed = urlparse(raw)
    host = parsed.netloc.lower()
    if host.startswith("www."):
        host = host[4:]
    path = parsed.path or "/"
    for prefix in ("/xreallcygo/", "/go/"):
        if path.lower().startswith(prefix):
            path = "/" + path[len(prefix) :]
            break
    if not path.startswith("/"):
        path = "/" + path
    return f"https://{host}{path}"


def extract_ouo_urls(text: str) -> list[str]:
    """Extract unique ouo.io / ouo.press URLs from text."""
    seen: set[str] = set()
    out: list[str] = []
    for m in OUO_URL_RE.finditer(text or ""):
        raw = m.group(0).rstrip(".,);]>\"'")
        if raw and raw not in seen:
            seen.add(raw)
            out.append(raw)
    return out


def _extract_non_ouo_direct_link(html: str, base_url: str) -> str:
    """Inspect HTML for a direct off-site target URL (btn-main href or meta refresh)."""
    m_meta = _META_REFRESH_RE.search(html or "")
    if m_meta:
        cand = urljoin(base_url, m_meta.group(1).strip())
        if cand.startswith("http") and not is_ouo_url(cand):
            return cand
    soup = BeautifulSoup(html or "", "html.parser")
    for sel in ("a#btn-main[href]", "a.btn-main[href]"):
        tag = soup.select_one(sel)
        if tag and tag.get("href"):
            cand = urljoin(base_url, str(tag["href"]).strip())
            if cand.startswith("http") and not is_ouo_url(cand):
                return cand
    return ""


def _parse_ouo_form(html: str, current_url: str) -> tuple[str | None, dict[str, str]]:
    """Extract target form action and hidden/non-empty inputs from an ouo HTML page."""
    soup = BeautifulSoup(html or "", "html.parser")
    forms = soup.find_all("form")
    chosen = None
    for f in forms:
        action = str(f.get("action") or "")
        if "/go/" in action or "/xreallcygo/" in action or str(f.get("id") or "") == "form-captcha":
            chosen = f
            break
    if chosen is None and forms:
        chosen = forms[0]
    if chosen is None:
        return None, {}

    raw_action = str(chosen.get("action") or "").strip()
    if raw_action:
        action_url = urljoin(current_url, raw_action)
    else:
        parsed = urlparse(current_url)
        slug = parsed.path.strip("/").split("/")[-1]
        action_url = f"{parsed.scheme}://{parsed.netloc}/go/{slug}"

    payload: dict[str, str] = {}
    for inp in chosen.find_all("input"):
        name = str(inp.get("name") or "").strip()
        if not name:
            continue
        payload[name] = str(inp.get("value") or "")
    return action_url, payload


def _is_dead_ouo_page(html: str, status_code: int) -> bool:
    if status_code in (404, 410):
        return True
    low = (html or "").lower()
    return (
        "this link does not exist" in low
        or "link not found" in low
        or "page not found" in low
    )


def _describe_anti_bot_gate(html: str, status_code: int = 200, headers: Any = None) -> str:
    """Return specific reason string if response is gated by interactive CAPTCHA or Cloudflare challenge."""
    if headers:
        cf_mitigated = str(headers.get("cf-mitigated") or "").lower()
        if "challenge" in cf_mitigated:
            return f"HTTP {status_code} Cloudflare anti-bot gate (cf-mitigated: {cf_mitigated})"
    low = (html or "").lower()
    if "/cdn-cgi/challenge-platform" in low or "challenge-platform" in low:
        return f"HTTP {status_code} Cloudflare challenge-platform gate"
    if has_interactive_captcha_marker(html):
        return f"HTTP {status_code} interactive CAPTCHA / Turnstile gate"
    if is_cloudflare_js_challenge(html, status_code):
        return f"HTTP {status_code} Cloudflare JS check (Just a moment...)"
    return ""


async def _emit_ouo_log(log_cb: Callable[[str], Any] | None, msg: str) -> None:
    if not log_cb:
        return
    res = log_cb(msg)
    if inspect.isawaitable(res):
        await res


async def _resolve_ouo_http(
    url: str,
    *,
    client: httpx.AsyncClient,
    step_delay_sec: float,
    check_control: Callable[[], Awaitable[None]] | None,
) -> str:
    """Resolve ouo.io / ouo.press via fast HTTP GET + /go -> /xreallcygo POST flow."""
    current = normalize_ouo_url(url)

    if check_control:
        await check_control()

    resp = await client.get(current, headers=DEFAULT_BROWSER_HEADERS)
    for _ in range(4):
        if resp.status_code in (301, 302, 303, 307, 308):
            loc = resp.headers.get("location") or ""
            dest = urljoin(current, loc.strip())
            if dest.startswith("http") and not is_ouo_url(dest):
                return dest
            if dest and is_ouo_url(dest):
                current = dest
                resp = await client.get(current, headers=DEFAULT_BROWSER_HEADERS)
                continue
        break

    html = resp.text or ""
    if _is_dead_ouo_page(html, resp.status_code):
        raise OuoError(f"ouo link not found or expired ({url})")
    gate_reason = _describe_anti_bot_gate(html, resp.status_code, resp.headers)
    if gate_reason:
        raise OuoCaptchaError(f"Blocked by {gate_reason}; cannot bypass automatically.")

    direct = _extract_non_ouo_direct_link(html, current)
    if direct:
        return direct

    for step in range(4):
        if check_control:
            await check_control()
        action_url, form_data = _parse_ouo_form(html, current)
        if not action_url:
            raise _NeedPlaywrightFallback(
                f"ouo HTML form missing (HTTP {resp.status_code}); JS browser render required"
            )

        if step == 0 and step_delay_sec > 0:
            await asyncio.sleep(step_delay_sec)

        parsed_action = urlparse(action_url)
        origin = f"{parsed_action.scheme}://{parsed_action.netloc}"
        post_headers = {
            **DEFAULT_BROWSER_HEADERS,
            "Origin": origin,
            "Referer": current,
            "Content-Type": "application/x-www-form-urlencoded",
        }
        post_resp = await client.post(action_url, data=form_data, headers=post_headers)
        if post_resp.status_code in (301, 302, 303, 307, 308):
            loc = (post_resp.headers.get("location") or "").strip()
            dest = urljoin(action_url, loc)
            if dest.startswith("http") and not is_ouo_url(dest):
                return dest
            if dest and is_ouo_url(dest):
                current = dest
                resp2 = await client.get(current, headers=DEFAULT_BROWSER_HEADERS)
                if resp2.status_code in (301, 302, 303, 307, 308):
                    loc2 = urljoin(current, (resp2.headers.get("location") or "").strip())
                    if loc2.startswith("http") and not is_ouo_url(loc2):
                        return loc2
                html = resp2.text or ""
                gate2 = _describe_anti_bot_gate(html, resp2.status_code, resp2.headers)
                if gate2:
                    raise OuoCaptchaError(f"Blocked by {gate2}; cannot bypass automatically.")
                direct2 = _extract_non_ouo_direct_link(html, current)
                if direct2:
                    return direct2
                continue

        html = post_resp.text or ""
        if _is_dead_ouo_page(html, post_resp.status_code):
            raise OuoError(f"ouo link not found or expired ({url})")
        gate_post = _describe_anti_bot_gate(html, post_resp.status_code, post_resp.headers)
        if gate_post:
            raise OuoCaptchaError(f"Blocked by {gate_post}; cannot bypass automatically.")

        direct = _extract_non_ouo_direct_link(html, action_url)
        if direct:
            return direct
        current = action_url

    raise _NeedPlaywrightFallback("ouo HTTP POST flow did not yield a redirect")


async def _resolve_ouo_playwright(
    url: str,
    *,
    chromium_path: str = "",
    timeout_sec: float = 35.0,
    reason: str = "",
    log_cb: Callable[[str], Any] | None = None,
    check_control: Callable[[], Awaitable[None]] | None = None,
) -> str:
    """Resolve non-gated JS-rendered ouo.io/ouo.press pages via headless Playwright with ad/popup blocking."""
    from playwright.async_api import async_playwright

    async with async_playwright() as pw:
        browser, engine_name = await launch_playwright_browser(pw, chromium_path=chromium_path)
        why = f" ({reason})" if reason else ""
        await _emit_ouo_log(log_cb, f"[ouo] Falling back to {engine_name}{why} for {url}...")
        context = await browser.new_context(
            user_agent=DEFAULT_BROWSER_UA,
            viewport={"width": 1280, "height": 800},
        )
        page: Any = None

        async def _route_filter(route: Any) -> None:
            try:
                req_url = route.request.url
                host = urlparse(req_url).netloc.lower()
                if host and _AD_POPUP_HOST_RE.search(host):
                    await route.abort()
                    return
                await route.continue_()
            except Exception:
                pass

        try:
            page = await context.new_page()

            # Register popup blocker AFTER main `page` is created and never close `page` itself.
            def _close_popup(popup_page: Any) -> None:
                if popup_page is page:
                    return

                async def _safe_close() -> None:
                    try:
                        if hasattr(popup_page, "is_closed") and popup_page.is_closed():
                            return
                        await popup_page.close()
                    except Exception:
                        pass

                asyncio.create_task(_safe_close())

            context.on("page", _close_popup)
            await page.route("**/*", _route_filter)
            await page.goto(
                url,
                wait_until="domcontentloaded",
                timeout=int(min(timeout_sec, 25.0) * 1000),
            )

            initial_host = urlparse(url).netloc.lower().removeprefix("www.")
            deadline = time.monotonic() + max(10.0, timeout_sec)
            while time.monotonic() < deadline:
                if check_control:
                    await check_control()
                if hasattr(page, "is_closed") and page.is_closed():
                    raise OuoError(f"Playwright page closed unexpectedly while resolving {url}")

                cur_url = str(page.url or "").strip()
                cur_host = urlparse(cur_url).netloc.lower().removeprefix("www.")
                if (
                    cur_url.startswith("http")
                    and not is_ouo_url(cur_url)
                    and cur_host
                    and cur_host != initial_host
                ):
                    return cur_url

                html = await page.content()
                if _is_dead_ouo_page(html, 200):
                    raise OuoError(f"ouo link not found or expired ({url})")
                gate_pw = _describe_anti_bot_gate(html, 200)
                if gate_pw:
                    raise OuoCaptchaError(f"Blocked by {gate_pw}; cannot bypass automatically.")

                direct = _extract_non_ouo_direct_link(html, cur_url)
                if direct:
                    return direct

                # Click ouo's own countdown/navigation button (#btn-main or go/xreallcygo form submit)
                for sel in (
                    "#btn-main:not([disabled])",
                    "form[action*='/go/'] button[type='submit']:not([disabled])",
                    "form[action*='/xreallcygo/'] button[type='submit']:not([disabled])",
                    "button#btn-main",
                ):
                    try:
                        loc = page.locator(sel).first
                        if await loc.count() > 0 and await loc.is_visible() and await loc.is_enabled():
                            await loc.click(timeout=2000)
                            break
                    except Exception:
                        continue

                await asyncio.sleep(0.6)

            raise OuoError(f"Timed out resolving ouo link after {int(timeout_sec)}s: {url}")
        finally:
            try:
                if page is not None and (not hasattr(page, "is_closed") or not page.is_closed()):
                    try:
                        await page.unroute("**/*", _route_filter)
                    except Exception:
                        pass
                await context.close()
            except Exception:
                pass
            try:
                await browser.close()
            except Exception:
                pass


async def resolve_ouo_link(
    url: str,
    *,
    chromium_path: str = "",
    timeout_sec: float = 35.0,
    step_delay_sec: float = 1.2,
    browser_fallback: bool = True,
    client: httpx.AsyncClient | None = None,
    log_cb: Callable[[str], Any] | None = None,
    check_control: Callable[[], Awaitable[None]] | None = None,
) -> str:
    """Resolve an ouo.io / ouo.press short link to its destination URL."""
    raw = (url or "").strip()
    if not is_ouo_url(raw):
        return raw

    owns_client = client is None
    active_client = client or httpx.AsyncClient(
        headers=DEFAULT_BROWSER_HEADERS,
        follow_redirects=False,
        timeout=httpx.Timeout(min(timeout_sec, 25.0), connect=15.0),
    )
    try:
        return await _resolve_ouo_http(
            raw,
            client=active_client,
            step_delay_sec=step_delay_sec,
            check_control=check_control,
        )
    except OuoCaptchaError as exc:
        await _emit_ouo_log(log_cb, f"[ouo] {exc}")
        raise
    except _NeedPlaywrightFallback as exc:
        if not browser_fallback:
            raise OuoError(str(exc)) from exc
        return await _resolve_ouo_playwright(
            normalize_ouo_url(raw),
            chromium_path=chromium_path,
            timeout_sec=timeout_sec,
            reason=str(exc),
            log_cb=log_cb,
            check_control=check_control,
        )
    except httpx.HTTPError as exc:
        if not browser_fallback:
            raise OuoError(f"HTTP error resolving ouo link: {exc}") from exc
        reason = f"HTTP error: {type(exc).__name__}: {exc}"
        return await _resolve_ouo_playwright(
            normalize_ouo_url(raw),
            chromium_path=chromium_path,
            timeout_sec=timeout_sec,
            reason=reason,
            log_cb=log_cb,
            check_control=check_control,
        )
    finally:
        if owns_client:
            await active_client.aclose()
