"""MediaFire file & recursive folder downloader (API 1.5 + curl_cffi TLS impersonation + Playwright/proxy resilience)."""

from __future__ import annotations

import asyncio
import base64
import random
import re
from collections import deque
from contextlib import asynccontextmanager
from dataclasses import dataclass
from pathlib import Path
from typing import Any, AsyncIterator, Awaitable, Callable
from urllib.parse import parse_qs, unquote, urlparse, urlunparse

import httpx
from bs4 import BeautifulSoup

try:
    from curl_cffi.requests import AsyncSession as _CurlAsyncSession
except ImportError:  # pragma: no cover
    _CurlAsyncSession = None  # type: ignore[assignment]

from app.archiver_core import (
    check_disk_guard_or_raise,
    clean_dir,
    parse_multipart_volume_name,
)
from app.config import Settings
from app.disk_reservations import DiskReservation
from app.job_control import check_disk_headroom
from app.providers.base import (
    DEFAULT_BROWSER_HEADERS,
    AuthSchema,
    BaseSiteProvider,
    FieldSchema,
    JobContext,
    ProviderSchema,
    clean_rel_segment,
    flush_staged_dir_bundle,
    format_creator_tags,
    has_interactive_captcha_marker,
    is_cloudflare_js_challenge,
    launch_playwright_browser,
    partition_items_by_bytes,
    sanitize_folder_name,
    stream_http_download,
)
from app.providers.ouo import OUO_URL_RE, is_ouo_url, resolve_ouo_link
from app.telegram_smart import extract_smart_creator_metadata, merge_tag_strings

MEDIAFIRE_HOSTS = {"mediafire.com", "www.mediafire.com", "m.mediafire.com"}
MEDIAFIRE_URL_RE = re.compile(
    r"https?://(?:www\.|m\.)?mediafire\.com/(?:(?:file|file_premium|view|download|folder)/[A-Za-z0-9,_-]+(?:/[^\s\"'<>)\]]*)?|\?[A-Za-z0-9]{10,}[^\s\"'<>)\]]*)",
    re.IGNORECASE,
)
_DIRECT_DOWNLOAD_RE = re.compile(
    r"https?://download\d*\.mediafire\.com/[^\s\"'<>\\]+",
    re.IGNORECASE,
)
_MEDIAFIRE_DEFAULT_DELAY_RANGE = (1.5, 3.5)

_CURL_BROWSER_HEADERS: dict[str, str] = {
    "Accept": "text/html,application/xhtml+xml,application/xml;q=0.9,image/avif,image/webp,*/*;q=0.8",
    "Accept-Language": "en-US,en;q=0.9",
    "Upgrade-Insecure-Requests": "1",
}


class MediaFireError(RuntimeError):
    """Base error for MediaFire resolution and download failures."""


class MediaFireBlockedError(MediaFireError):
    """Raised when MediaFire presents Cloudflare or an interactive CAPTCHA."""


@dataclass(frozen=True)
class MediaFireTarget:
    raw_url: str
    kind: str  # "file" | "folder"
    key: str
    normalized_url: str
    slug: str = ""


@dataclass(frozen=True)
class MediaFireFile:
    quickkey: str
    filename: str
    rel_path: str
    size_bytes: int
    view_url: str
    password_protected: bool = False


def _normalize_archive_filename(raw_name: str) -> str:
    """Decode percent-encoded archive/folder names (including double-encoded MediaFire slugs)."""
    text = (raw_name or "").strip()
    for _ in range(2):
        if not re.search(r"%[0-9A-Fa-f]{2}", text):
            break
        decoded = unquote(text)
        if decoded == text:
            break
        text = decoded
    return clean_rel_segment(text)


def _archive_part_sort_key(item: MediaFireFile) -> tuple[int, str]:
    info = parse_multipart_volume_name(item.filename)
    if info is None:
        return (0, item.filename.lower())
    if info.kind == "zip_old" and info.is_primary:
        return (0, item.filename.lower())
    return (info.part_num, item.filename.lower())


@dataclass
class MediaFireDownloadUnit:
    items: list[tuple[MediaFireTarget, MediaFireFile, str]]
    rep_target: MediaFireTarget
    rep_title: str
    label: str
    custom_title: str
    set_group_key: str
    is_archive: bool
    is_multipart: bool
    total_bytes: int
    wave_suffix: str = ""


def group_mediafire_download_units(
    file_items: list[tuple[MediaFireTarget, MediaFireFile, str]],
    *,
    custom_title: str = "",
    max_wave_bytes: int = 0,
    max_wave_files: int = 120,
) -> list[MediaFireDownloadUnit]:
    """Group multi-part split archives together and partition loose media per folder into disk-safe units."""
    if not file_items:
        return []

    buckets: dict[tuple[str, ...], list[tuple[MediaFireTarget, MediaFireFile, str]]] = {}
    for pair in file_items:
        target, mf_file, _parent_title = pair
        if target.kind == "folder":
            rel_dir = "/".join(mf_file.rel_path.split("/")[:-1]) if "/" in mf_file.rel_path else ""
            scope_key = f"folder:{target.key}:{rel_dir.lower()}"
        else:
            scope_key = "direct"

        mp = parse_multipart_volume_name(mf_file.filename)
        if mp is not None:
            bkey: tuple[str, ...] = ("archive", scope_key, mp.group_key)
        else:
            bkey = ("loose", scope_key)
        buckets.setdefault(bkey, []).append(pair)

    total_buckets = len(buckets)
    units: list[MediaFireDownloadUnit] = []
    for bkey, group_items in buckets.items():
        kind = bkey[0]
        rep_target, first_item, rep_title = group_items[0]
        if kind == "archive":
            ordered = sorted(group_items, key=lambda p: _archive_part_sort_key(p[1]))
            mp_first = parse_multipart_volume_name(ordered[0][1].filename)
            stem_label = (mp_first.stem if mp_first else "") or Path(ordered[0][1].filename).stem or rep_title
            rel_parts = [p for p in ordered[0][1].rel_path.split("/")[:-1] if p]
            is_multi = len(ordered) > 1 or bool(
                mp_first and (mp_first.kind in {"rar_part", "split_7z", "split_zip_num"} or mp_first.is_continuation_ext)
            )
            if total_buckets == 1:
                unit_label = (
                    custom_title
                    or (stem_label if is_multi else "")
                    or (rep_title if rep_target.kind == "folder" else stem_label)
                    or f"mediafire_{rep_target.key}"
                )
                eff_custom = custom_title
                set_gk = f"mediafire:{rep_target.key}"
            else:
                if rel_parts and rel_parts[-1].lower() not in stem_label.lower():
                    unit_label = f"{rel_parts[-1]} - {stem_label}"
                else:
                    unit_label = stem_label
                eff_custom = (
                    f"{custom_title} - {unit_label}"
                    if (custom_title and unit_label and custom_title.lower() not in unit_label.lower())
                    else custom_title
                )
                set_gk = f"mediafire:{rep_target.key}:{ordered[0][1].quickkey}:{mp_first.group_key if mp_first else stem_label.lower()}"

            units.append(
                MediaFireDownloadUnit(
                    items=ordered,
                    rep_target=rep_target,
                    rep_title=rep_title,
                    label=unit_label,
                    custom_title=eff_custom,
                    set_group_key=set_gk,
                    is_archive=True,
                    is_multipart=is_multi,
                    total_bytes=sum(max(0, int(p[1].size_bytes or 0)) for p in ordered),
                )
            )
            continue

        waves = partition_items_by_bytes(
            group_items,
            lambda pair: pair[1].size_bytes,
            max_wave_bytes=max_wave_bytes,
            max_wave_files=max_wave_files,
        )
        base_gk = (
            f"mediafire:{rep_target.key}"
            if total_buckets == 1
            else f"mediafire:{rep_target.key}:{bkey[1]}"
        )
        rel_parts = [p for p in first_item.rel_path.split("/")[:-1] if p]
        loose_label = (
            custom_title
            or (rel_parts[-1] if rel_parts else "")
            or (rep_title if rep_target.kind == "folder" else "")
            or Path(first_item.filename).stem
            or f"mediafire_{rep_target.key}"
        )
        eff_custom = (
            custom_title
            if (not custom_title or total_buckets == 1 or custom_title.lower() in loose_label.lower())
            else f"{custom_title} - {loose_label}"
        )
        for w_i, wave in enumerate(waves, start=1):
            wave_sfx = f"Part {w_i}/{len(waves)}" if len(waves) > 1 else ""
            units.append(
                MediaFireDownloadUnit(
                    items=wave,
                    rep_target=rep_target,
                    rep_title=rep_title,
                    label=loose_label,
                    custom_title=eff_custom,
                    set_group_key=base_gk,
                    is_archive=False,
                    is_multipart=False,
                    total_bytes=sum(max(0, int(p[1].size_bytes or 0)) for p in wave),
                    wave_suffix=wave_sfx,
                )
            )

    return units


class _CurlStreamResponse:
    """Async httpx-compatible wrapper around a streaming curl_cffi response."""

    def __init__(self, resp: Any) -> None:
        self._resp = resp
        self.status_code: int = int(getattr(resp, "status_code", 0) or 0)
        self.headers = resp.headers
        self.url = str(getattr(resp, "url", "") or "")

    async def aread(self) -> bytes:
        return await self._resp.acontent()

    async def aiter_bytes(self, chunk_size: int = 256 * 1024) -> AsyncIterator[bytes]:
        async for chunk in self._resp.aiter_content(chunk_size=chunk_size):
            if chunk:
                yield chunk


class MediaFireCurlSession:
    """AsyncSession(impersonate='chrome') adapter supporting get(), stream(), cookie sync, and scoped proxy."""

    def __init__(self, *, proxy_url: str = "", timeout: float = 45.0) -> None:
        if _CurlAsyncSession is None:
            raise RuntimeError("curl_cffi is not installed.")
        self.proxy_url = (proxy_url or "").strip()
        init_kw: dict[str, Any] = {
            "impersonate": "chrome",
            "headers": dict(_CURL_BROWSER_HEADERS),
            "allow_redirects": True,
            "timeout": timeout,
        }
        if self.proxy_url:
            init_kw["proxy"] = self.proxy_url
            init_kw["trust_env"] = False
        self._session = _CurlAsyncSession(**init_kw)

    async def __aenter__(self) -> MediaFireCurlSession:
        await self._session.__aenter__()
        return self

    async def __aexit__(self, exc_type: Any, exc: Any, tb: Any) -> None:
        await self._session.__aexit__(exc_type, exc, tb)

    async def get(
        self,
        url: str,
        *,
        params: dict[str, Any] | None = None,
        headers: dict[str, str] | None = None,
        follow_redirects: bool = True,
    ) -> Any:
        # Preserve curl_cffi's Chrome-synchronized User-Agent unless explicitly non-browser
        req_headers = {
            k: v
            for k, v in (headers or {}).items()
            if k.lower() != "user-agent"
        }
        return await self._session.get(
            url,
            params=params,
            headers=req_headers or None,
            allow_redirects=follow_redirects,
        )

    @asynccontextmanager
    async def stream(
        self,
        method: str,
        url: str,
        *,
        headers: dict[str, str] | None = None,
    ) -> AsyncIterator[_CurlStreamResponse]:
        req_headers = {
            k: v
            for k, v in (headers or {}).items()
            if k.lower() != "user-agent"
        }
        async with self._session.stream(
            method,
            url,
            headers=req_headers or None,
            allow_redirects=True,
            timeout=120.0,
        ) as resp:
            yield _CurlStreamResponse(resp)

    def inject_cookies(self, cookies: list[dict[str, Any]]) -> None:
        for c in cookies or []:
            name = str(c.get("name") or "").strip()
            val = str(c.get("value") or "")
            domain = str(c.get("domain") or "").strip()
            if name:
                try:
                    self._session.cookies.set(name, val, domain=domain or ".mediafire.com")
                except Exception:
                    pass


def create_mediafire_session(
    settings: Settings | None = None,
    *,
    force_no_proxy: bool = False,
) -> Any:
    """Create a MediaFire HTTP session preferring curl_cffi Chrome TLS impersonation + scoped proxy."""
    proxy_url = "" if force_no_proxy else ((getattr(settings, "mediafire_proxy_url", "") or "").strip() if settings else "")
    if _CurlAsyncSession is not None:
        return MediaFireCurlSession(proxy_url=proxy_url)
    kw: dict[str, Any] = {
        "headers": DEFAULT_BROWSER_HEADERS,
        "follow_redirects": True,
        "timeout": httpx.Timeout(connect=20.0, read=60.0, write=30.0, pool=10.0),
    }
    if proxy_url:
        kw["proxy"] = proxy_url
        kw["trust_env"] = False
    return httpx.AsyncClient(**kw)


class _MediaFirePlaywrightSession:
    """Reusable Playwright browser context per job to retain Cloudflare cookies without re-launching."""

    def __init__(self, *, chromium_path: str = "", proxy_url: str = "") -> None:
        self.chromium_path = chromium_path
        self.proxy_url = (proxy_url or "").strip()
        self._pw_cm: Any = None
        self._pw: Any = None
        self._browser: Any = None
        self._context: Any = None

    async def _ensure_context(self) -> Any:
        if self._context is not None:
            return self._context
        from playwright.async_api import async_playwright

        self._pw_cm = async_playwright()
        self._pw = await self._pw_cm.__aenter__()
        self._browser, _kind = await launch_playwright_browser(
            self._pw,
            chromium_path=self.chromium_path,
            proxy_url=self.proxy_url,
        )
        self._context = await self._browser.new_context(
            user_agent=DEFAULT_BROWSER_HEADERS["User-Agent"],
            locale="en-US",
        )
        return self._context

    async def fetch_html(self, target_url: str) -> tuple[str, str, int, list[dict[str, Any]]]:
        """Open target_url in persistent context; abort immediately on interactive CAPTCHA gates."""
        ctx = await self._ensure_context()
        page = await ctx.new_page()
        try:
            async def _abort_noise(route: Any) -> None:
                if route.request.resource_type in {"image", "media", "font", "stylesheet"}:
                    try:
                        await route.abort()
                        return
                    except Exception:
                        pass
                try:
                    await route.continue_()
                except Exception:
                    pass

            await page.route("**/*", _abort_noise)
            resp = await page.goto(target_url, wait_until="domcontentloaded", timeout=25000)
            status = int(resp.status) if resp is not None else 200
            html = await page.content()
            if has_interactive_captcha_marker(html):
                raise MediaFireBlockedError(
                    f"MediaFire blocked by interactive Turnstile/CAPTCHA: {target_url}"
                )
            # Only perform brief passive settle if no #downloadButton yet and not JS/CAPTCHA locked
            if "#downloadButton" in html or "downloadButton" in html:
                pass
            elif is_cloudflare_js_challenge(html, status):
                raise MediaFireBlockedError(
                    f"MediaFire blocked by Cloudflare HTTP {status} challenge (configure MEDIAFIRE_PROXY_URL if persistent): {target_url}"
                )
            cookies = await ctx.cookies()
            return html, page.url, status, list(cookies or [])
        finally:
            try:
                await page.close()
            except Exception:
                pass

    async def close(self) -> None:
        if self._context is not None:
            try:
                await self._context.close()
            except Exception:
                pass
            self._context = None
        if self._browser is not None:
            try:
                await self._browser.close()
            except Exception:
                pass
            self._browser = None
        if self._pw_cm is not None:
            try:
                await self._pw_cm.__aexit__(None, None, None)
            except Exception:
                pass
            self._pw_cm = None
            self._pw = None


def is_mediafire_url(url: str) -> bool:
    """Return True if URL belongs to mediafire.com."""
    try:
        parsed = urlparse((url or "").strip())
    except Exception:
        return False
    return parsed.scheme.lower() in {"http", "https"} and parsed.netloc.lower() in MEDIAFIRE_HOSTS


def _strip_mediafire_check_query(raw_url: str) -> str:
    """Remove Cloudflare/MediaFire `?action=check` query params cleanly from a URL."""
    text = (raw_url or "").strip()
    if not text:
        return text
    has_scheme = text.startswith(("http://", "https://"))
    candidate = text if has_scheme else f"https://{text}"
    try:
        parsed = urlparse(candidate)
    except Exception:
        return text
    if not parsed.query:
        return text
    kept_parts = [p for p in parsed.query.split("&") if p and not p.lower().startswith("action=")]
    rebuilt = urlunparse(parsed._replace(query="&".join(kept_parts)))
    if not has_scheme and rebuilt.startswith("https://"):
        return rebuilt[len("https://") :]
    return rebuilt


def canonicalize_mediafire_file_url(raw_url: str, *, quick_key: str = "") -> str:
    """Canonicalize any MediaFire file URL (including double-encoded/Unicode slugs) to `/file/<quick_key>/file`."""
    qk = (quick_key or "").strip()
    if not qk:
        qk = extract_mediafire_quick_key(raw_url)
    if qk:
        return f"https://www.mediafire.com/file/{qk}/file"
    return _strip_mediafire_check_query(raw_url)


def extract_mediafire_inputs(raw_text: str) -> list[str]:
    """Extract ordered unique MediaFire, ouo.io/ouo.press URLs from text."""
    combined = re.compile(
        f"(?:{MEDIAFIRE_URL_RE.pattern})|(?:{OUO_URL_RE.pattern})",
        re.IGNORECASE,
    )
    seen: set[str] = set()
    out: list[str] = []
    for m in combined.finditer(raw_text or ""):
        url = m.group(0).rstrip(".,);]>\"'")
        if url and is_mediafire_url(url):
            url = _strip_mediafire_check_query(url)
        if url and url not in seen:
            seen.add(url)
            out.append(url)
    return out


def parse_mediafire_url(raw_url: str) -> MediaFireTarget:
    """Parse and normalize a MediaFire file or folder URL (canonicalizing files to `/file/<quick_key>/file`)."""
    text = (raw_url or "").strip()
    if not text:
        raise ValueError("Empty MediaFire URL.")
    if not text.startswith(("http://", "https://")):
        text = f"https://{text}"
    text = _strip_mediafire_check_query(text)

    parsed = urlparse(text)
    host = (parsed.netloc or "").lower()
    if host not in MEDIAFIRE_HOSTS:
        raise ValueError(f"Not a MediaFire URL: {raw_url}")

    parts = [p for p in parsed.path.split("/") if p]
    if parts and parts[0].lower() == "folder":
        if len(parts) < 2 or not parts[1]:
            raise ValueError(f"Missing folder key in MediaFire URL: {raw_url}")
        key = parts[1].split(",")[0].strip()
        slug = _normalize_archive_filename(parts[2]) if len(parts) >= 3 else ""
        return MediaFireTarget(
            raw_url=raw_url,
            kind="folder",
            key=key,
            normalized_url=f"https://www.mediafire.com/folder/{key}/{slug}".rstrip("/"),
            slug=slug,
        )

    if parts and parts[0].lower() in {"file", "file_premium", "view", "download"}:
        if len(parts) < 2 or not parts[1]:
            raise ValueError(f"Missing file key in MediaFire URL: {raw_url}")
        key = parts[1].strip()
        raw_slug = parts[2] if len(parts) >= 3 else "file"
        slug = "file" if raw_slug == "file" else _normalize_archive_filename(raw_slug)
        return MediaFireTarget(
            raw_url=raw_url,
            kind="file",
            key=key,
            normalized_url=f"https://www.mediafire.com/file/{key}/file",
            slug="" if slug == "file" else slug,
        )

    # Legacy query form: https://www.mediafire.com/?<quickkey>
    qs = parse_qs(parsed.query, keep_blank_values=True)
    for k, vals in qs.items():
        if re.fullmatch(r"[A-Za-z0-9]{10,}", k) and not vals[0]:
            return MediaFireTarget(
                raw_url=raw_url,
                kind="file",
                key=k,
                normalized_url=f"https://www.mediafire.com/file/{k}/file",
                slug="",
            )

    raise ValueError(f"Unrecognized MediaFire URL format: {raw_url}")


def extract_mediafire_quick_key(url: str) -> str:
    """Return quick_key for a MediaFire file/download/view URL, or empty string for folders/other URLs."""
    try:
        t = parse_mediafire_url(url)
        return t.key if t.kind == "file" else ""
    except Exception:
        return ""


def _decode_scrambled_url(encoded: str) -> str:
    raw = (encoded or "").strip()
    if not raw:
        return ""
    if raw.startswith(("http://", "https://")):
        return raw
    try:
        decoded = base64.b64decode(raw + "=" * ((4 - len(raw) % 4) % 4)).decode("utf-8", errors="ignore").strip()
        return decoded if decoded.startswith(("http://", "https://")) else ""
    except Exception:
        return ""


def _parse_int(val: Any) -> int:
    try:
        return max(0, int(val or 0))
    except (TypeError, ValueError):
        return 0


def _merge_mediafire_headers(client: Any, extra: dict[str, str] | None = None) -> dict[str, str]:
    base = dict(_CURL_BROWSER_HEADERS if isinstance(client, MediaFireCurlSession) else DEFAULT_BROWSER_HEADERS)
    if extra:
        base.update(extra)
    return base


async def fetch_mediafire_file_info(
    quick_key: str,
    *,
    client: Any,
) -> dict[str, Any] | None:
    """Query MediaFire public API 1.5 file/get_info.php for filename, size_bytes, and existence check."""
    if not quick_key:
        return None
    url = "https://www.mediafire.com/api/1.5/file/get_info.php"
    try:
        resp = await client.get(
            url,
            params={"quick_key": quick_key, "response_format": "json"},
            headers=_merge_mediafire_headers(client),
        )
        if getattr(resp, "status_code", 0) >= 400:
            # Non-API 404/challenge falls back cleanly to HTML scraping
            return None
        data = (resp.json() or {}).get("response") or {}
    except Exception:
        return None

    res = str(data.get("result") or "").strip()
    if res == "Success":
        info = data.get("file_info") or {}
        if not isinstance(info, dict):
            return None
        raw_name = str(info.get("filename") or "").strip()
        return {
            "quickkey": str(info.get("quickkey") or quick_key).strip(),
            "filename": _normalize_archive_filename(raw_name) if raw_name else "",
            "size_bytes": _parse_int(info.get("size")),
            "password_protected": str(info.get("password_protected") or "").lower() == "yes",
            "ready": str(info.get("ready") or "").lower(),
        }

    if res == "Error":
        msg = str(data.get("message") or data.get("error") or "").strip()
        low = msg.lower()
        code = str(data.get("error") or "")
        if code in {"110", "111", "112", "113"} or any(
            k in low for k in ("unknown or invalid quickkey", "invalid quickkey", "removed", "deleted", "not found", "does not exist")
        ):
            raise MediaFireError(f"MediaFire file unavailable or deleted ({quick_key}): {msg or code}")
    return None


async def _fetch_folder_info(folder_key: str, *, client: Any) -> str:
    """Fetch human-readable folder name via MediaFire API."""
    url = "https://www.mediafire.com/api/1.5/folder/get_info.php"
    try:
        resp = await client.get(
            url,
            params={"folder_key": folder_key, "response_format": "json"},
            headers=_merge_mediafire_headers(client),
        )
        data = (resp.json() or {}).get("response") or {}
        if data.get("result") == "Success":
            folder_info = data.get("folder_info") or {}
            return str(folder_info.get("name") or "").strip()
    except Exception:
        pass
    return ""


async def list_mediafire_folder(
    target: MediaFireTarget,
    *,
    client: Any,
    check_control: Callable[[], Awaitable[None]] | None = None,
) -> tuple[str, list[MediaFireFile]]:
    """Recursively enumerate files inside a public MediaFire folder."""
    folder_name = await _fetch_folder_info(target.key, client=client) or target.slug or f"mediafire_{target.key}"
    collected: list[MediaFireFile] = []
    visited: set[str] = set()
    queue: deque[tuple[str, tuple[str, ...]]] = deque([(target.key, ())])

    content_url = "https://www.mediafire.com/api/1.5/folder/get_content.php"
    while queue:
        if check_control:
            await check_control()
        fkey, prefix = queue.popleft()
        if fkey in visited:
            continue
        visited.add(fkey)

        for content_type in ("files", "folders"):
            chunk = 1
            while True:
                if check_control:
                    await check_control()
                resp = await client.get(
                    content_url,
                    params={
                        "folder_key": fkey,
                        "content_type": content_type,
                        "response_format": "json",
                        "chunk": str(chunk),
                    },
                    headers=_merge_mediafire_headers(client),
                )
                if getattr(resp, "status_code", 0) >= 400:
                    raise MediaFireError(f"MediaFire folder HTTP {resp.status_code} ({fkey})")
                payload = (resp.json() or {}).get("response") or {}
                if payload.get("result") != "Success":
                    msg = str(payload.get("message") or payload.get("error") or "Folder unavailable")
                    if chunk == 1 and content_type == "files" and fkey == target.key:
                        raise MediaFireError(f"MediaFire folder error ({target.key}): {msg}")
                    break

                fc = payload.get("folder_content") or {}
                if content_type == "files":
                    for item in list(fc.get("files") or []):
                        qk = str(item.get("quickkey") or "").strip()
                        if not qk:
                            continue
                        fname = _normalize_archive_filename(str(item.get("filename") or qk))
                        size_bytes = _parse_int(item.get("size"))
                        links = item.get("links") or {}
                        raw_view_url = str(
                            links.get("normal_download")
                            or f"https://www.mediafire.com/file/{qk}/file"
                        )
                        view_url = canonicalize_mediafire_file_url(raw_view_url, quick_key=qk)
                        pw_prot = str(item.get("password_protected") or "").lower() == "yes"
                        rel_path = "/".join((*prefix, fname)) if prefix else fname
                        collected.append(
                            MediaFireFile(
                                quickkey=qk,
                                filename=fname,
                                rel_path=rel_path,
                                size_bytes=size_bytes,
                                view_url=view_url,
                                password_protected=pw_prot,
                            )
                        )
                else:
                    for sub in list(fc.get("folders") or []):
                        sub_key = str(sub.get("folderkey") or "").strip()
                        if not sub_key or sub_key in visited:
                            continue
                        sub_name = _normalize_archive_filename(str(sub.get("name") or sub_key))
                        queue.append((sub_key, (*prefix, sub_name)))

                if str(fc.get("more_chunks") or "").lower() != "yes":
                    break
                chunk += 1

    return folder_name, collected


def _extract_direct_link_from_html(
    html: str,
    target_url: str,
    *,
    fallback_name: str = "",
) -> tuple[str, str]:
    """Extract (direct_url, clean_filename) from MediaFire HTML landing page."""
    soup = BeautifulSoup(html or "", "html.parser")
    btn = soup.select_one("#downloadButton")
    direct_url = ""
    if btn is not None:
        raw_href = str(btn.get("href") or "").strip()
        scrambled = str(btn.get("data-scrambled-url") or "").strip()
        if raw_href.startswith(("http://", "https://")):
            direct_url = raw_href
        elif scrambled:
            direct_url = _decode_scrambled_url(scrambled)
        if not direct_url and raw_href and not raw_href.startswith(("#", "javascript:")):
            decoded_href = _decode_scrambled_url(raw_href)
            if decoded_href:
                direct_url = decoded_href

    if not direct_url:
        m_dl = _DIRECT_DOWNLOAD_RE.search(html or "")
        if m_dl:
            direct_url = m_dl.group(0).strip().rstrip("\\\"'")

    if not direct_url:
        raise MediaFireError(f"Could not find MediaFire direct download URL on {target_url}")

    fname = ""
    lbl = soup.select_one(".dl-btn-label")
    if lbl is not None:
        fname = str(lbl.get("title") or lbl.get_text(" ", strip=True) or "").strip()
    if not fname and fallback_name and fallback_name != "file":
        fname = fallback_name
    if not fname:
        path_tail = unquote(Path(urlparse(direct_url).path).name)
        if path_tail:
            fname = path_tail
    if not fname:
        fname = fallback_name or "mediafire_download"
    return direct_url, _normalize_archive_filename(fname)


def _check_mediafire_html_errors(
    html: str,
    status_code: int,
    target_url: str,
    headers: Any = None,
) -> None:
    """Raise specific MediaFireError or MediaFireBlockedError for deleted, password, CAPTCHA, or CF gates."""
    if status_code in (404, 410):
        raise MediaFireError(f"MediaFire file not found or removed (HTTP {status_code}): {target_url}")

    low = (html or "").lower()
    if any(
        marker in low
        for marker in (
            "invalid or deleted file",
            "file you attempted to download is an invalid",
            "file removed for violation",
            "this file does not exist",
        )
    ):
        raise MediaFireError(f"MediaFire link expired or deleted: {target_url}")

    if 'name="downloadp"' in low or "enter password to unlock this file" in low:
        raise MediaFireError(f"MediaFire file page requires a MediaFire download password: {target_url}")

    if has_interactive_captcha_marker(html):
        raise MediaFireBlockedError(
            f"MediaFire blocked by interactive Turnstile/CAPTCHA (cannot automate CAPTCHA): {target_url}"
        )

    cf_mitigated = str((headers or {}).get("cf-mitigated") or "").lower() if headers else ""
    if "challenge" in cf_mitigated or is_cloudflare_js_challenge(html, status_code):
        raise MediaFireBlockedError(
            f"MediaFire blocked by Cloudflare HTTP {status_code} challenge: {target_url}"
        )

    if status_code in (403, 429, 503):
        raise MediaFireBlockedError(
            f"MediaFire HTTP {status_code} rate-limit / firewall challenge: {target_url}"
        )

    if status_code >= 400:
        raise MediaFireError(f"MediaFire HTTP {status_code}: {target_url}")


async def resolve_mediafire_file(
    target_url: str,
    *,
    client: Any,
    fallback_name: str = "",
    expected_size_hint: int = 0,
    settings: Settings | None = None,
    pw_session: _MediaFirePlaywrightSession | None = None,
    enable_playwright_fallback: bool | None = None,
    retry_backoff_base: float = 1.0,
    check_control: Callable[[], Awaitable[None]] | None = None,
    lookup_jitter_range: tuple[float, float] | None = None,
) -> tuple[str, str, int]:
    """Fetch API 1.5 metadata + MediaFire file page and extract (direct_url, filename, size_bytes)."""
    if lookup_jitter_range is not None:
        j_min, j_max = lookup_jitter_range
        if j_max > 0:
            j_delay = random.uniform(max(0.0, j_min), max(j_min, j_max))
            if j_delay > 0:
                await asyncio.sleep(j_delay)
                if check_control:
                    await check_control()
    api_name = ""
    api_size = _parse_int(expected_size_hint)
    qk = extract_mediafire_quick_key(target_url)
    fetch_url = canonicalize_mediafire_file_url(target_url, quick_key=qk)
    if qk and (not fallback_name or fallback_name == "file" or fallback_name.startswith("mediafire_") or api_size <= 0):
        info = await fetch_mediafire_file_info(qk, client=client)
        if info:
            if info.get("password_protected"):
                raise MediaFireError(
                    f"MediaFire file '{info.get('filename') or qk}' requires a MediaFire download password."
                )
            api_name = _normalize_archive_filename(str(info.get("filename") or "").strip()) if info.get("filename") else ""
            api_size = api_size or _parse_int(info.get("size_bytes"))

    eff_fallback = api_name or fallback_name
    allow_pw = (
        bool(enable_playwright_fallback)
        if enable_playwright_fallback is not None
        else isinstance(client, MediaFireCurlSession)
    )

    last_block_exc: MediaFireBlockedError | None = None
    max_attempts = 2
    for attempt in range(max_attempts):
        if check_control:
            await check_control()
        resp = await client.get(
            fetch_url,
            headers=_merge_mediafire_headers(client, {"Referer": "https://www.mediafire.com/"}),
            follow_redirects=True,
        )

        # Direct binary stream redirect (some MediaFire direct links skip landing page)
        ctype = (resp.headers.get("content-type") or "").lower()
        cdisp = (resp.headers.get("content-disposition") or "").lower()
        is_binary_ctype = ctype.startswith(("application/", "binary/", "image/", "video/", "audio/")) and not any(
            txt in ctype for txt in ("json", "xml", "javascript", "xhtml")
        )
        if resp.status_code < 400 and ("attachment" in cdisp or is_binary_ctype) and str(resp.url).startswith("http"):
            name_from_url = _normalize_archive_filename(
                eff_fallback or unquote(Path(urlparse(str(resp.url)).path).name) or "file"
            )
            size_len = _parse_int(resp.headers.get("content-length")) or api_size
            return str(resp.url), name_from_url, size_len

        html = resp.text or ""
        try:
            _check_mediafire_html_errors(html, int(resp.status_code), fetch_url, headers=resp.headers)
        except MediaFireBlockedError as blk:
            last_block_exc = blk
            # Interactive CAPTCHA must fail immediately (never wait/retry or automate)
            if "interactive turnstile/captcha" in str(blk).lower():
                raise
            if attempt + 1 < max_attempts:
                await asyncio.sleep(retry_backoff_base * (2 ** attempt))
                continue
            break

        direct_url, html_name = _extract_direct_link_from_html(
            html, fetch_url, fallback_name=eff_fallback
        )
        chosen_name = _normalize_archive_filename(api_name or html_name or eff_fallback or "mediafire_download")
        return direct_url, chosen_name, api_size

    # Tier 3: Persistent Playwright browser context fallback ONLY on non-interactive Cloudflare 403/JS block
    if allow_pw and last_block_exc is not None:
        own_pw = pw_session is None
        proxy_url = (getattr(settings, "mediafire_proxy_url", "") or "").strip() if settings else ""
        pw_ctx = pw_session or _MediaFirePlaywrightSession(
            chromium_path=(settings.playwright_chromium_path if settings else ""),
            proxy_url=proxy_url,
        )
        try:
            pw_html, _pw_url, pw_status, pw_cookies = await pw_ctx.fetch_html(fetch_url)
            if isinstance(client, MediaFireCurlSession) and pw_cookies:
                client.inject_cookies(pw_cookies)
            _check_mediafire_html_errors(pw_html, pw_status, fetch_url)
            direct_url, html_name = _extract_direct_link_from_html(
                pw_html, fetch_url, fallback_name=eff_fallback
            )
            chosen_name = _normalize_archive_filename(api_name or html_name or eff_fallback or "mediafire_download")
            return direct_url, chosen_name, api_size
        except MediaFireBlockedError:
            raise
        except Exception as pw_exc:
            raise MediaFireBlockedError(f"{last_block_exc} (Playwright fallback failed: {pw_exc})") from pw_exc
        finally:
            if own_pw:
                await pw_ctx.close()

    assert last_block_exc is not None
    raise last_block_exc


async def _resolve_raw_urls_with_ouo(
    raw_urls: list[str],
    *,
    settings: Settings,
    http_client: Any,
    log_cb: Callable[[str], Any] | None = None,
    check_control: Callable[[], Awaitable[None]] | None = None,
    ouo_cache: dict[str, str] | None = None,
    save_ouo_cb: Callable[[dict[str, str]], Awaitable[None]] | None = None,
) -> list[MediaFireTarget]:
    """Expand raw MediaFire or ouo.io/ouo.press URLs into normalized MediaFireTarget objects."""
    targets: list[MediaFireTarget] = []
    cache = ouo_cache if ouo_cache is not None else {}
    for raw in raw_urls:
        if check_control:
            await check_control()
        url = raw.strip()
        if is_ouo_url(url):
            if url in cache and is_mediafire_url(cache[url]):
                url = cache[url]
                if log_cb:
                    await _maybe_await(log_cb(f"[MediaFire] Reusing cached ouo resolution -> {url}"))
            else:
                if log_cb:
                    await _maybe_await(log_cb(f"[MediaFire] Resolving short link via ouo: {url}"))
                resolved = await resolve_ouo_link(
                    url,
                    chromium_path=settings.playwright_chromium_path,
                    log_cb=log_cb,
                    check_control=check_control,
                )
                cache[url] = resolved
                url = resolved
                if save_ouo_cb is not None:
                    await save_ouo_cb(dict(cache))
                if log_cb:
                    await _maybe_await(log_cb(f"[MediaFire] Resolved ouo link -> {url}"))
        if is_mediafire_url(url):
            targets.append(parse_mediafire_url(url))
        else:
            raise MediaFireError(f"Resolved URL is not MediaFire: {url}")
    return targets


async def _maybe_await(res: Any) -> Any:
    if asyncio.iscoroutine(res) or hasattr(res, "__await__"):
        return await res
    return res


def _html_guard_mediafire(resp: Any) -> None:
    ctype = (resp.headers.get("content-type") or "").lower()
    cf_mit = str(resp.headers.get("cf-mitigated") or "").lower()
    if cf_mit or resp.status_code in (403, 429, 503) or ("text/html" in ctype and resp.status_code >= 400):
        raise MediaFireBlockedError(f"MediaFire returned HTTP {resp.status_code} ({ctype})")


async def _enrich_single_file_target(
    t: MediaFireTarget,
    *,
    client: Any,
) -> tuple[MediaFireFile, str]:
    fallback_name = _normalize_archive_filename(t.slug) if t.slug else f"mediafire_{t.key}"
    info = await fetch_mediafire_file_info(t.key, client=client)
    if info:
        fname = _normalize_archive_filename(str(info.get("filename") or fallback_name))
        sz = _parse_int(info.get("size_bytes"))
        pw = bool(info.get("password_protected"))
        return (
            MediaFireFile(
                quickkey=t.key,
                filename=fname,
                rel_path="" if t.slug else fname,
                size_bytes=sz,
                view_url=t.normalized_url,
                password_protected=pw,
            ),
            Path(fname).stem or fname,
        )
    return (
        MediaFireFile(
            quickkey=t.key,
            filename=fallback_name,
            rel_path="",
            size_bytes=0,
            view_url=t.normalized_url,
        ),
        fallback_name,
    )


async def download_mediafire_urls_to_dir(
    raw_urls: list[str],
    *,
    dest_dir: Path,
    settings: Settings,
    client: Any | None = None,
    log_cb: Callable[[str], Any] | None = None,
    progress_cb: Callable[[dict[str, Any]], Awaitable[None]] | None = None,
    check_control: Callable[[], Awaitable[None]] | None = None,
    label_prefix: str = "[MediaFire]",
    resolve_delay_range: tuple[float, float] = _MEDIAFIRE_DEFAULT_DELAY_RANGE,
    activity_cb: Callable[..., None] | None = None,
) -> tuple[list[Path], str]:
    """Resolve ouo/MediaFire links (single files or folders) and download all files into `dest_dir`."""
    own_client = client is None
    active_client = create_mediafire_session(settings) if own_client else client
    html_only_proxy = bool(
        own_client
        and bool(getattr(settings, "mediafire_proxy_html_only", False))
        and bool((getattr(settings, "mediafire_proxy_url", "") or "").strip())
    )
    stream_client = (
        create_mediafire_session(settings, force_no_proxy=True) if html_only_proxy else active_client
    )
    pw_session = _MediaFirePlaywrightSession(
        chromium_path=settings.playwright_chromium_path,
        proxy_url=getattr(settings, "mediafire_proxy_url", "") or "",
    )
    try:
        if own_client:
            await active_client.__aenter__()
        if stream_client is not active_client:
            await stream_client.__aenter__()
            if log_cb:
                maybe = log_cb(
                    f"{label_prefix} Proxy HTML-only mode: HTML/API resolution uses proxy; file streams bypass proxy."
                )
                if hasattr(maybe, "__await__"):
                    await maybe

        targets = await _resolve_raw_urls_with_ouo(
            raw_urls,
            settings=settings,
            http_client=active_client,
            log_cb=log_cb,
            check_control=check_control,
        )

        files_to_fetch: list[MediaFireFile] = []
        inferred_title = ""
        min_d, max_d = resolve_delay_range

        for t_idx, target in enumerate(targets, start=1):
            if t_idx > 1 and max_d > 0:
                await asyncio.sleep(random.uniform(0.35, min(1.2, max_d)))
                if check_control:
                    await check_control()
            if target.kind == "folder":
                folder_name, items = await list_mediafire_folder(
                    target, client=active_client, check_control=check_control
                )
                if not inferred_title and folder_name:
                    inferred_title = folder_name
                for it in items:
                    rel = f"{clean_rel_segment(folder_name)}/{it.rel_path}" if len(targets) > 1 else it.rel_path
                    files_to_fetch.append(
                        MediaFireFile(
                            quickkey=it.quickkey,
                            filename=it.filename,
                            rel_path=rel,
                            size_bytes=it.size_bytes,
                            view_url=it.view_url,
                            password_protected=it.password_protected,
                        )
                    )
            else:
                mf_file, nice_stem = await _enrich_single_file_target(target, client=active_client)
                if not inferred_title and nice_stem and not nice_stem.startswith("mediafire_"):
                    inferred_title = nice_stem
                files_to_fetch.append(mf_file)

        if not files_to_fetch:
            raise MediaFireError("MediaFire folder/link contained no downloadable files.")

        # Ensure split-archive parts in download_mediafire_urls_to_dir download together in volume order
        grouped_for_dir = group_mediafire_download_units(
            [(MediaFireTarget(it.view_url, "folder" if "/" in it.rel_path else "file", it.quickkey, it.view_url), it, inferred_title) for it in files_to_fetch],
            max_wave_bytes=0,
            max_wave_files=0,
        )
        files_to_fetch = [it for unit in grouped_for_dir for (_t, it, _pt) in unit.items]

        downloaded: list[Path] = []
        dest_dir.mkdir(parents=True, exist_ok=True)
        for idx, item in enumerate(files_to_fetch, start=1):
            if check_control:
                await check_control()
            if item.password_protected:
                raise MediaFireError(f"MediaFire file '{item.filename}' is password-protected on MediaFire.")

            if idx > 1 and max_d > 0:
                delay = random.uniform(max(0.0, min_d), max(min_d, max_d))
                if delay > 0:
                    await asyncio.sleep(delay)
                    if check_control:
                        await check_control()

            canon_view_url = canonicalize_mediafire_file_url(item.view_url, quick_key=item.quickkey)
            dlink, real_name, size_hint = await resolve_mediafire_file(
                canon_view_url,
                client=active_client,
                fallback_name=item.filename,
                expected_size_hint=item.size_bytes,
                settings=settings,
                pw_session=pw_session,
                check_control=check_control,
            )
            if item.rel_path and "/" in item.rel_path:
                parts = [clean_rel_segment(p) for p in item.rel_path.split("/")[:-1] if p]
                target_path = dest_dir.joinpath(*parts, real_name)
            else:
                target_path = dest_dir / real_name

            if not inferred_title:
                inferred_title = Path(real_name).stem or real_name

            async def _refresh(
                vurl: str = canon_view_url,
                fname: str = item.filename,
                esz: int = item.size_bytes or size_hint,
            ) -> str:
                refreshed_url, _, _ = await resolve_mediafire_file(
                    vurl,
                    client=active_client,
                    fallback_name=fname,
                    expected_size_hint=esz,
                    settings=settings,
                    pw_session=pw_session,
                    check_control=check_control,
                    lookup_jitter_range=(0.4, 1.1) if max_d > 0 else None,
                )
                return refreshed_url

            await stream_http_download(
                stream_client,
                dlink,
                target_path,
                headers={**_merge_mediafire_headers(stream_client), "Referer": canon_view_url},
                expected_bytes=item.size_bytes or size_hint,
                file_index=idx,
                total_files=len(files_to_fetch),
                label_prefix=label_prefix,
                display_name=real_name,
                settings=settings,
                log_cb=log_cb,
                progress_cb=progress_cb,
                check_control=check_control,
                url_refresher=_refresh,
                html_guard_cb=_html_guard_mediafire,
                activity_cb=activity_cb,
            )
            downloaded.append(target_path)

        return downloaded, inferred_title
    finally:
        if stream_client is not active_client:
            try:
                await stream_client.__aexit__(None, None, None)
            except Exception:
                pass
        await pw_session.close()
        if own_client:
            await active_client.__aexit__(None, None, None)


class MediaFireProvider(BaseSiteProvider):
    """Built-in MediaFire file & recursive folder downloader (API 1.5 + curl_cffi TLS + proxy support)."""

    def __init__(
        self,
        *,
        http_client_factory: Callable[..., Any] | None = None,
        resolve_delay_range: tuple[float, float] = _MEDIAFIRE_DEFAULT_DELAY_RANGE,
    ):
        self._http_client_factory = http_client_factory
        self._resolve_delay_range = resolve_delay_range

    def get_schema(self) -> ProviderSchema:
        return ProviderSchema(
            site_key="mediafire",
            display_name="MediaFire",
            icon="🔥",
            description="Download MediaFire files, recursive folders, or ouo.io/ouo.press links, unpack password-protected archives for thumbnails, and archive into encrypted .7z volumes.",
            provider_type="builtin",
            base_url="https://www.mediafire.com",
            auth=AuthSchema(
                supports_cookies=False,
                cookies_primary=False,
                cookies_help="MediaFire public files and folders do not require an account.",
                login_fields=[],
                supports_test_login=False,
            ),
            params=[
                FieldSchema(
                    key="urls",
                    label="MediaFire / ouo URL(s)",
                    type="textarea",
                    required=True,
                    placeholder="https://www.mediafire.com/file/SampleKey01/set.rar/file\nhttps://www.mediafire.com/folder/SampleAlbum/photography\nhttps://ouo.io/zzzz",
                    help="Paste one or more MediaFire file/folder URLs, ouo.io/ouo.press links, or raw Telegram snippets.",
                ),
                FieldSchema(
                    key="archive_password",
                    label="Archive Password (Optional)",
                    type="text",
                    placeholder="Password for encrypted .rar / .zip / .7z files",
                    help="Optional password used to unpack downloaded archives so thumbnails can be extracted.",
                ),
                FieldSchema(
                    key="creator_override",
                    label="Creator Name (Optional)",
                    type="text",
                    placeholder="#CreatorName",
                    help="Optional creator name/tag stored in Archive Browser.",
                ),
                FieldSchema(
                    key="tags",
                    label="Tags (Optional)",
                    type="text",
                    placeholder="#photography #mediafire",
                    help="Optional space-separated hashtags added to the archived set.",
                ),
                FieldSchema(
                    key="unpack_archives",
                    label="Auto-extract .zip / .rar / .7z for previews",
                    type="boolean",
                    default=True,
                    help="Safely unpack downloaded archives before re-packing so Archive Browser displays per-media thumbnails.",
                ),
                FieldSchema(
                    key="set_title",
                    label="Custom Set Title (Optional)",
                    type="text",
                    placeholder="Override inferred folder or filename",
                    help="Optional custom title shown in Archive Browser.",
                    advanced=True,
                ),
            ],
            supports_ai_mode=False,
            default_destination="telegram",
            submit_label="▶ Start MediaFire Job",
        )

    def validate_params(self, params: dict[str, Any]) -> None:
        extracted = extract_mediafire_inputs(str(params.get("urls") or ""))
        if not extracted:
            raise ValueError("Please provide at least one valid MediaFire, ouo.io/ouo.press URL.")
        for u in extracted:
            if is_mediafire_url(u):
                parse_mediafire_url(u)

    def _make_client(self, settings: Settings | None = None) -> Any:
        if self._http_client_factory is not None:
            return self._http_client_factory()
        return create_mediafire_session(settings)

    async def run_job(
        self,
        ctx: JobContext,
        params: dict[str, Any],
        creds: dict[str, Any] | None,
    ) -> list[Any]:
        raw_inputs = extract_mediafire_inputs(str(params.get("urls") or ""))
        if not raw_inputs:
            raise ValueError("Please provide at least one valid MediaFire, ouo.io/ouo.press URL.")

        mf_or_ouo_urls = raw_inputs
        custom_title = str(params.get("set_title") or "").strip()
        archive_pw = str(params.get("archive_password") or "").strip()
        unpack_archives = bool(params.get("unpack_archives", True))
        creator_tag_override = str(params.get("creator_override") or "").strip()
        raw_tags = str(params.get("tags") or "").strip()

        pw_session = _MediaFirePlaywrightSession(
            chromium_path=ctx.settings.playwright_chromium_path,
            proxy_url=getattr(ctx.settings, "mediafire_proxy_url", "") or "",
        )

        ckpt = dict(getattr(ctx, "checkpoint", None) or (ctx.db.get_job_checkpoint(ctx.job_id) if ctx.db else {}) or {})
        completed_units: list[str] = [str(k) for k in (ckpt.get("completed_units") or []) if k]
        completed_unit_set = set(completed_units)
        ouo_cache: dict[str, str] = {
            str(k): str(v) for k, v in (ckpt.get("resolved_ouo") or {}).items() if k and v
        }

        async def _save_ckpt(updates: dict[str, Any]) -> None:
            ckpt.update(updates)
            if ctx.save_checkpoint:
                await ctx.save_checkpoint(updates)
            elif ctx.db:
                ctx.db.update_job_checkpoint(ctx.job_id, updates)

        min_d, max_d = self._resolve_delay_range
        proxy_html_only = bool(
            self._http_client_factory is None
            and bool(getattr(ctx.settings, "mediafire_proxy_html_only", False))
            and bool((getattr(ctx.settings, "mediafire_proxy_url", "") or "").strip())
        )
        stream_client: Any = None
        try:
            async with self._make_client(ctx.settings) as client:
                if proxy_html_only:
                    stream_client = create_mediafire_session(ctx.settings, force_no_proxy=True)
                    await stream_client.__aenter__()
                    await ctx.log(
                        "[MediaFire] Proxy HTML-only mode: HTML/API lookups use proxy; direct file downloads bypass proxy."
                    )
                else:
                    stream_client = client

                targets = await _resolve_raw_urls_with_ouo(
                    mf_or_ouo_urls,
                    settings=ctx.settings,
                    http_client=client,
                    log_cb=ctx.log,
                    check_control=ctx.check_control,
                    ouo_cache=ouo_cache,
                    save_ouo_cb=lambda m: _save_ckpt({"provider": "mediafire", "resolved_ouo": m}),
                )

                file_items: list[tuple[MediaFireTarget, MediaFireFile, str]] = []
                for t_idx, t in enumerate(targets, start=1):
                    if t_idx > 1 and max_d > 0:
                        await asyncio.sleep(random.uniform(0.35, min(1.2, max_d)))
                        await ctx.check_control()
                    if t.kind == "folder":
                        fname, items = await list_mediafire_folder(
                            t, client=client, check_control=ctx.check_control
                        )
                        await ctx.log(f"[MediaFire] Folder '{fname}' listed {len(items)} file(s).")
                        for it in items:
                            file_items.append((t, it, fname))
                    else:
                        mf_file, nice_stem = await _enrich_single_file_target(t, client=client)
                        file_items.append((t, mf_file, nice_stem))

                if not file_items:
                    raise MediaFireError("No downloadable MediaFire files found.")

                rep_label = custom_title or file_items[0][2] or file_items[0][1].filename
                if ctx.update_metadata and rep_label and not creator_tag_override:
                    await ctx.update_metadata({"resolved_title": rep_label})

                max_wave_bytes = max(250, min(ctx.settings.max_batch_mb, 1500)) * 1024 * 1024
                units = group_mediafire_download_units(
                    file_items,
                    custom_title=custom_title,
                    max_wave_bytes=max_wave_bytes,
                    max_wave_files=max(1, ctx.settings.wave_max_files),
                )

                multipart_units = sum(1 for u in units if u.is_multipart and len(u.items) > 1)
                if multipart_units:
                    await ctx.log(
                        f"[MediaFire] Grouped {len(file_items)} file(s) into {len(units)} logical download unit(s) "
                        f"({multipart_units} multi-part archive set(s) kept together for full extraction)."
                    )

                total_files = len(file_items)
                global_idx = 0
                min_d, max_d = self._resolve_delay_range
                min_guard_bytes = int(max(0.0, float(ctx.settings.disk_guard_min_free_gb)) * (1024 ** 3))

                for u_idx, unit in enumerate(units, start=1):
                    await ctx.check_control()
                    unit_key = f"{unit.set_group_key}::{','.join(it[1].quickkey for it in unit.items)}"
                    if unit_key in completed_unit_set:
                        global_idx += len(unit.items)
                        await ctx.log(
                            f"[MediaFire] Checkpoint skip ({u_idx}/{len(units)}): '{unit.label}' already uploaded."
                        )
                        continue
                    free_gb = check_disk_guard_or_raise(ctx.settings)
                    check_disk_headroom(free_gb, ctx.settings.disk_guard_min_free_gb, unit.total_bytes)

                    wave_stage_dir = ctx.staging_dir
                    clean_dir(wave_stage_dir)
                    rep_target = unit.rep_target
                    rep_title = unit.rep_title
                    work_dir = wave_stage_dir / sanitize_folder_name(unit.custom_title or unit.label or rep_target.key)
                    work_dir.mkdir(parents=True, exist_ok=True)

                    if unit.is_multipart and len(unit.items) > 1:
                        await ctx.log(
                            f"[MediaFire] Downloading split archive '{unit.label}' "
                            f"({len(unit.items)} volume(s), {unit.total_bytes / (1024 * 1024):.1f} MB combined)..."
                        )

                    first_real_stem = ""
                    remaining = DiskReservation(ctx.settings)
                    try:
                        remaining.resize(unit.total_bytes)
                        for _t, item, _folder_title in unit.items:
                            global_idx += 1
                            if item.password_protected:
                                raise MediaFireError(f"MediaFire file '{item.filename}' requires a MediaFire page password.")

                            if global_idx > 1 and max_d > 0:
                                delay = random.uniform(max(0.0, min_d), max(min_d, max_d))
                                if delay > 0:
                                    await asyncio.sleep(delay)
                                    await ctx.check_control()

                            canon_view_url = canonicalize_mediafire_file_url(
                                item.view_url, quick_key=item.quickkey
                            )
                            dlink, real_name, size_hint = await resolve_mediafire_file(
                                canon_view_url,
                                client=client,
                                fallback_name=item.filename,
                                expected_size_hint=item.size_bytes,
                                settings=ctx.settings,
                                pw_session=pw_session,
                                check_control=ctx.check_control,
                            )
                            real_name = _normalize_archive_filename(real_name)
                            if not first_real_stem:
                                first_real_stem = Path(real_name).stem or real_name
                            if item.rel_path and "/" in item.rel_path:
                                rel_dirs = [clean_rel_segment(p) for p in item.rel_path.split("/")[:-1] if p]
                                dest_path = work_dir.joinpath(*rel_dirs, real_name)
                            else:
                                dest_path = work_dir / real_name

                            async def _refresh(
                                vurl: str = canon_view_url,
                                fname: str = item.filename,
                                esz: int = item.size_bytes or size_hint,
                            ) -> str:
                                u2, _, _ = await resolve_mediafire_file(
                                    vurl,
                                    client=client,
                                    fallback_name=fname,
                                    expected_size_hint=esz,
                                    settings=ctx.settings,
                                    pw_session=pw_session,
                                    check_control=ctx.check_control,
                                )
                                return u2

                            # Transfer this part to the streaming writer while
                            # keeping space for all later siblings.
                            remaining.consume(item.size_bytes or 0)
                            await stream_http_download(
                                stream_client,
                                dlink,
                                dest_path,
                                headers={**_merge_mediafire_headers(stream_client), "Referer": canon_view_url},
                                expected_bytes=item.size_bytes or size_hint,
                                file_index=global_idx,
                                total_files=total_files,
                                label_prefix="[MediaFire]",
                                display_name=real_name,
                                settings=ctx.settings,
                                log_cb=ctx.log,
                                progress_cb=ctx.emit_progress,
                                check_control=ctx.check_control,
                                url_refresher=_refresh,
                                html_guard_cb=_html_guard_mediafire,
                                activity_cb=getattr(ctx, "report_transfer", None),
                            )

                        remaining.close()
                        eff_unpack = unpack_archives
                        if eff_unpack and unit.is_archive:
                            cur_free_gb = check_disk_guard_or_raise(ctx.settings)
                            cur_free_bytes = int(cur_free_gb * (1024 ** 3))
                            staged_bytes = sum(p.stat().st_size for p in work_dir.rglob("*") if p.is_file())
                            need_unpack_bytes = max(staged_bytes, unit.total_bytes)
                            if need_unpack_bytes > 0 and (cur_free_bytes - need_unpack_bytes) < min_guard_bytes:
                                eff_unpack = False
                                await ctx.log(
                                    f"[MediaFire] Warning: low free disk space ({cur_free_gb:.2f} GB free; "
                                    f"need ~{need_unpack_bytes / (1024 ** 3):.2f} GB headroom above {ctx.settings.disk_guard_min_free_gb:.1f} GB guard "
                                    f"to unpack '{unit.label}'); skipping auto-extract and archiving raw volumes intact."
                                )

                        fallback_label = (
                            unit.custom_title
                            or unit.label
                            or (rep_title if rep_target.kind == "folder" else "")
                            or first_real_stem
                            or f"mediafire_{rep_target.key}"
                        )
                        meta_source = (
                            fallback_label
                            if (not rep_title or rep_target.kind != "folder" or rep_title.lower() in fallback_label.lower())
                            else f"{rep_title} {fallback_label}"
                        )
                        inferred_meta = extract_smart_creator_metadata(meta_source)
                        if creator_tag_override:
                            creator_tag_name, merged_tags = format_creator_tags(
                                creator_tag_override, raw_tags, "#mediafire"
                            )
                        else:
                            creator_tag_name = inferred_meta.get("creator_name") or ""
                            merged_tags = merge_tag_strings(
                                creator_tag_name,
                                raw_tags,
                                inferred_meta.get("all_tags") or "",
                                "#mediafire",
                            )

                        await flush_staged_dir_bundle(
                            ctx,
                            work_dir=work_dir,
                            source_site="mediafire",
                            source_url=rep_target.normalized_url,
                            set_group_key=unit.set_group_key,
                            fallback_title=fallback_label,
                            custom_title=unit.custom_title,
                            creator_name=creator_tag_name,
                            all_tags=merged_tags,
                            unpack_archives=eff_unpack,
                            archive_passwords=[archive_pw] if archive_pw else [],
                            label_prefix="[MediaFire]",
                            wave_suffix=unit.wave_suffix,
                        )
                        completed_unit_set.add(unit_key)
                        completed_units.append(unit_key)
                        await _save_ckpt(
                            {
                                "provider": "mediafire",
                                "completed_units": completed_units,
                                "last_completed_unit": unit_key,
                                "units_total": len(units),
                            }
                        )
                    finally:
                        remaining.close()
                        clean_dir(wave_stage_dir)
        finally:
            if stream_client is not None and proxy_html_only:
                try:
                    await stream_client.__aexit__(None, None, None)
                except Exception:
                    pass
            await pw_session.close()

        await ctx.emit_progress({"stage": "completed", "percent": 100.0})
        return []
