"""Schema-driven BaseSiteProvider interface for all built-in and custom site tabs."""

from __future__ import annotations

import asyncio
import inspect
import re
import shutil
import time
from abc import ABC, abstractmethod
from dataclasses import asdict, dataclass, field
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Awaitable, Callable, TypeVar

import httpx

from app.archiver_core import (
    StagedBundle,
    check_disk_guard_or_raise,
    clean_dir,
    ensure_bundle_info_txt,
    pack_upload_and_record,
    save_local_bundles,
    send_discord_alert,
    unpack_archives_in_dir_async,
)
from app.config import Settings
from app.cookies import cookies_to_dict, parse_cookies
from app.db import Database
from app.disk_reservations import DiskReservation
from app.job_control import JobControlError
from app.telegram_client import TelegramSessionManager

DEFAULT_BROWSER_UA = (
    "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 "
    "(KHTML, like Gecko) Chrome/131.0.0.0 Safari/537.36"
)
DEFAULT_BROWSER_HEADERS: dict[str, str] = {
    "User-Agent": DEFAULT_BROWSER_UA,
    "Accept": "text/html,application/xhtml+xml,application/xml;q=0.9,image/webp,*/*;q=0.8",
    "Accept-Language": "en-US,en;q=0.9",
}

_INTERACTIVE_CAPTCHA_RE = re.compile(
    r"(cf-turnstile|challenges\.cloudflare\.com/turnstile|h-captcha|hcaptcha\.com/1/api\.js|"
    r"class=[\"'][^\"']*g-recaptcha[^\"']*[\"']|recaptcha/api2/bframe|"
    r"verify you are human|complete the security check|please stand by, while we are checking)",
    re.IGNORECASE,
)
_CF_JS_CHALLENGE_RE = re.compile(
    r"(just a moment\.\.\.|__cf_chl_|cf-browser-verification|checking your browser before accessing)",
    re.IGNORECASE,
)


def has_interactive_captcha_marker(html: str) -> bool:
    """Detect interactive CAPTCHA or Turnstile gates (which must never be bypassed)."""
    return bool(_INTERACTIVE_CAPTCHA_RE.search(html or ""))


def is_cloudflare_js_challenge(html: str, status_code: int = 200) -> bool:
    """Detect HTTP 403/503 Cloudflare JS interstitial pages."""
    if _CF_JS_CHALLENGE_RE.search(html or ""):
        return True
    if status_code in (403, 503) and ("cloudflare" in (html or "").lower() or "attention required" in (html or "").lower()):
        return True
    return False


async def launch_playwright_browser(
    pw: Any,
    chromium_path: str = "",
    proxy_url: str = "",
) -> tuple[Any, str]:
    """Launch headless Chromium with automatic Firefox fallback."""
    launch_errors: list[str] = []
    proxy_cfg = {"server": proxy_url.strip()} if (proxy_url or "").strip() else None
    try:
        launch_kw: dict[str, Any] = {
            "headless": True,
            "args": ["--no-sandbox", "--disable-dev-shm-usage"],
        }
        if chromium_path:
            launch_kw["executable_path"] = chromium_path
        if proxy_cfg is not None:
            launch_kw["proxy"] = proxy_cfg
        browser = await pw.chromium.launch(**launch_kw)
        if hasattr(browser, "is_connected") and not browser.is_connected():
            try:
                await browser.close()
            except Exception:
                pass
            raise RuntimeError("Chromium launched in disconnected state")
        return browser, "playwright-chromium"
    except Exception as exc:
        launch_errors.append(f"chromium: {exc}")
        try:
            ff_kw: dict[str, Any] = {"headless": True}
            if proxy_cfg is not None:
                ff_kw["proxy"] = proxy_cfg
            browser = await pw.firefox.launch(**ff_kw)
            if hasattr(browser, "is_connected") and not browser.is_connected():
                try:
                    await browser.close()
                except Exception:
                    pass
                raise RuntimeError("Firefox launched in disconnected state")
            return browser, "playwright-firefox"
        except Exception as exc2:
            launch_errors.append(f"firefox: {exc2}")
            raise RuntimeError(f"Playwright launch failed ({'; '.join(launch_errors)})") from exc2


@dataclass
class FieldSchema:
    key: str
    label: str
    type: str = "text"  # text, password, number, boolean, select, textarea, date
    default: Any = ""
    placeholder: str = ""
    help: str = ""
    options: list[dict[str, str]] = field(default_factory=list)
    required: bool = False
    advanced: bool = False


@dataclass
class AuthSchema:
    supports_cookies: bool = True
    cookies_primary: bool = False
    cookies_help: str = "Upload or paste Netscape cookies.txt or JSON cookies."
    required_cookie_names: list[str] = field(default_factory=list)
    login_fields: list[FieldSchema] = field(default_factory=list)
    supports_test_login: bool = True


@dataclass
class ProviderSchema:
    site_key: str
    display_name: str
    icon: str
    description: str
    provider_type: str = "builtin"  # builtin | custom
    base_url: str = ""
    auth: AuthSchema = field(default_factory=AuthSchema)
    params: list[FieldSchema] = field(default_factory=list)
    supports_ai_mode: bool = True
    default_destination: str = "telegram"
    show_as_site_tab: bool = True
    submit_label: str = ""

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)


@dataclass
class JobContext:
    """Execution context passed to a provider during a queued job."""

    job_id: int
    settings: Settings
    db: Database
    tg_manager: TelegramSessionManager
    staging_dir: Path
    archive_dir: Path
    destination: str
    mode: str
    log: Callable[[str], Awaitable[None]]
    emit_progress: Callable[[dict[str, Any]], Awaitable[None]]
    check_control: Callable[[], Awaitable[None]]
    ai_client: Any = None
    upload_lock: asyncio.Lock | None = None
    get_control_state: Callable[[], dict[str, Any]] | None = None
    update_metadata: Callable[[dict[str, Any]], Awaitable[None]] | None = None
    checkpoint: dict[str, Any] = field(default_factory=dict)
    save_checkpoint: Callable[[dict[str, Any]], Awaitable[dict[str, Any]]] | None = None
    report_transfer: Callable[..., None] | None = None


def sanitize_folder_name(text: str, max_len: int = 60) -> str:
    cleaned = re.sub(r'[<>:"/\\|?*\r\n\t]+', "_", (text or "").strip()).strip(" ._")
    return cleaned[:max_len] or "untitled"


def parse_lines(raw: Any) -> list[str]:
    if isinstance(raw, list):
        return [str(x).strip() for x in raw if str(x).strip()]
    return [line.strip() for line in str(raw or "").splitlines() if line.strip()]


_T = TypeVar("_T")


def clean_rel_segment(name: str) -> str:
    """Sanitize a single path segment without allowing traversal."""
    cleaned = re.sub(r'[<>:"/\\|?*\x00-\x1f]+', "_", (name or "").strip()).strip(". ")
    if not cleaned or cleaned in {".", ".."}:
        return "item"
    return cleaned


def format_creator_tags(
    creator_override: str,
    raw_tags: str,
    default_site_tag: str,
) -> tuple[str, str]:
    """Build normalized creator hashtag and deduplicated hashtag string."""
    creator_tag = (creator_override or "").strip()
    if creator_tag and not creator_tag.startswith("#"):
        creator_tag = f"#{creator_tag}"
    tokens = [
        t if t.startswith("#") else f"#{t}"
        for t in (raw_tags or "").strip().split()
        if t.strip()
    ]
    if creator_tag and creator_tag not in tokens:
        tokens.insert(0, creator_tag)
    if default_site_tag:
        tag = default_site_tag if default_site_tag.startswith("#") else f"#{default_site_tag}"
        if tag.lower() not in [t.lower() for t in tokens]:
            tokens.append(tag)
    return creator_tag, " ".join(dict.fromkeys(tokens))


def partition_items_by_bytes(
    items: list[_T],
    size_fn: Callable[[_T], int],
    *,
    max_wave_bytes: int,
    max_wave_files: int = 120,
) -> list[list[_T]]:
    """Split remote items into disk-safe waves bounded by byte count and file count."""
    if not items:
        return []
    waves: list[list[_T]] = []
    cur_wave: list[list[_T]] = []  # type: ignore[assignment]
    cur_items: list[_T] = []
    cur_bytes = 0
    for item in items:
        sz = max(0, int(size_fn(item) or 0))
        if cur_items and (
            (max_wave_bytes > 0 and cur_bytes + sz > max_wave_bytes)
            or (max_wave_files > 0 and len(cur_items) >= max_wave_files)
        ):
            waves.append(cur_items)
            cur_items = []
            cur_bytes = 0
        cur_items.append(item)
        cur_bytes += sz
    if cur_items:
        waves.append(cur_items)
    return waves


def _sanitize_http_header_value(key: str, value: Any) -> str:
    """Ensure HTTP header values are latin-1 / ASCII safe (percent-encoding non-ASCII URL headers)."""
    text = str(value or "").replace("\r", "").replace("\n", "").strip()
    try:
        text.encode("latin-1")
        return text
    except UnicodeEncodeError:
        from urllib.parse import quote, urlparse, urlunparse

        if key.lower() in {"referer", "origin", "location"}:
            try:
                p = urlparse(text)
                if p.scheme and p.netloc:
                    safe_netloc = (
                        p.netloc.encode("idna").decode("ascii")
                        if any(ord(c) > 127 for c in p.netloc)
                        else p.netloc
                    )
                    safe_path = quote(p.path, safe="/:@!$&'()*+,;=-._~%")
                    safe_query = quote(p.query, safe="=&:@!$'()*+,;/?-._~%")
                    safe_frag = quote(p.fragment, safe="=&:@!$'()*+,;/?-._~%")
                    rebuilt = urlunparse(
                        p._replace(
                            netloc=safe_netloc,
                            path=safe_path,
                            query=safe_query,
                            fragment=safe_frag,
                        )
                    )
                    rebuilt.encode("latin-1")
                    return rebuilt
            except Exception:
                pass
        return quote(text, safe=" /:;.,_-~=&?%@#()+!*'[]")


def _sanitize_http_headers(headers: dict[str, str] | None) -> dict[str, str]:
    """Sanitize all HTTP header keys and values for latin-1 transport compatibility."""
    if not headers:
        return {}
    out: dict[str, str] = {}
    for k, v in headers.items():
        clean_k = str(k or "").replace("\r", "").replace("\n", "").strip()
        if not clean_k:
            continue
        try:
            clean_k.encode("latin-1")
        except UnicodeEncodeError:
            continue
        out[clean_k] = _sanitize_http_header_value(clean_k, v)
    return out


async def stream_http_download(
    client: Any,
    url: str,
    dest_path: Path,
    *,
    headers: dict[str, str] | None = None,
    cookies: dict[str, str] | None = None,
    expected_bytes: int = 0,
    file_index: int = 1,
    total_files: int = 1,
    label_prefix: str = "[Download]",
    display_name: str = "",
    settings: Settings | None = None,
    log_cb: Callable[[str], Any] | None = None,
    progress_cb: Callable[[dict[str, Any]], Awaitable[None]] | None = None,
    check_control: Callable[[], Awaitable[None]] | None = None,
    max_attempts: int = 3,
    chunk_bytes: int = 256 * 1024,
    url_refresher: Callable[[], Awaitable[str]] | None = None,
    html_guard_cb: Callable[[Any], None] | None = None,
    activity_cb: Callable[..., None] | None = None,
) -> int:
    """Stream an HTTP URL to `dest_path` with Range resume, size verification, retry/backoff, and disk guard."""
    name = display_name or dest_path.name
    dest_path.parent.mkdir(parents=True, exist_ok=True)
    active_url = url
    last_exc: Exception | None = None
    tmp_part = dest_path.with_suffix(dest_path.suffix + ".part")
    tmp_part.unlink(missing_ok=True)

    for attempt in range(max(1, max_attempts)):
        if check_control:
            await check_control()
        if settings is not None:
            check_disk_guard_or_raise(settings)

        if attempt > 0 and url_refresher is not None:
            active_url = await url_refresher()

        req_headers = _sanitize_http_headers(headers)
        if cookies and "cookie" not in {k.lower() for k in req_headers}:
            req_headers["Cookie"] = _sanitize_http_header_value(
                "Cookie", "; ".join(f"{k}={v}" for k, v in cookies.items() if k and v)
            )

        resume_offset = 0
        if tmp_part.exists():
            try:
                cand_sz = tmp_part.stat().st_size
                if cand_sz > 0 and (expected_bytes <= 0 or cand_sz < expected_bytes):
                    resume_offset = cand_sz
                    req_headers["Range"] = f"bytes={resume_offset}-"
                elif cand_sz > 0 and expected_bytes > 0 and cand_sz >= expected_bytes:
                    tmp_part.unlink(missing_ok=True)
            except OSError:
                resume_offset = 0

        keep_partial_on_retry = False
        claim = DiskReservation(settings) if settings else None
        try:
            if claim:
                claim.resize(expected_bytes - resume_offset)
            async with client.stream(
                "GET",
                active_url,
                headers=req_headers or None,
            ) as resp:
                if resp.status_code == 416 and resume_offset > 0:
                    tmp_part.unlink(missing_ok=True)
                    raise RuntimeError(f"HTTP 416 range mismatch for '{name}', retrying fresh")
                if resp.status_code >= 400:
                    if html_guard_cb is not None:
                        html_guard_cb(resp)
                    raise httpx.HTTPStatusError(
                        f"HTTP {resp.status_code} downloading '{name}'",
                        request=getattr(resp, "request", None),
                        response=resp,
                    )
                if html_guard_cb is not None:
                    html_guard_cb(resp)
                ctype = (resp.headers.get("content-type") or "").lower()
                if "text/html" in ctype and not name.lower().endswith((".html", ".htm")):
                    snippet = (await resp.aread())[:1024].decode("utf-8", errors="replace")
                    raise RuntimeError(
                        f"Server returned HTML instead of file for '{name}': {snippet[:180].strip()}"
                    )

                is_partial_206 = resp.status_code == 206 and resume_offset > 0
                open_mode = "ab" if is_partial_206 else "wb"
                written = resume_offset if is_partial_206 else 0

                try:
                    header_len = max(0, int(resp.headers.get("content-length") or 0))
                except (TypeError, ValueError):
                    header_len = 0

                full_total_from_range = 0
                if is_partial_206:
                    c_range = str(resp.headers.get("content-range") or "")
                    m_cr = re.search(r"bytes\s+\d+-\d+/(\d+)", c_range, re.IGNORECASE)
                    if m_cr:
                        full_total_from_range = int(m_cr.group(1))
                    elif header_len > 0:
                        full_total_from_range = resume_offset + header_len
                total_bytes = full_total_from_range or (
                    (resume_offset + header_len) if is_partial_206 and header_len else (header_len or max(0, int(expected_bytes or 0)))
                )
                if claim:
                    claim.resize(total_bytes - written)
                keep_partial_on_retry = True
                last_log_ts = 0.0
                with tmp_part.open(open_mode) as fh:
                    async for chunk in resp.aiter_bytes(chunk_size=chunk_bytes):
                        if check_control:
                            await check_control()
                        if not chunk:
                            continue
                        if claim:
                            claim.resize(max(claim.remaining, len(chunk)))
                        fh.write(chunk)
                        if claim:
                            claim.consume(len(chunk))
                        written += len(chunk)
                        if activity_cb is not None:
                            activity_cb(delta_bytes=len(chunk), phase="downloading", file_name=name)
                        now = time.monotonic()
                        if (now - last_log_ts) >= 2.5:
                            last_log_ts = now
                            mb_done = written / (1024 * 1024)
                            mb_tot = total_bytes / (1024 * 1024) if total_bytes else mb_done
                            pct = round((written / total_bytes) * 100.0, 1) if total_bytes > 0 else 0.0
                            if log_cb:
                                maybe = log_cb(
                                    f"{label_prefix} Downloading {file_index}/{total_files}: "
                                    f"{name} ({mb_done:.1f} MB / {mb_tot:.1f} MB)"
                                )
                                if inspect.isawaitable(maybe):
                                    await maybe
                            if progress_cb:
                                await progress_cb(
                                    {
                                        "stage": "downloading",
                                        "percent": pct,
                                        "volume_name": name,
                                        "file_index": file_index,
                                        "files_total": total_files,
                                    }
                                )
                if written <= 0:
                    raise RuntimeError(f"Downloaded empty file for '{name}'.")
                if total_bytes > 0 and written < total_bytes:
                    raise RuntimeError(
                        f"Incomplete download for '{name}': got {written}/{total_bytes} bytes."
                    )
                tmp_part.replace(dest_path)

            mb_fin = written / (1024 * 1024)
            if log_cb:
                maybe = log_cb(
                    f"{label_prefix} Downloaded {file_index}/{total_files}: {name} ({mb_fin:.1f} MB)"
                )
                if inspect.isawaitable(maybe):
                    await maybe
            return written
        except (JobControlError, asyncio.CancelledError, UnicodeEncodeError):
            tmp_part.unlink(missing_ok=True)
            raise
        except Exception as exc:
            if not keep_partial_on_retry or attempt + 1 >= max_attempts:
                tmp_part.unlink(missing_ok=True)
            dest_path.unlink(missing_ok=True)
            last_exc = exc
            if attempt + 1 < max_attempts:
                if log_cb:
                    maybe = log_cb(f"{label_prefix} Retry {attempt + 1}/{max_attempts} for '{name}': {exc}")
                    if inspect.isawaitable(maybe):
                        await maybe
                await asyncio.sleep(2.0 * (attempt + 1))
        finally:
            if claim:
                claim.close()

    tmp_part.unlink(missing_ok=True)
    raise RuntimeError(f"Failed downloading '{name}': {last_exc}") from last_exc


async def flush_staged_dir_bundle(
    ctx: JobContext,
    *,
    work_dir: Path,
    source_site: str,
    source_url: str,
    set_group_key: str,
    fallback_title: str,
    custom_title: str = "",
    creator_name: str = "",
    all_tags: str = "",
    unpack_archives: bool = True,
    archive_passwords: list[str] | None = None,
    post_date: str = "",
    label_prefix: str = "[Archive]",
    wave_suffix: str = "",
    max_thumbs: int | None = None,
) -> tuple[bool, int, dict[str, Any] | None]:
    """Unpack archives in `work_dir`, build StagedBundle, archive to Telegram or local, and clean staging."""
    if unpack_archives:
        extracted_count, inner_folder = await unpack_archives_in_dir_async(
            work_dir,
            settings=ctx.settings,
            passwords=archive_passwords or [],
            max_depth=2,
            log_cb=ctx.log,
            check_control=ctx.check_control,
        )
    else:
        extracted_count, inner_folder = 0, ""

    files = [
        p
        for p in work_dir.rglob("*")
        if p.is_file() and p.name != "info.txt" and not p.name.endswith(".part")
    ]
    if not files:
        return False, 0, None

    top_entries = [p for p in work_dir.iterdir() if p.name != "info.txt"]
    detected_inner = inner_folder
    if not detected_inner and len(top_entries) == 1 and top_entries[0].is_dir():
        detected_inner = top_entries[0].name

    if custom_title:
        display_title = custom_title.strip()
    else:
        display_title = (detected_inner or fallback_title or source_site).strip()
    if wave_suffix:
        bundle_title = f"{display_title} ({wave_suffix})"
    else:
        bundle_title = display_title

    date_prefix = datetime.now(timezone.utc).strftime("%Y-%m-%d")
    folder_name = sanitize_folder_name(f"{date_prefix}_{bundle_title}")
    stage_parent = work_dir.parent
    final_dir = work_dir
    candidate_dir = stage_parent / folder_name
    if candidate_dir != work_dir and not candidate_dir.exists():
        work_dir.rename(candidate_dir)
        final_dir = candidate_dir

    check_disk_guard_or_raise(ctx.settings)
    bundle = StagedBundle(
        folder_name=final_dir.name,
        staging_path=final_dir,
        source_site=source_site,
        source_url=source_url,
        post_date=post_date or datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M:%S"),
        file_count=len(files),
        caption=f"{bundle_title} ({len(files)} file{'s' if len(files) != 1 else ''})",
        creator_name=creator_name,
        all_tags=all_tags,
        set_group_key=set_group_key,
        max_thumbs=max_thumbs,
    )
    ensure_bundle_info_txt(bundle)

    if extracted_count and not wave_suffix:
        await ctx.log(f"{label_prefix} Unpacked {extracted_count} archive(s) -> title '{display_title}'.")

    if ctx.destination == "telegram":
        pack_res = await pack_upload_and_record(
            job_id=ctx.job_id,
            settings=ctx.settings,
            db=ctx.db,
            tg_manager=ctx.tg_manager,
            staging_dir=stage_parent,
            archive_dir=ctx.archive_dir,
            bundles=[bundle],
            log_cb=ctx.log,
            progress_cb=ctx.emit_progress,
            check_control=ctx.check_control,
            upload_lock=ctx.upload_lock,
            max_thumbs=max_thumbs,
            activity_cb=getattr(ctx, "report_transfer", None),
        )
        clean_dir(stage_parent)
        links = "\n".join(
            f"- `{v['volume_name']}`: {v['web_link']}" for v in pack_res.get("volumes", [])
        )
        await send_discord_alert(
            ctx.settings.discord_webhook_url,
            f"**Job #{ctx.job_id} ({source_site}) Archived `{bundle_title}`!**\n"
            f"Batch `#{pack_res.get('batch_num', 0):04d}`\n{links}",
        )
        return True, len(files), pack_res

    thumb_notes: list[str] = []
    saved = save_local_bundles(
        settings=ctx.settings,
        db=ctx.db,
        bundles=[bundle],
        max_thumbs=max_thumbs,
        log_notes=thumb_notes,
    )
    for note in thumb_notes:
        await ctx.log(note)
    clean_dir(stage_parent)
    await ctx.log(f"{label_prefix} Saved '{bundle_title}' locally under local_downloads/{source_site}.")
    return True, len(files), {"local_saved": saved}


def build_httpx_headers_and_cookies(
    creds: dict[str, Any] | None,
    default_ua: str = "Mozilla/5.0 (X11; Linux aarch64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/130.0.0.0 Safari/537.36",
) -> tuple[dict[str, str], dict[str, str]]:
    """Extract custom HTTP headers + User-Agent + parsed cookie dict from stored credentials."""
    headers = {"User-Agent": default_ua}
    cookies: dict[str, str] = {}
    if not creds:
        return headers, cookies

    c_dict = creds.get("credentials") or {}
    if c_dict.get("user_agent"):
        headers["User-Agent"] = str(c_dict["user_agent"]).strip()

    raw_headers = c_dict.get("custom_headers")
    if isinstance(raw_headers, dict):
        for k, v in raw_headers.items():
            headers[str(k)] = str(v)
    elif isinstance(raw_headers, str) and raw_headers.strip():
        for line in raw_headers.splitlines():
            if ":" in line:
                k, v = line.split(":", 1)
                headers[k.strip()] = v.strip()

    cookies_raw = creds.get("cookies_raw") or ""
    if cookies_raw.strip():
        cookies = cookies_to_dict(cookies_raw)

    return headers, cookies


class BaseSiteProvider(ABC):
    """Abstract base class for schema-driven site downloader plugins."""

    @abstractmethod
    def get_schema(self) -> ProviderSchema:
        """Return declarative schema driving the UI tab and parameter validation."""

    def validate_params(self, params: dict[str, Any]) -> None:
        """Optional synchronous parameter validation before a job is queued (raises ValueError for HTTP 400)."""
        return None

    def validate_auth(self, creds: dict[str, Any] | None) -> dict[str, Any]:
        """Validate stored cookies & login fields without making network requests."""
        schema = self.get_schema()
        if not creds:
            return {
                "configured": False,
                "valid": not schema.auth.cookies_primary,
                "summary": "No credentials saved",
                "cookie_meta": {},
            }

        cookies_raw = (creds.get("cookies_raw") or "").strip()
        req_names = set(schema.auth.required_cookie_names)
        cookie_meta: dict[str, Any] = {}
        if cookies_raw:
            parsed = parse_cookies(cookies_raw)
            cookie_meta = parsed.to_metadata(required_names=req_names or None)

        cred_dict = creds.get("credentials") or {}
        has_login = any(bool(v) for v in cred_dict.values())
        if cookie_meta:
            valid = bool(cookie_meta.get("valid"))
            summary = (
                f"{cookie_meta.get('valid_count', 0)}/{cookie_meta.get('count', 0)} cookies valid"
                if valid
                else (
                    f"Missing {', '.join(cookie_meta.get('missing_names', []))}"
                    if cookie_meta.get("missing_names")
                    else "Cookies expired or invalid"
                )
            )
        elif has_login:
            valid = True
            summary = "Login/API credentials configured"
        else:
            valid = not schema.auth.cookies_primary
            summary = "No cookies configured"

        return {
            "configured": bool(cookies_raw or has_login),
            "valid": valid,
            "summary": summary,
            "cookie_meta": cookie_meta,
        }

    async def test_login(
        self,
        creds: dict[str, Any] | None,
        client: httpx.AsyncClient,
    ) -> dict[str, Any]:
        """Verify saved session/cookies against the target site if base_url is configured."""
        auth_info = self.validate_auth(creds)
        schema = self.get_schema()
        if not schema.base_url:
            return {
                "ok": auth_info["valid"],
                "message": auth_info["summary"],
                "details": auth_info,
            }

        headers, cookies = build_httpx_headers_and_cookies(creds)
        try:
            resp = await client.get(
                schema.base_url,
                headers=headers,
                cookies=cookies,
                follow_redirects=True,
                timeout=15.0,
            )
            ok = resp.status_code < 400 and auth_info["valid"]
            return {
                "ok": ok,
                "status_code": resp.status_code,
                "message": f"HTTP {resp.status_code} ({auth_info['summary']})",
                "details": auth_info,
            }
        except Exception as exc:
            return {
                "ok": False,
                "message": f"Connection check failed: {type(exc).__name__}: {exc}",
                "details": auth_info,
            }

    @abstractmethod
    async def run_job(
        self,
        ctx: JobContext,
        params: dict[str, Any],
        creds: dict[str, Any] | None,
    ) -> list[StagedBundle]:
        """Execute download/staging and return StagedBundle objects ready for packing or local save."""
