"""AI Scraper Engine: Deterministic media harvester, Playwright escalation, agentic crawling, and domain recipes."""

from __future__ import annotations

import asyncio
import base64
import inspect
import json
import re
import time
from collections import OrderedDict
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, Awaitable, Callable, Literal
from urllib.parse import urldefrag, urljoin, urlparse

import httpx
from bs4 import BeautifulSoup, Tag
from pydantic import BaseModel, Field

from app.ai_client import (
    AIConfig,
    AIContentBlockedError,
    AIRateLimitError,
    MultiProviderAIClient,
    resolve_ai_config,
)
from app.config import Settings
from app.cookies import parse_cookies
from app.db import Database
from app.providers.base import (
    DEFAULT_BROWSER_UA,
    build_httpx_headers_and_cookies,
    has_interactive_captcha_marker,
    is_cloudflare_js_challenge,
    launch_playwright_browser,
)
from app.providers.cli_runner import download_direct_urls, run_yt_dlp

MEDIA_EXT_RE = re.compile(
    r"\.(?:jpg|jpeg|png|webp|gif|avif|mp4|webm|mov|m4v|m3u8)(?:[?#].*)?$",
    re.IGNORECASE,
)
IMAGE_EXT_RE = re.compile(r"\.(?:jpg|jpeg|png|webp|gif|avif)(?:[?#].*)?$", re.IGNORECASE)
VIDEO_EXT_RE = re.compile(r"\.(?:mp4|webm|mov|m4v|m3u8)(?:[?#].*)?$", re.IGNORECASE)
_WP_DIM_SUFFIX_RE = re.compile(
    r"-\d{2,4}x\d{2,4}(?=\.(?:jpe?g|png|webp|avif|gif)(?:[?#].*)?$)",
    re.IGNORECASE,
)
_THUMB_PATH_RE = re.compile(
    r"(?:^|/)(?:thumb|thumbs|thumbnails|small|mini|preview)(?:/|_|-)",
    re.IGNORECASE,
)
_NOISE_URL_RE = re.compile(
    r"(?:/ads?/|/adserv|doubleclick|googlesyndication|googleadservices|adsystem|adserver|"
    r"taboola|outbrain|popads|favicon|/sprites?/|"
    r"/emojis?/|/emoticons?/|gravatar\.com|/avatars?/|/logos?/|site-logo|/badges?/|"
    r"/icons?/|wp-includes/images|s\.w\.org/images|analytics\.|pixel\.|beacon\.|"
    r"(?:^|[/_-])(?:spacer|blank|pixel|1x1|transparent|loading|loader|spinner|placeholder|"
    r"no-?image|default-?avatar|banner)(?:[._-]|$))",
    re.IGNORECASE,
)
_NOISE_ATTR_RE = re.compile(
    r"(?:\bfavicon\b|\bavatar\b|\bgravatar\b|\bemoji\b|\bsprite\b|\bicon\b|"
    r"\blogo\b|\bad-?banner\b|\badvert\b|\btracking\b|\bpixel\b|\bspacer\b|\bplaceholder\b)",
    re.IGNORECASE,
)
_CSS_BG_URL_RE = re.compile(r"background(?:-image)?\s*:[^;]*url\(\s*['\"]?([^'\")]+)['\"]?\s*\)", re.IGNORECASE)
_INLINE_JSON_MEDIA_RE = re.compile(
    r"""https?://[^\s"'<>\\]+?\.(?:jpg|jpeg|png|webp|gif|avif|mp4|webm|mov|m4v|m3u8)(?:\?[^\s"'<>\\]*)?""",
    re.IGNORECASE,
)
_SPA_SHELL_RE = re.compile(
    r"""(?:id=["'](?:__next|root|app)["']|data-reactroot|__NUXT__|__NEXT_DATA__|ng-app|data-v-app)""",
    re.IGNORECASE,
)
_EXTERNAL_HOST_RE = re.compile(
    r"(?:^|\.)(?:mega\.nz|mega\.co\.nz|mega\.app|"
    r"mediafire\.com|"
    r"gofile\.io|pixeldrain\.com|drive\.google\.com|"
    r"qiwi\.gg|workupload\.com)$",
    re.IGNORECASE,
)
_AD_ABORT_RE = re.compile(
    r"(?:doubleclick\.net|googlesyndication\.com|googleadservices\.com|"
    r"propellerads\.com|adsterra\.com|taboola\.com|outbrain\.com)",
    re.IGNORECASE,
)
_CONFIRMATION_RE = re.compile(
    r"(?:\bi\s*agree\b|\baccept\b|\bconfirm\b|\bcontinue\b)",
    re.IGNORECASE,
)
_LOAD_MORE_RE = re.compile(
    r"(?:load\s*more|show\s*more|view\s*more|see\s*more|more\s*(?:photos?|images?|videos?|posts?|results?)|"
    r"show\s*all|view\s*all)",
    re.IGNORECASE,
)
_NEXT_TEXT_RE = re.compile(
    r"(?:^\s*(?:next(?:\s+page)?|older(?:\s+posts)?|›|»|>|→)\s*$|\bnext\s+page\b)",
    re.IGNORECASE,
)
_SKIP_NAV_PATH_RE = re.compile(
    r"(?:/(?:login|signin|sign-in|signup|sign-up|register|logout|account|profile|settings|"
    r"privacy|terms|tos|dmca|contact|about|faq|help|rss|feed|sitemap|wp-login|wp-admin|"
    r"cart|checkout|donate|support|sponsor|advertise|search)(?:/|$|\?))",
    re.IGNORECASE,
)
_SKIP_NAV_TEXT_RE = re.compile(
    r"(?:\blog\s*in\b|\bsign\s*up\b|\bregister\b|\blog\s*out\b|\bprivacy\b|\bterms\b|"
    r"\bdmca\b|\bcontact\b|\babout\s*us\b|\bmembership\b|\bnewsletter\b|\bsubscribe\b|"
    r"\bjoin\s*(?:discord|telegram)\b|\bbuy\s*now\b)",
    re.IGNORECASE,
)
_GALLERY_PATH_RE = re.compile(
    r"(?:/(?:gallery|galleries|album|albums|set|sets|post|posts|photo|photos|pic|pics|"
    r"photography|video|videos|watch|view|item|items|collection|collections|archive|work|works|"
    r"shoot|shoots|series|media|thread|threads)/|/\d{3,})",
    re.IGNORECASE,
)
_PAGE_PARAM_RE = re.compile(r"(?:[?&](?:page|p|pg)=\d+|/page/\d+/?|/p/\d+/?|page[-_]\d+)", re.IGNORECASE)
_MAIN_CONTAINER_HINT_RE = re.compile(
    r"(?:article|main|entry-content|post-content|gallery|photo-list|media-grid|lightbox|"
    r"single-post|post-body|article-body|reader|chapter|content-body|images?-wrap)",
    re.IGNORECASE,
)
_NOISE_CONTAINER_HINT_RE = re.compile(
    r"(?:\bsidebar\b|\bwidget-area\b|\bfooter-widget\b|\bheader-widget\b|\brelated\b|\brecommend\b|"
    r"\bcomment\b|\bfooter\b|\bheader\b|\bnavbar\b|\bnav-bar\b|\bmenu\b|"
    r"\bbreadcrumb\b|\bsocial\b|\badvert\b|\bsponsor\b|\bpromo\b|\bbanner\b|\bcookie\b|\bpopup\b)",
    re.IGNORECASE,
)
_EXT_SKIP_MEDIA_RE = re.compile(r"\.(?:svg|ico|css|js|woff2?|ttf|eot|pdf|xml|json)(?:[?#].*)?$", re.IGNORECASE)
_GENERIC_TAGS = frozenset({"art", "photography", "photo", "photos", "video", "videos", "image", "images"})

CRAWL_MODES = ("single", "pagination", "explore")

# Server-side ephemeral session cache (never returned to browser JS / API responses)
_SESSION_CACHE_MAX = 64
_SESSION_CACHE_TTL_SEC = 1800.0
_SESSION_CONTEXT_CACHE: OrderedDict[str, tuple[float, dict[str, Any]]] = OrderedDict()


def _cache_session_context(
    url: str,
    *,
    referer: str,
    user_agent: str,
    cookies: dict[str, str],
) -> None:
    if not url:
        return
    clean_url, _ = urldefrag(url.strip())
    entry = (
        time.monotonic(),
        {
            "referer": referer or clean_url,
            "user_agent": user_agent or "",
            "cookies": dict(cookies or {}),
        },
    )
    _SESSION_CONTEXT_CACHE[clean_url] = entry
    _SESSION_CONTEXT_CACHE.move_to_end(clean_url)
    while len(_SESSION_CONTEXT_CACHE) > _SESSION_CACHE_MAX:
        _SESSION_CONTEXT_CACHE.popitem(last=False)


def get_cached_session_context(url: str) -> dict[str, Any] | None:
    if not url:
        return None
    clean_url, _ = urldefrag(url.strip())
    now = time.monotonic()
    hit = _SESSION_CONTEXT_CACHE.get(clean_url)
    if not hit:
        return None
    ts, data = hit
    if now - ts > _SESSION_CACHE_TTL_SEC:
        _SESSION_CONTEXT_CACHE.pop(clean_url, None)
        return None
    return {
        "referer": str(data.get("referer") or clean_url),
        "user_agent": str(data.get("user_agent") or ""),
        "cookies": dict(data.get("cookies") or {}),
    }


def _latin1_safe(value: str) -> str:
    try:
        value.encode("latin-1")
        return value
    except UnicodeEncodeError:
        return value.encode("ascii", "ignore").decode("ascii")


def clamp_max_steps(val: Any) -> int:
    try:
        n = int(val)
    except (TypeError, ValueError):
        n = 5
    return max(1, min(25, n))


def normalize_crawl_mode(mode: Any) -> str:
    m = str(mode or "pagination").strip().lower()
    if m in CRAWL_MODES:
        return m
    return "pagination"


class ScrapedMediaItem(BaseModel):
    url: str
    media_type: Literal["image", "video", "audio", "other"] = "image"
    filename_hint: str = ""
    width: int | None = None
    height: int | None = None


class SuggestedDomainRecipe(BaseModel):
    title_selector: str = ""
    creator_selector: str = ""
    tags_selector: str = ""
    media_selector: str = "img, video source"
    url_regex: str = ""
    next_page_selector: str = "a[rel='next'], a.next"


class AIScrapeResult(BaseModel):
    url: str
    domain: str
    creator_name: str = ""
    set_title: str = ""
    tags: list[str] = Field(default_factory=list)
    media_items: list[ScrapedMediaItem] = Field(default_factory=list)
    next_page_urls: list[str] = Field(default_factory=list)
    domain_recipe: SuggestedDomainRecipe | None = None
    used_recipe: bool = False
    fetch_method: str = "httpx"
    direct_provider: str = ""
    normalized_url: str = ""
    crawl_mode: str = "pagination"
    pages_visited: int = 1
    step_trace: list[str] = Field(default_factory=list)
    fallback_mode: bool = False
    fallback_reason: str = ""
    diagnostics: dict[str, Any] = Field(default_factory=dict)
    external_links: list[str] = Field(default_factory=list)
    referer: str = ""
    user_agent: str = ""


@dataclass
class FetchedPage:
    url: str
    final_url: str
    html: str
    network_media_urls: list[str] = field(default_factory=list)
    screenshot_b64: str | None = None
    fetch_method: str = "httpx"
    status_code: int | None = None
    user_agent: str = ""
    cookies_dict: dict[str, str] = field(default_factory=dict)
    json_payloads: list[Any] = field(default_factory=list)
    live_dims: dict[str, tuple[int, int]] = field(default_factory=dict)
    bg_urls: list[str] = field(default_factory=list)
    escalation_reason: str = ""
    captcha_detected: bool = False


@dataclass
class _HarvestCandidate:
    url: str
    media_type: Literal["image", "video", "audio", "other"]
    filename_hint: str = ""
    width: int | None = None
    height: int | None = None
    quality_score: int = 0
    in_main: bool = False
    in_noise: bool = False
    source_kind: str = "img"
    order: int = 0


@dataclass
class HarvestReport:
    items: list[ScrapedMediaItem]
    main_items: list[ScrapedMediaItem]
    raw_counts: dict[str, int]
    external_links: list[str]
    interactive_controls: list[dict[str, Any]]
    navigation_links: list[dict[str, Any]]
    next_page_urls: list[str]
    gallery_urls: list[str]
    lazy_ratio: float
    is_spa_shell: bool
    captcha_detected: bool


def normalize_domain(url: str) -> str:
    return urlparse(url).netloc.lower().removeprefix("www.")


def _canonical_url_no_frag(url: str) -> str:
    clean, _ = urldefrag((url or "").strip())
    return clean


def _media_canonical_key(url: str) -> str:
    """Canonical dedup key stripping query/fragment and WordPress -WxH thumbnail suffix."""
    parsed = urlparse(url)
    path = _WP_DIM_SUFFIX_RE.sub("", parsed.path.lower())
    return f"{parsed.scheme.lower()}://{parsed.netloc.lower()}{path}"


def _guess_media_type(url: str, hint_type: str = "") -> Literal["image", "video", "audio", "other"]:
    ht = (hint_type or "").lower()
    if ht in {"image", "video", "audio", "other"}:
        return ht  # type: ignore[return-value]
    if VIDEO_EXT_RE.search(url):
        return "video"
    if re.search(r"\.(?:mp3|m4a|wav|flac|ogg|opus)(?:[?#].*)?$", url, re.IGNORECASE):
        return "audio"
    return "image"


def _filename_hint_from_url(url: str, fallback: str = "") -> str:
    if fallback:
        return fallback.strip()[:120]
    path = urlparse(url).path.rstrip("/")
    tail = path.split("/")[-1] if path else ""
    return tail[:120]


def _pick_src_from_srcset(srcset: str) -> tuple[str, int]:
    """Return `(best_url, best_width_or_density_score)` from a `srcset` string."""
    best_url = ""
    best_score = -1
    for part in (srcset or "").split(","):
        pieces = part.strip().split()
        if not pieces:
            continue
        u = pieces[0].strip()
        if not u or u.startswith("data:"):
            continue
        score = 1
        if len(pieces) > 1:
            desc = pieces[1].lower()
            try:
                if desc.endswith("w"):
                    score = int(float(desc[:-1]))
                elif desc.endswith("x"):
                    score = int(float(desc[:-1]) * 1000)
            except ValueError:
                score = 1
        if score >= best_score:
            best_score = score
            best_url = u
    return best_url, max(0, best_score)


def _parse_int_attr(val: Any) -> int | None:
    if val is None:
        return None
    m = re.match(r"\s*(\d+)", str(val))
    if not m:
        return None
    try:
        n = int(m.group(1))
        return n if n > 0 else None
    except ValueError:
        return None


def _is_noise_url(url: str) -> bool:
    if not url or url.startswith(("data:", "blob:", "javascript:", "mailto:")):
        return True
    if not url.startswith(("http://", "https://")):
        return True
    if _EXT_SKIP_MEDIA_RE.search(url):
        return True
    if _NOISE_URL_RE.search(url):
        return True
    return False


def _element_context_flags(el: Tag) -> tuple[bool, bool, bool]:
    """Return `(in_main, in_noise, attr_looks_noise)` by inspecting element + ancestors."""
    attr_blob = " ".join(
        [
            str(el.get("alt") or ""),
            str(el.get("title") or ""),
            " ".join(el.get("class") or []) if isinstance(el.get("class"), list) else str(el.get("class") or ""),
            str(el.get("id") or ""),
        ]
    )
    attr_noise = bool(_NOISE_ATTR_RE.search(attr_blob))
    in_main = False
    in_noise = False
    depth = 0
    cur: Any = el
    while cur is not None and isinstance(cur, Tag) and depth < 10:
        tname = (cur.name or "").lower()
        cls_str = " ".join(cur.get("class") or []) if isinstance(cur.get("class"), list) else str(cur.get("class") or "")
        id_str = str(cur.get("id") or "")
        role_str = str(cur.get("role") or "")
        combined = f"{tname} {cls_str} {id_str} {role_str}"
        if not in_main and (tname in {"article", "main"} or role_str == "main" or _MAIN_CONTAINER_HINT_RE.search(combined)):
            in_main = True
        if not in_noise and (
            tname in {"nav", "header", "footer", "aside"} or _NOISE_CONTAINER_HINT_RE.search(combined)
        ):
            in_noise = True
        cur = cur.parent
        depth += 1
    return in_main, in_noise, attr_noise


def _extract_media_urls_from_json(obj: Any, base_url: str, *, _max_nodes: int = 4000) -> list[tuple[str, str]]:
    """Recursively harvest `(url, hint_type)` pairs from hydration / lightbox / API JSON blobs."""
    out: list[tuple[str, str]] = []
    seen: set[str] = set()
    visited_nodes = 0
    media_keys = (
        "url",
        "src",
        "original",
        "full",
        "full_url",
        "large",
        "high",
        "hi_res",
        "image",
        "img",
        "video",
        "video_url",
        "contenturl",
        "embedurl",
        "source",
        "file",
    )

    def walk(node: Any, depth: int = 0) -> None:
        nonlocal visited_nodes
        if depth > 12 or visited_nodes >= _max_nodes:
            return
        visited_nodes += 1
        if isinstance(node, str):
            s = node.strip()
            if s.startswith(("//", "/", "http://", "https://")) and MEDIA_EXT_RE.search(s):
                full = urljoin(base_url, s)
                if not _is_noise_url(full) and full not in seen:
                    seen.add(full)
                    out.append((full, _guess_media_type(full)))
            return
        if isinstance(node, list):
            for entry in node:
                walk(entry, depth + 1)
            return
        if isinstance(node, dict):
            # Prefer explicit high-res keys first
            for k in sorted(
                node.keys(),
                key=lambda key: 0 if any(mk in str(key).lower() for mk in media_keys) else 1,
            ):
                val = node[k]
                if isinstance(val, str):
                    s = val.strip()
                    if s.startswith(("//", "/", "http://", "https://")) and MEDIA_EXT_RE.search(s):
                        full = urljoin(base_url, s)
                        if not _is_noise_url(full) and full not in seen:
                            seen.add(full)
                            ht = "video" if "video" in str(k).lower() else ""
                            out.append((full, _guess_media_type(full, ht)))
                elif isinstance(val, (dict, list)):
                    walk(val, depth + 1)

    walk(obj)
    return out


def _extract_embedded_json_media(soup: BeautifulSoup, base_url: str, extra_payloads: list[Any] | None = None) -> list[tuple[str, str]]:
    found: list[tuple[str, str]] = []
    seen: set[str] = set()

    def _add(u: str, ht: str = "") -> None:
        if _is_noise_url(u) or u in seen:
            return
        seen.add(u)
        found.append((u, _guess_media_type(u, ht)))

    for script in soup.find_all("script"):
        sid = str(script.get("id") or "").lower()
        stype = str(script.get("type") or "").lower()
        txt = script.string or script.get_text() or ""
        if not txt or len(txt) > 1_500_000:
            continue
        is_json_script = sid == "__next_data__" or "json" in stype
        if is_json_script:
            try:
                parsed = json.loads(txt.strip())
                for u, ht in _extract_media_urls_from_json(parsed, base_url):
                    _add(u, ht)
                continue
            except Exception:
                pass
        # Check inline hydration / lightbox JS blobs
        if any(
            k in txt
            for k in (
                "__INITIAL_STATE__",
                "__NUXT__",
                "gallery",
                "lightbox",
                "elementor",
                "images",
                "photos",
                "media",
                "m3u8",
                ".mp4",
            )
        ):
            for m in _INLINE_JSON_MEDIA_RE.finditer(txt):
                raw_u = m.group(0).replace("\\/", "/")
                _add(raw_u)

    # Check Elementor / lightbox JSON data attributes
    for el in soup.find_all(attrs=True):
        for attr_name in ("data-settings", "data-gallery", "data-images", "data-media", "data-slides"):
            raw_val = el.get(attr_name)
            if not raw_val or not isinstance(raw_val, str):
                continue
            if "{" in raw_val or "[" in raw_val:
                try:
                    parsed = json.loads(raw_val)
                    for u, ht in _extract_media_urls_from_json(parsed, base_url):
                        _add(u, ht)
                except Exception:
                    for m in _INLINE_JSON_MEDIA_RE.finditer(raw_val):
                        _add(m.group(0).replace("\\/", "/"))

    for payload in extra_payloads or []:
        for u, ht in _extract_media_urls_from_json(payload, base_url):
            _add(u, ht)

    return found


def _build_control_selector(el: Tag, text: str) -> str:
    el_id = str(el.get("id") or "").strip()
    if el_id and re.match(r"^[A-Za-z_][\w-]*$", el_id):
        return f"#{el_id}"
    for attr in ("data-testid", "data-action", "data-role"):
        v = str(el.get(attr) or "").strip()
        if v and '"' not in v and "'" not in v:
            return f'{el.name}[{attr}="{v}"]'
    clean_txt = " ".join((text or "").split())[:60].replace('"', '\\"')
    if clean_txt:
        return f'{el.name}:has-text("{clean_txt}")'
    classes = [c for c in (el.get("class") or []) if isinstance(c, str) and re.match(r"^[A-Za-z_][\w-]*$", c)]
    if classes:
        return f"{el.name}." + ".".join(classes[:2])
    return el.name or "button"


def _extract_interactive_controls(soup: BeautifulSoup, base_url: str) -> list[dict[str, Any]]:
    controls: list[dict[str, Any]] = []
    seen_selectors: set[str] = set()
    idx = 0

    for el in soup.find_all(["button", "a", "input"]):
        tag_name = (el.name or "").lower()
        if tag_name == "input":
            itype = str(el.get("type") or "").lower()
            if itype not in {"button", "submit"}:
                continue
            txt = str(el.get("value") or el.get("aria-label") or "").strip()
        else:
            txt = el.get_text(" ", strip=True) or str(el.get("aria-label") or el.get("title") or "").strip()
        href = str(el.get("href") or "").strip() if tag_name == "a" else ""
        if _SKIP_NAV_TEXT_RE.search(txt):
            continue
        if href and not href.startswith(("#", "javascript:")) and _SKIP_NAV_PATH_RE.search(href):
            continue

        attr_hint = " ".join(
            [
                txt,
                str(el.get("id") or ""),
                " ".join(el.get("class") or []) if isinstance(el.get("class"), list) else str(el.get("class") or ""),
                str(el.get("aria-label") or ""),
            ]
        )
        kind = ""
        if _CONFIRMATION_RE.search(attr_hint):
            kind = "confirmation"
        elif _LOAD_MORE_RE.search(attr_hint):
            kind = "load_more"
        elif _NEXT_TEXT_RE.search(txt) or (tag_name == "a" and "next" in _rel_tokens(el)):
            kind = "next"
        else:
            continue

        # Skip huge paragraph-wrapping anchor tags
        if len(txt) > 90:
            continue
        selector = _build_control_selector(el, txt)
        if selector in seen_selectors:
            continue
        seen_selectors.add(selector)
        idx += 1
        controls.append(
            {
                "id": f"btn_{idx}",
                "kind": kind,
                "text": (txt or kind)[:80],
                "tag": tag_name,
                "selector": selector,
                "href": urljoin(base_url, href) if href and not href.startswith(("#", "javascript:")) else "",
            }
        )
        if len(controls) >= 25:
            break
    return controls


def _rel_tokens(el: Tag) -> set[str]:
    rel = el.get("rel")
    if isinstance(rel, list):
        return {str(x).strip().lower() for x in rel if str(x).strip()}
    if isinstance(rel, str):
        return {x.strip().lower() for x in rel.split() if x.strip()}
    return set()


def _extract_navigation_and_external_links(
    soup: BeautifulSoup,
    base_url: str,
) -> tuple[list[dict[str, Any]], list[str], list[str], list[str]]:
    """Return `(nav_links, next_page_urls, gallery_urls, external_download_links)`."""
    root_domain = normalize_domain(base_url)
    cur_canonical = _canonical_url_no_frag(base_url)
    nav_links: list[dict[str, Any]] = []
    next_urls: list[str] = []
    gallery_scored: list[tuple[int, str, str]] = []
    external_links: list[str] = []
    seen_nav: set[str] = set()
    seen_ext: set[str] = set()
    seen_next: set[str] = set()

    for a in soup.find_all("a", href=True):
        raw_href = str(a["href"]).strip()
        if not raw_href or raw_href.startswith(("#", "javascript:", "mailto:", "tel:")):
            continue
        full_with_frag = urljoin(base_url, raw_href)
        if not full_with_frag.startswith(("http://", "https://")):
            continue
        parsed_raw = urlparse(full_with_frag)
        host = parsed_raw.netloc.lower().removeprefix("www.")
        txt = " ".join(a.get_text(" ", strip=True).split())[:80]

        if _EXTERNAL_HOST_RE.search(host):
            # Preserve URL fragments (critical for MEGA decryption keys like #KEY)
            if full_with_frag not in seen_ext:
                seen_ext.add(full_with_frag)
                external_links.append(full_with_frag)
            continue

        full = _canonical_url_no_frag(full_with_frag)
        parsed = urlparse(full)

        if MEDIA_EXT_RE.search(full):
            continue
        if full == cur_canonical:
            continue
        if host != root_domain:
            continue
        if _SKIP_NAV_PATH_RE.search(full) or _SKIP_NAV_TEXT_RE.search(txt):
            continue

        rels = _rel_tokens(a)
        is_next = "next" in rels or bool(_NEXT_TEXT_RE.search(txt))
        is_page_link = bool(_PAGE_PARAM_RE.search(full))
        has_img = a.find("img") is not None

        if is_next:
            if full not in seen_next:
                seen_next.add(full)
                next_urls.append(full)
            if full not in seen_nav:
                seen_nav.add(full)
                nav_links.append({"url": full, "text": txt or "Next", "kind": "next_page"})
            continue

        # Score candidate gallery / child set links
        score = 0
        if has_img:
            score += 40
        if _GALLERY_PATH_RE.search(parsed.path):
            score += 30
        if is_page_link and parsed.path == urlparse(cur_canonical).path:
            score += 20
        in_main, in_noise, _ = _element_context_flags(a)
        if in_main:
            score += 15
        if in_noise:
            score -= 30
        if txt and len(txt) >= 4:
            score += 5
        if score >= 20:
            gallery_scored.append((score, full, txt or parsed.path))

    # Deduplicate and sort gallery links (higher score first)
    gallery_urls: list[str] = []
    seen_gal: set[str] = set()
    for score, full, txt in sorted(gallery_scored, key=lambda x: -x[0]):
        if full in seen_gal:
            continue
        seen_gal.add(full)
        is_same_path_page = bool(_PAGE_PARAM_RE.search(full)) and urlparse(full).path == urlparse(cur_canonical).path
        if is_same_path_page:
            if full not in seen_next:
                seen_next.add(full)
                next_urls.append(full)
        else:
            gallery_urls.append(full)
        if full not in seen_nav:
            seen_nav.add(full)
            nav_links.append(
                {
                    "url": full,
                    "text": txt,
                    "kind": "page_link" if is_same_path_page else "gallery",
                }
            )
        if len(nav_links) >= 35:
            break

    # Add compact IDs
    for i, entry in enumerate(nav_links, start=1):
        entry["id"] = f"lnk_{i}"

    return nav_links, next_urls, gallery_urls, external_links


def harvest_media_deterministic(
    html: str,
    base_url: str,
    *,
    network_media_urls: list[str] | None = None,
    json_payloads: list[Any] | None = None,
    live_dims: dict[str, tuple[int, int]] | None = None,
    bg_urls: list[str] | None = None,
) -> HarvestReport:
    """Extract high-res media deterministically from HTML, JSON blobs, CSS backgrounds, and network captures."""
    soup = BeautifulSoup(html or "", "html.parser")
    captcha_detected = has_interactive_captcha_marker(html or "")
    is_spa_shell = bool(_SPA_SHELL_RE.search(html or ""))

    raw_imgs = 0
    raw_videos = 0
    raw_links = 0
    json_urls = 0
    net_urls = 0
    filtered_noise = 0
    lazy_count = 0

    candidates_by_key: dict[str, _HarvestCandidate] = {}
    suppressed_thumb_urls: set[str] = set()
    order_counter = 0

    def register(
        raw_u: str,
        *,
        source_kind: str,
        quality_score: int,
        hint_type: str = "",
        filename_hint: str = "",
        width: int | None = None,
        height: int | None = None,
        in_main: bool = False,
        in_noise: bool = False,
        attr_noise: bool = False,
    ) -> bool:
        nonlocal filtered_noise, order_counter
        s = (raw_u or "").strip()
        if not s:
            return False
        if s.startswith("data:"):
            filtered_noise += 1
            return False
        full = urljoin(base_url, s)
        if _is_noise_url(full):
            filtered_noise += 1
            return False

        mtype = _guess_media_type(full, hint_type)

        # Check live rendered dimensions if Playwright provided them
        if live_dims and full in live_dims and mtype == "image":
            lw, lh = live_dims[full]
            if lw > 0 and lh > 0:
                width = width or lw
                height = height or lh
                if min(lw, lh) <= 2 or max(lw, lh) <= 48:
                    filtered_noise += 1
                    return False

        # Tiny explicit HTML dimensions (1x1 trackers, <=16px icons, <=48px square icons)
        if mtype == "image" and width is not None and height is not None:
            if min(width, height) <= 2 or (width <= 16 or height <= 16) or (width <= 48 and height <= 48 and attr_noise):
                filtered_noise += 1
                return False

        if attr_noise and mtype == "image" and not in_main:
            filtered_noise += 1
            return False

        score = quality_score
        if _WP_DIM_SUFFIX_RE.search(full):
            score -= 25
        if _THUMB_PATH_RE.search(urlparse(full).path):
            score -= 15
        if width and height:
            score += min(30, int(max(width, height) / 100))
        if in_main:
            score += 12
        if in_noise:
            score -= 25

        key = _media_canonical_key(full)
        existing = candidates_by_key.get(key)
        if existing is not None:
            if score > existing.quality_score:
                candidates_by_key[key] = _HarvestCandidate(
                    url=full,
                    media_type=mtype,
                    filename_hint=filename_hint or existing.filename_hint or _filename_hint_from_url(full),
                    width=width or existing.width,
                    height=height or existing.height,
                    quality_score=score,
                    in_main=in_main or existing.in_main,
                    in_noise=in_noise and existing.in_noise,
                    source_kind=source_kind,
                    order=existing.order,
                )
            return True

        order_counter += 1
        candidates_by_key[key] = _HarvestCandidate(
            url=full,
            media_type=mtype,
            filename_hint=filename_hint or _filename_hint_from_url(full),
            width=width,
            height=height,
            quality_score=score,
            in_main=in_main,
            in_noise=in_noise,
            source_kind=source_kind,
            order=order_counter,
        )
        return True

    # 1. Parent <a href="...media"> wrapping thumbnail <img> (prefer full-res link!)
    for a in soup.find_all("a", href=True):
        raw_links += 1
        href = str(a["href"]).strip()
        full_href = urljoin(base_url, href)
        if MEDIA_EXT_RE.search(full_href) and not _is_noise_url(full_href):
            in_main, in_noise, attr_noise = _element_context_flags(a)
            alt_txt = ""
            child_img = a.find("img")
            if child_img is not None:
                alt_txt = str(child_img.get("alt") or "")
                # Mark wrapped thumbnail URLs as suppressed so full-res link wins cleanly
                for t_attr in ("src", "data-src", "data-lazy-src", "data-original"):
                    tv = str(child_img.get(t_attr) or "").strip()
                    if tv and not tv.startswith("data:"):
                        t_full = urljoin(base_url, tv)
                        if t_full != full_href:
                            suppressed_thumb_urls.add(t_full)
            register(
                full_href,
                source_kind="link_media",
                quality_score=55,
                filename_hint=alt_txt or _filename_hint_from_url(full_href),
                in_main=in_main,
                in_noise=in_noise,
                attr_noise=attr_noise,
            )

    # 2. <picture><source srcset=...>
    for pic in soup.find_all("picture"):
        in_main, in_noise, attr_noise = _element_context_flags(pic)
        for src_el in pic.find_all("source"):
            raw_srcset = str(src_el.get("data-srcset") or src_el.get("srcset") or "").strip()
            best_u, _ = _pick_src_from_srcset(raw_srcset)
            if not best_u:
                best_u = str(src_el.get("data-src") or src_el.get("src") or "").strip()
            if best_u:
                register(
                    best_u,
                    source_kind="picture_source",
                    quality_score=38,
                    in_main=in_main,
                    in_noise=in_noise,
                    attr_noise=attr_noise,
                )

    # 3. <img> elements (full-res data-* and highest srcset candidate)
    for img in soup.find_all("img"):
        raw_imgs += 1
        in_main, in_noise, attr_noise = _element_context_flags(img)
        w = _parse_int_attr(img.get("width"))
        h = _parse_int_attr(img.get("height"))
        alt = str(img.get("alt") or "")

        raw_src_attr = str(img.get("src") or "").strip()
        has_lazy_attr = any(
            str(img.get(k) or "").strip()
            for k in (
                "data-src",
                "data-lazy-src",
                "data-original",
                "data-full-url",
                "data-large-file",
                "data-hi-res-src",
                "data-zoom-image",
                "data-srcset",
            )
        )
        if raw_src_attr.startswith("data:") or (not raw_src_attr and has_lazy_attr) or (
            raw_src_attr and _NOISE_URL_RE.search(raw_src_attr) and has_lazy_attr
        ):
            lazy_count += 1

        chosen = ""
        score = 15
        for attr_name, attr_score in (
            ("data-full-url", 48),
            ("data-large-file", 46),
            ("data-hi-res-src", 45),
            ("data-zoom-image", 44),
            ("data-original", 42),
        ):
            v = str(img.get(attr_name) or "").strip()
            if v and not v.startswith("data:"):
                chosen = v
                score = attr_score
                break

        raw_srcset = str(img.get("data-srcset") or img.get("srcset") or "").strip()
        if raw_srcset:
            best_ss, _ = _pick_src_from_srcset(raw_srcset)
            if best_ss and (not chosen or score < 42):
                chosen = best_ss
                score = 36

        if not chosen:
            for attr_name, attr_score in (
                ("data-lazy-src", 24),
                ("data-src", 24),
                ("src", 14),
            ):
                v = str(img.get(attr_name) or "").strip()
                if v and not v.startswith("data:"):
                    chosen = v
                    score = attr_score
                    break

        if not chosen:
            filtered_noise += 1
            continue

        full_chosen = urljoin(base_url, chosen)
        if full_chosen in suppressed_thumb_urls:
            continue

        # Reject bare 1x1 HTML attrs before registration
        if w is not None and h is not None and (w <= 2 or h <= 2):
            filtered_noise += 1
            continue

        register(
            full_chosen,
            source_kind="img",
            quality_score=score,
            hint_type="image",
            filename_hint=alt or _filename_hint_from_url(full_chosen),
            width=w,
            height=h,
            in_main=in_main,
            in_noise=in_noise,
            attr_noise=attr_noise,
        )

    # 4. <video> / <source> / poster
    for vid in soup.find_all("video"):
        raw_videos += 1
        in_main, in_noise, attr_noise = _element_context_flags(vid)
        vsrc = str(vid.get("data-src") or vid.get("src") or "").strip()
        if vsrc:
            register(vsrc, source_kind="video", quality_score=50, hint_type="video", in_main=in_main, in_noise=in_noise)
        poster = str(vid.get("poster") or "").strip()
        if poster:
            register(poster, source_kind="video_poster", quality_score=8, hint_type="image", in_main=in_main, in_noise=in_noise, attr_noise=attr_noise)
        for src_el in vid.find_all("source"):
            ssrc = str(src_el.get("data-src") or src_el.get("src") or "").strip()
            if ssrc:
                register(ssrc, source_kind="video_source", quality_score=48, hint_type="video", in_main=in_main, in_noise=in_noise)

    # Standalone <source> outside <picture>/<video>
    for src_el in soup.find_all("source"):
        if src_el.parent and src_el.parent.name in {"picture", "video"}:
            continue
        raw_videos += 1
        ssrc = str(src_el.get("data-src") or src_el.get("src") or "").strip()
        if ssrc:
            register(ssrc, source_kind="source", quality_score=30)

    # 5. Inline CSS background-image
    for el in soup.find_all(style=True):
        style_txt = str(el.get("style") or "")
        for m in _CSS_BG_URL_RE.finditer(style_txt):
            u = m.group(1).strip()
            if u and not u.startswith("data:"):
                in_main, in_noise, attr_noise = _element_context_flags(el)
                register(u, source_kind="css_bg", quality_score=10, in_main=in_main, in_noise=in_noise, attr_noise=attr_noise)

    for bgu in bg_urls or []:
        register(bgu, source_kind="computed_bg", quality_score=12)

    # 6. Embedded JSON hydration / lightbox / XHR JSON payloads
    for ju, jtype in _extract_embedded_json_media(soup, base_url, extra_payloads=json_payloads):
        json_urls += 1
        register(ju, source_kind="json_blob", quality_score=34, hint_type=jtype, in_main=True)

    # 7. Network-captured media URLs from Playwright
    for nu in network_media_urls or []:
        net_urls += 1
        register(nu, source_kind="network", quality_score=38, in_main=True)

    ordered = sorted(candidates_by_key.values(), key=lambda c: c.order)
    # Remove any suppressed thumb URLs that somehow entered before their parent link
    final_cands = [c for c in ordered if c.url not in suppressed_thumb_urls]
    main_cands = [c for c in final_cands if c.in_main and not c.in_noise]

    to_model = lambda c: ScrapedMediaItem(
        url=c.url,
        media_type=c.media_type,
        filename_hint=c.filename_hint,
        width=c.width,
        height=c.height,
    )
    items = [to_model(c) for c in final_cands]
    main_items = [to_model(c) for c in main_cands]

    controls = _extract_interactive_controls(soup, base_url)
    nav_links, next_urls, gallery_urls, ext_links = _extract_navigation_and_external_links(soup, base_url)

    lazy_ratio = (lazy_count / raw_imgs) if raw_imgs > 0 else 0.0
    raw_counts = {
        "raw_imgs": raw_imgs,
        "raw_videos": raw_videos,
        "raw_links": raw_links,
        "json_urls": json_urls,
        "network_urls": net_urls,
        "filtered_noise": filtered_noise,
        "kept": len(items),
    }

    return HarvestReport(
        items=items,
        main_items=main_items,
        raw_counts=raw_counts,
        external_links=ext_links,
        interactive_controls=controls,
        navigation_links=nav_links,
        next_page_urls=next_urls,
        gallery_urls=gallery_urls,
        lazy_ratio=lazy_ratio,
        is_spa_shell=is_spa_shell,
        captcha_detected=captcha_detected,
    )


def _should_escalate_to_playwright(page: FetchedPage, report: HarvestReport) -> str:
    """Return non-empty escalation reason if `auto` mode should retry in Playwright."""
    if page.captcha_detected or report.captcha_detected:
        # Never try to bypass an interactive CAPTCHA in Playwright
        return ""
    if page.status_code in {403, 429, 503}:
        return f"Fast HTTP returned HTTP {page.status_code}"
    low = (page.html or "").lower()
    if is_cloudflare_js_challenge(page.html, page.status_code or 200):
        return "Cloudflare/JS challenge detected"
    if "enable javascript" in low or "javascript is required" in low:
        return "Page requires JavaScript"
    if report.is_spa_shell and len(report.items) < 3:
        return f"SPA/hydration shell with only {len(report.items)} valid item(s)"
    if report.raw_counts["raw_imgs"] >= 2 and report.lazy_ratio >= 0.5:
        return f"Mostly lazy/placeholder images ({int(report.lazy_ratio * 100)}%)"
    if len(report.items) < 3:
        return f"Fast HTTP found only {len(report.items)} valid item(s)"
    return ""


def resolve_creds_for_url(
    db: Database,
    url: str,
    explicit_site_key: str = "",
) -> tuple[str, dict[str, Any] | None]:
    """Resolve stored encrypted credentials from explicit site_key or matching URL domain."""
    if explicit_site_key and explicit_site_key != "auto":
        return explicit_site_key, db.get_site_credentials(explicit_site_key)

    domain = normalize_domain(url)
    domain_map = {
        "x.com": "twitter",
        "twitter.com": "twitter",
        "reddit.com": "reddit",
        "mega.nz": "mega",
        "mega.co.nz": "mega",
        "mega.app": "mega",
        "mediafire.com": "mediafire",
    }
    for d, skey in domain_map.items():
        if domain == d or domain.endswith(f".{d}"):
            return skey, db.get_site_credentials(skey)

    for src in db.list_sources(provider_type="custom"):
        base = src.get("base_url") or ""
        if base and normalize_domain(base) == domain:
            return src["site_key"], db.get_site_credentials(src["site_key"])

    return "", None


def _build_playwright_cookies(cookies_raw: str, target_url: str) -> list[dict[str, Any]]:
    parsed = parse_cookies(cookies_raw)
    if not parsed.entries:
        return []
    target_host = urlparse(target_url).hostname or ""
    pw_cookies: list[dict[str, Any]] = []
    for e in parsed.entries:
        cookie_obj: dict[str, Any] = {
            "name": e.name,
            "value": e.value,
            "path": e.path or "/",
            "secure": bool(e.secure),
        }
        if e.domain:
            cookie_obj["domain"] = e.domain
        elif target_host:
            cookie_obj["domain"] = target_host
        if e.expires and e.expires > 0:
            cookie_obj["expires"] = e.expires
        pw_cookies.append(cookie_obj)
    return pw_cookies


async def _fetch_via_httpx(
    url: str,
    headers: dict[str, str],
    cookies: dict[str, str],
    timeout_sec: float = 25.0,
) -> FetchedPage:
    safe_headers = {k: _latin1_safe(str(v)) for k, v in (headers or {}).items()}
    async with httpx.AsyncClient(
        headers=safe_headers, cookies=cookies, follow_redirects=True, timeout=timeout_sec
    ) as client:
        resp = await client.get(url)
        final_u = str(resp.url)
        merged_cookies = dict(cookies or {})
        try:
            for k, v in resp.cookies.items():
                merged_cookies[str(k)] = str(v)
        except Exception:
            pass
        html_text = resp.text or ""
        return FetchedPage(
            url=url,
            final_url=final_u,
            html=html_text,
            network_media_urls=[],
            screenshot_b64=None,
            fetch_method="httpx",
            status_code=resp.status_code,
            user_agent=safe_headers.get("User-Agent", DEFAULT_BROWSER_UA),
            cookies_dict=merged_cookies,
            captcha_detected=has_interactive_captcha_marker(html_text),
        )


class _AgentBrowserSession:
    """Persistent Playwright browser session supporting auto-scroll, XHR capture, clicking, and pagination."""

    def __init__(
        self,
        *,
        headers: dict[str, str],
        cookies_raw: str,
        chromium_path: str = "",
        capture_screenshot: bool = False,
    ):
        self.headers = headers
        self.cookies_raw = cookies_raw
        self.chromium_path = chromium_path
        self.capture_screenshot = capture_screenshot
        self._pw_cm: Any = None
        self._pw: Any = None
        self.browser: Any = None
        self.context: Any = None
        self.page: Any = None
        self.engine_used: str = "playwright-chromium"
        self.captured_media: list[str] = []
        self._seen_media: set[str] = set()
        self.json_payloads: list[Any] = []
        self._pending_json_tasks: list[asyncio.Task[None]] = []
        self.last_status_code: int | None = None

    async def start(self, seed_url: str) -> None:
        from playwright.async_api import async_playwright

        self._pw_cm = async_playwright()
        self._pw = await self._pw_cm.__aenter__()
        self.browser, self.engine_used = await launch_playwright_browser(
            self._pw, chromium_path=self.chromium_path
        )
        ua = self.headers.get("User-Agent") or DEFAULT_BROWSER_UA
        extra_headers = {
            k: _latin1_safe(str(v))
            for k, v in (self.headers or {}).items()
            if k.lower() != "user-agent"
        }
        self.context = await self.browser.new_context(
            user_agent=ua,
            extra_http_headers=extra_headers or None,
            viewport={"width": 1280, "height": 900},
        )
        if self.cookies_raw.strip():
            pw_cookies = _build_playwright_cookies(self.cookies_raw, seed_url)
            if pw_cookies:
                try:
                    await self.context.add_cookies(pw_cookies)
                except Exception:
                    pass

        self.page = await self.context.new_page()

        def _on_popup(new_page: Any) -> None:
            if new_page is not self.page:
                asyncio.create_task(self._safe_close_popup(new_page))

        try:
            self.context.on("page", _on_popup)
        except Exception:
            pass

        async def _route_handler(route: Any) -> None:
            try:
                r_url = str(route.request.url)
                if _AD_ABORT_RE.search(r_url):
                    await route.abort()
                else:
                    await route.continue_()
            except Exception:
                pass

        try:
            await self.page.route("**/*", _route_handler)
        except Exception:
            pass

        def _on_response(resp: Any) -> None:
            try:
                r_url = str(resp.url)
                if _AD_ABORT_RE.search(r_url):
                    return
                hdrs = resp.headers or {}
                ct = str(hdrs.get("content-type") or "").lower()
                cl_raw = hdrs.get("content-length")
                cl = int(cl_raw) if cl_raw and str(cl_raw).isdigit() else None

                is_media_ext = bool(MEDIA_EXT_RE.search(r_url)) and not _EXT_SKIP_MEDIA_RE.search(r_url)
                is_video_ct = ct.startswith("video/") or "mpegurl" in ct
                is_big_img_ct = ct.startswith("image/") and "svg" not in ct and (cl is None or cl >= 15000)

                if (is_media_ext or is_video_ct or is_big_img_ct) and not _is_noise_url(r_url):
                    if r_url not in self._seen_media:
                        self._seen_media.add(r_url)
                        self.captured_media.append(r_url)

                if (
                    "application/json" in ct
                    and len(self.json_payloads) < 15
                    and len(self._pending_json_tasks) < 20
                    and (cl is None or cl <= 512_000)
                ):
                    self._pending_json_tasks.append(asyncio.create_task(self._read_json_response(resp)))
            except Exception:
                pass

        self.page.on("response", _on_response)

    async def _safe_close_popup(self, popup: Any) -> None:
        try:
            if not popup.is_closed():
                await popup.close()
        except Exception:
            pass

    async def _read_json_response(self, resp: Any) -> None:
        try:
            if resp.status >= 400:
                return
            data = await asyncio.wait_for(resp.json(), timeout=3.0)
            if isinstance(data, (dict, list)) and len(self.json_payloads) < 15:
                self.json_payloads.append(data)
        except Exception:
            pass

    async def _drain_json_tasks(self) -> None:
        if not self._pending_json_tasks:
            return
        tasks = list(self._pending_json_tasks)
        self._pending_json_tasks.clear()
        await asyncio.gather(*tasks, return_exceptions=True)

    async def _auto_scroll(self, max_scrolls: int = 6) -> None:
        prev_h = 0
        for _ in range(max_scrolls):
            try:
                cur_h = await self.page.evaluate(
                    "() => { window.scrollBy(0, Math.max(600, window.innerHeight * 0.9)); return document.body ? document.body.scrollHeight : 0; }"
                )
            except Exception:
                break
            await asyncio.sleep(0.35)
            try:
                await self.page.wait_for_load_state("networkidle", timeout=2000)
            except Exception:
                pass
            if isinstance(cur_h, (int, float)) and cur_h <= prev_h:
                break
            prev_h = int(cur_h or 0)
        try:
            await self.page.evaluate("() => window.scrollTo(0, 0)")
        except Exception:
            pass

    async def _collect_live_dom_state(self) -> tuple[dict[str, tuple[int, int]], list[str]]:
        live_dims: dict[str, tuple[int, int]] = {}
        bg_urls: list[str] = []
        try:
            info = await self.page.evaluate(
                """() => {
                    const dims = {};
                    for (const img of document.querySelectorAll('img')) {
                        const s = img.currentSrc || img.getAttribute('src') || img.getAttribute('data-src') || '';
                        if (s && img.naturalWidth > 0 && img.naturalHeight > 0) {
                            dims[s] = [img.naturalWidth, img.naturalHeight];
                        }
                    }
                    const bgs = [];
                    for (const el of document.querySelectorAll('div,section,figure,article,a,span')) {
                        if (bgs.length >= 60) break;
                        const bg = getComputedStyle(el).backgroundImage || '';
                        if (bg && bg.includes('url(') && !bg.includes('data:')) {
                            bgs.push(bg);
                        }
                    }
                    return { dims, bgs };
                }"""
            )
            for u, wh in (info.get("dims") or {}).items():
                if isinstance(wh, list) and len(wh) == 2:
                    live_dims[str(u)] = (int(wh[0]), int(wh[1]))
            for raw_bg in info.get("bgs") or []:
                for m in _CSS_BG_URL_RE.finditer(f"background-image: {raw_bg}"):
                    u = m.group(1).strip()
                    if u and not u.startswith("data:"):
                        bg_urls.append(u)
        except Exception:
            pass
        return live_dims, bg_urls

    async def _snapshot(self, requested_url: str, *, scroll: bool = True) -> FetchedPage:
        if scroll:
            await self._auto_scroll()
        await self._drain_json_tasks()
        html_content = await self.page.content()
        final_url = str(self.page.url)
        live_dims, bg_urls = await self._collect_live_dom_state()

        cookies_dict: dict[str, str] = {}
        try:
            for c in await self.context.cookies():
                if c.get("name"):
                    cookies_dict[str(c["name"])] = str(c.get("value") or "")
        except Exception:
            pass

        screenshot_b64: str | None = None
        if self.capture_screenshot:
            try:
                png_bytes = await self.page.screenshot(type="png", full_page=False)
                screenshot_b64 = base64.b64encode(png_bytes).decode("ascii")
            except Exception:
                screenshot_b64 = None

        return FetchedPage(
            url=requested_url,
            final_url=final_url,
            html=html_content,
            network_media_urls=list(self.captured_media),
            screenshot_b64=screenshot_b64,
            fetch_method=self.engine_used,
            status_code=self.last_status_code,
            user_agent=self.headers.get("User-Agent") or DEFAULT_BROWSER_UA,
            cookies_dict=cookies_dict,
            json_payloads=list(self.json_payloads),
            live_dims=live_dims,
            bg_urls=bg_urls,
            captcha_detected=has_interactive_captcha_marker(html_content),
        )

    async def goto(self, url: str, *, timeout_ms: int = 30000) -> FetchedPage:
        resp = await self.page.goto(url, wait_until="domcontentloaded", timeout=timeout_ms)
        self.last_status_code = resp.status if resp is not None else None
        try:
            await self.page.wait_for_load_state("networkidle", timeout=6000)
        except Exception:
            pass
        return await self._snapshot(url, scroll=True)

    async def click_control(self, control: dict[str, Any], *, timeout_ms: int = 10000) -> FetchedPage:
        selector = str(control.get("selector") or "").strip()
        if not selector:
            raise RuntimeError("Control has empty selector")
        loc = self.page.locator(selector).first
        await loc.click(timeout=timeout_ms)
        await asyncio.sleep(0.5)
        try:
            await self.page.wait_for_load_state("networkidle", timeout=5000)
        except Exception:
            pass
        return await self._snapshot(str(self.page.url), scroll=True)

    async def close(self) -> None:
        await self._drain_json_tasks()
        if self.browser is not None:
            try:
                await self.browser.close()
            except Exception:
                pass
            self.browser = None
        if self._pw_cm is not None:
            try:
                await self._pw_cm.__aexit__(None, None, None)
            except Exception:
                pass
            self._pw_cm = None


async def _fetch_via_playwright(
    url: str,
    headers: dict[str, str],
    cookies_raw: str,
    chromium_path: str = "",
    capture_screenshot: bool = False,
) -> FetchedPage:
    session = _AgentBrowserSession(
        headers=headers,
        cookies_raw=cookies_raw,
        chromium_path=chromium_path,
        capture_screenshot=capture_screenshot,
    )
    try:
        await session.start(url)
        return await session.goto(url)
    finally:
        await session.close()


async def fetch_page_for_ai(
    url: str,
    *,
    creds: dict[str, Any] | None = None,
    strategy: str = "auto",
    chromium_path: str = "",
    capture_screenshot: bool = False,
) -> FetchedPage:
    """Fetch a URL using httpx or Playwright with stored cookies/headers and smart auto-escalation."""
    headers, cookies = build_httpx_headers_and_cookies(creds)
    cookies_raw = (creds or {}).get("cookies_raw") or ""

    if strategy == "httpx":
        return await _fetch_via_httpx(url, headers, cookies)

    if strategy == "playwright":
        try:
            return await _fetch_via_playwright(
                url,
                headers,
                cookies_raw,
                chromium_path=chromium_path,
                capture_screenshot=capture_screenshot,
            )
        except Exception as exc:
            fallback = await _fetch_via_httpx(url, headers, cookies)
            fallback.escalation_reason = f"Playwright failed ({type(exc).__name__}); fell back to Fast HTTP"
            return fallback

    # strategy == "auto": try fast httpx first; escalate to Playwright when needed
    http_page: FetchedPage | None = None
    escalation_reason = ""
    try:
        http_page = await _fetch_via_httpx(url, headers, cookies)
        http_report = harvest_media_deterministic(http_page.html, http_page.final_url)
        if http_report.captcha_detected:
            http_page.captcha_detected = True
            return http_page
        escalation_reason = _should_escalate_to_playwright(http_page, http_report)
        if not escalation_reason:
            return http_page
    except Exception as exc:
        escalation_reason = f"Fast HTTP error ({type(exc).__name__})"

    try:
        pw_page = await _fetch_via_playwright(
            url,
            headers,
            cookies_raw,
            chromium_path=chromium_path,
            capture_screenshot=capture_screenshot,
        )
        pw_page.escalation_reason = f"{escalation_reason} -> escalated to Browser ({pw_page.fetch_method})"
        return pw_page
    except Exception as exc:
        if http_page is not None:
            http_page.escalation_reason = (
                f"{escalation_reason}; Browser unavailable ({type(exc).__name__}), kept Fast HTTP"
            )
            return http_page
        raise


def clean_html_for_llm(
    html: str,
    base_url: str,
    network_media_urls: list[str] | None = None,
    max_chars: int = 24000,
    json_payloads: list[Any] | None = None,
    live_dims: dict[str, tuple[int, int]] | None = None,
    bg_urls: list[str] | None = None,
) -> str:
    """Build a compact noise-filtered DOM + harvested full-res media summary for the LLM."""
    report = harvest_media_deterministic(
        html,
        base_url,
        network_media_urls=network_media_urls,
        json_payloads=json_payloads,
        live_dims=live_dims,
        bg_urls=bg_urls,
    )
    soup = BeautifulSoup(html or "", "html.parser")
    for tag in soup(["script", "style", "noscript", "svg"]):
        tag.decompose()

    title = soup.title.get_text(" ", strip=True) if soup.title else ""
    h1 = soup.find("h1")
    h1_text = h1.get_text(" ", strip=True) if h1 else ""

    meta_lines: list[str] = []
    for m in soup.find_all("meta"):
        name = m.get("property") or m.get("name") or ""
        val = (m.get("content") or "").strip()
        if name in {"og:title", "og:description", "description", "keywords"} and val:
            meta_lines.append(f"{name}: {val[:250]}")

    media_lines = [
        f"[{it.media_type}] {it.url}" + (f" ({it.filename_hint[:50]})" if it.filename_hint else "")
        for it in report.items[:220]
    ]
    nav_lines = [
        f"[{nl['kind']}] {nl['url']} ({nl['text'][:50]})"
        for nl in report.navigation_links[:25]
    ]
    ctrl_lines = [
        f"[{c['id']}:{c['kind']}] {c['text'][:50]}"
        for c in report.interactive_controls[:15]
    ]
    ext_lines = report.external_links[:15]

    body_text = soup.get_text("\n", strip=True)
    text_lines = [line for line in body_text.splitlines() if line.strip()][:80]

    sections = [
        f"URL: {base_url}",
        f"TITLE: {title}",
        f"H1: {h1_text}",
        "META:\n" + "\n".join(meta_lines[:10]),
        "TEXT_SNIPPET:\n" + "\n".join(text_lines)[:4000],
        "MEDIA_AND_LINKS:\n" + "\n".join(media_lines),
    ]
    if ctrl_lines:
        sections.append("INTERACTIVE_CONTROLS:\n" + "\n".join(ctrl_lines))
    if nav_lines:
        sections.append("NAV_LINKS:\n" + "\n".join(nav_lines))
    if ext_lines:
        sections.append("EXTERNAL_DOWNLOAD_LINKS:\n" + "\n".join(ext_lines))
    return "\n\n".join(sections)[:max_chars]


def _build_page_snapshot_for_llm(
    *,
    html: str,
    page_url: str,
    report: HarvestReport,
    crawl_mode: str,
    step: int,
    max_steps: int,
    visited_urls: set[str],
) -> str:
    """Build compact structured snapshot for the agentic navigation step."""
    soup = BeautifulSoup(html or "", "html.parser")
    for tag in soup(["script", "style", "noscript", "svg"]):
        tag.decompose()
    title = soup.title.get_text(" ", strip=True) if soup.title else ""
    h1 = soup.find("h1")
    h1_text = h1.get_text(" ", strip=True) if h1 else ""
    vid_count = sum(1 for m in report.items if m.media_type == "video")
    img_count = len(report.items) - vid_count

    unvisited_nav = [
        nl for nl in report.navigation_links if _canonical_url_no_frag(nl["url"]) not in visited_urls
    ][:25]
    controls = report.interactive_controls[:20]

    snapshot = {
        "url": page_url,
        "title": title[:160],
        "h1": h1_text[:160],
        "crawl_mode": crawl_mode,
        "step": step,
        "max_steps": max_steps,
        "visited_count": len(visited_urls),
        "harvested_media_summary": {
            "total": len(report.items),
            "images": img_count,
            "videos": vid_count,
            "sample_urls": [m.url for m in report.items[:40]],
        },
        "external_links": report.external_links[:15],
        "interactive_controls": [
            {"id": c["id"], "kind": c["kind"], "text": c["text"]} for c in controls
        ],
        "navigation_links": [
            {"id": nl["id"], "kind": nl["kind"], "text": nl["text"], "url": nl["url"]}
            for nl in unvisited_nav
        ],
    }
    return json.dumps(snapshot, ensure_ascii=False, indent=2)[:22000]


def apply_domain_recipe(
    *,
    url: str,
    html: str,
    recipe: dict[str, Any],
    network_media_urls: list[str] | None = None,
    fetch_method: str = "httpx",
) -> AIScrapeResult:
    """Apply deterministic CSS/regex selectors from a saved domain_recipe without calling an LLM."""
    soup = BeautifulSoup(html or "", "html.parser")
    domain = normalize_domain(url)

    title_sel = (recipe.get("title_selector") or "").strip()
    creator_tag_sel = (recipe.get("creator_selector") or "").strip()
    tags_sel = (recipe.get("tags_selector") or "").strip()
    media_sel = (recipe.get("media_selector") or "img, video source").strip()
    url_regex_str = (recipe.get("url_regex") or "").strip()
    next_sel = (recipe.get("next_page_selector") or "").strip()

    url_re = re.compile(url_regex_str, re.IGNORECASE) if url_regex_str else None

    set_title = ""
    if title_sel:
        el = soup.select_one(title_sel)
        if el:
            set_title = el.get_text(" ", strip=True)
    if not set_title and soup.title:
        set_title = soup.title.get_text(" ", strip=True)

    creator = ""
    if creator_tag_sel:
        el = soup.select_one(creator_tag_sel)
        if el:
            creator = el.get_text(" ", strip=True).lstrip("#")
            if creator:
                creator = f"#{creator}"

    tags: list[str] = []
    if tags_sel:
        for el in soup.select(tags_sel):
            t = el.get_text(" ", strip=True).lstrip("#")
            if t and f"#{t}" not in tags:
                tags.append(f"#{t}")

    items: list[ScrapedMediaItem] = []
    seen: set[str] = set()

    def maybe_add(raw_src: str) -> None:
        if not raw_src or raw_src.startswith("data:"):
            return
        full = urljoin(url, raw_src.strip())
        if not full.startswith(("http://", "https://")) or full in seen:
            return
        if url_re and not url_re.search(full):
            return
        seen.add(full)
        items.append(ScrapedMediaItem(url=full, media_type=_guess_media_type(full)))

    if media_sel:
        for el in soup.select(media_sel):
            # Prefer wrapping <a href="...media"> if present
            parent_a = el.find_parent("a", href=True)
            if parent_a is not None:
                p_href = urljoin(url, str(parent_a["href"]).strip())
                if MEDIA_EXT_RE.search(p_href):
                    maybe_add(p_href)
                    continue
            src = ""
            for attr_name in ("data-full-url", "data-large-file", "data-hi-res-src", "data-original"):
                v = str(el.get(attr_name) or "").strip()
                if v and not v.startswith("data:"):
                    src = v
                    break
            if not src:
                ss = str(el.get("data-srcset") or el.get("srcset") or "").strip()
                if ss:
                    src, _ = _pick_src_from_srcset(ss)
            if not src:
                src = str(
                    el.get("data-src")
                    or el.get("data-lazy-src")
                    or el.get("src")
                    or el.get("href")
                    or ""
                ).strip()
            maybe_add(src)
    for nu in network_media_urls or []:
        maybe_add(nu)

    next_urls: list[str] = []
    if next_sel:
        for el in soup.select(next_sel):
            href = str(el.get("href") or "").strip()
            if not href or href.startswith(("#", "javascript:")):
                continue
            full = _canonical_url_no_frag(urljoin(url, href))
            if full.startswith(("http://", "https://")) and full not in next_urls:
                next_urls.append(full)

    return AIScrapeResult(
        url=url,
        domain=domain,
        creator_name=creator,
        set_title=set_title,
        tags=tags,
        media_items=items,
        next_page_urls=next_urls,
        domain_recipe=(
            SuggestedDomainRecipe(
                **{k: str(v or "") for k, v in recipe.items() if k in SuggestedDomainRecipe.model_fields}
            )
            if items
            else None
        ),
        used_recipe=True,
        fetch_method=fetch_method,
    )


AI_SCRAPER_SYSTEM_PROMPT = """You are a precise web media extraction engine.
Given cleaned HTML/DOM metadata and candidate media/network URLs from a webpage, extract the primary photo or video collection requested by the user.
Skip advertisements, site logos, avatars, UI icons, and tiny thumbnails unless requested.
Respond STRICTLY with a JSON object matching the schema."""

AI_AGENT_SYSTEM_PROMPT = """You are an autonomous web browsing and media extraction agent.
Your job is to navigate the site safely to find and collect the full high-resolution photo/video set requested by the user.
Choose ONE action per step:
- "click": click an interactive control ID from interactive_controls (e.g., confirmation dialog, "Load More", "Show All")
- "follow_links": follow unvisited same-domain URLs from navigation_links (pagination in pagination mode; gallery/set links too in explore mode)
- "select_media": return the selected high-res media items from the current page and finish
- "done": finish crawling and return extracted metadata/media
Rules:
- Respect crawl_mode: in "pagination" mode follow only confirmations, "Load More", and pagination links (do NOT wander into unrelated site sections).
- Never click login, signup, buy, subscribe, or ad controls.
- Use only URLs present in navigation_links or harvested_media_summary.
Respond STRICTLY with JSON matching the schema."""

AI_AGENT_RESPONSE_SCHEMA: dict[str, Any] = {
    "type": "OBJECT",
    "properties": {
        "action": {"type": "STRING", "enum": ["click", "follow_links", "select_media", "done"]},
        "target_control_id": {"type": "STRING"},
        "urls_to_follow": {"type": "ARRAY", "items": {"type": "STRING"}},
        "reason": {"type": "STRING"},
        "creator_name": {"type": "STRING"},
        "set_title": {"type": "STRING"},
        "tags": {"type": "ARRAY", "items": {"type": "STRING"}},
        "media_items": {
            "type": "ARRAY",
            "items": {
                "type": "OBJECT",
                "properties": {
                    "url": {"type": "STRING"},
                    "media_type": {"type": "STRING", "enum": ["image", "video", "audio", "other"]},
                    "filename_hint": {"type": "STRING"},
                },
                "required": ["url"],
            },
        },
        "next_page_urls": {"type": "ARRAY", "items": {"type": "STRING"}},
        "domain_recipe": {
            "type": "OBJECT",
            "properties": {
                "title_selector": {"type": "STRING"},
                "creator_selector": {"type": "STRING"},
                "tags_selector": {"type": "STRING"},
                "media_selector": {"type": "STRING"},
                "url_regex": {"type": "STRING"},
                "next_page_selector": {"type": "STRING"},
            },
        },
    },
    "required": ["action"],
}


def _extract_deterministic_metadata(html: str, page_url: str) -> tuple[str, str, list[str]]:
    """Best-effort local title/creator/tags extraction when AI is unavailable."""
    soup = BeautifulSoup(html or "", "html.parser")
    title = ""
    h1 = soup.find("h1")
    if h1:
        title = h1.get_text(" ", strip=True)
    if not title:
        og = soup.find("meta", attrs={"property": "og:title"})
        if og and og.get("content"):
            title = str(og["content"]).strip()
    if not title and soup.title:
        title = soup.title.get_text(" ", strip=True)

    creator_tag = ""
    m_creator_tag = re.search(r"(?:author|creator|photographer|artist)\s*[:\uff1a]?\s*([#@]?[\w-]{2,32})", title, re.IGNORECASE)
    if m_creator_tag:
        name = m_creator_tag.group(1).lstrip("#@").strip()
        if name.lower() not in _GENERIC_TAGS:
            creator_tag = f"#{name}"

    tags: list[str] = []
    kw = soup.find("meta", attrs={"name": "keywords"})
    if kw and kw.get("content"):
        for part in re.split(r"[,\uff0c;\uff1b]+", str(kw["content"])):
            t = part.strip().lstrip("#")
            if t and len(t) <= 30 and f"#{t}" not in tags:
                tags.append(f"#{t}")
            if len(tags) >= 8:
                break
    return title[:180], creator_tag, tags


def _merge_media_items(
    target_by_key: dict[str, ScrapedMediaItem],
    new_items: list[ScrapedMediaItem],
) -> int:
    added = 0
    for it in new_items:
        key = _media_canonical_key(it.url)
        existing = target_by_key.get(key)
        if existing is None:
            target_by_key[key] = it
            added += 1
        else:
            # Prefer non-WP-resized URL over resized thumbnail URL
            if _WP_DIM_SUFFIX_RE.search(existing.url) and not _WP_DIM_SUFFIX_RE.search(it.url):
                target_by_key[key] = it
    return added


def _short_err(exc: Exception) -> str:
    msg = str(exc).strip().replace("\n", " ")
    if len(msg) > 160:
        msg = msg[:157] + "..."
    return f"{type(exc).__name__}: {msg}" if msg else type(exc).__name__


class AIScraperEngine:
    """Orchestrates domain recipe lookup, smart fetching, agentic multi-step navigation, and resilient fallbacks."""

    def __init__(
        self,
        settings: Settings,
        db: Database,
        ai_client: MultiProviderAIClient | None = None,
    ):
        self.settings = settings
        self.db = db
        self._custom_ai_client = ai_client

    def _get_ai_client(self) -> MultiProviderAIClient:
        if self._custom_ai_client is not None:
            return self._custom_ai_client
        cfg: AIConfig = resolve_ai_config(self.settings, self.db)
        return MultiProviderAIClient(cfg)

    async def _call_ai_json(
        self,
        client: Any,
        *,
        system_prompt: str,
        user_prompt: str,
        image_base64_png: str | None = None,
        response_schema: dict[str, Any] | None = None,
    ) -> dict[str, Any]:
        """Call `complete_json_with_meta` (with `response_schema`) or fall back cleanly for simple mocks."""
        if hasattr(client, "complete_json_with_meta"):
            try:
                sig = inspect.signature(client.complete_json_with_meta)
                kw: dict[str, Any] = {
                    "system_prompt": system_prompt,
                    "user_prompt": user_prompt,
                    "image_base64_png": image_base64_png,
                }
                if "response_schema" in sig.parameters or any(
                    p.kind == inspect.Parameter.VAR_KEYWORD for p in sig.parameters.values()
                ):
                    kw["response_schema"] = response_schema
                meta = await client.complete_json_with_meta(**kw)
                return meta["data"] if isinstance(meta, dict) and "data" in meta else meta
            except TypeError:
                pass
        return await client.complete_json(
            system_prompt=system_prompt,
            user_prompt=user_prompt,
            image_base64_png=image_base64_png,
        )

    async def analyze_url(
        self,
        url: str,
        *,
        prompt: str = "",
        site_key: str = "auto",
        fetch_strategy: str = "auto",
        force_ai: bool = False,
        crawl_mode: str = "pagination",
        max_steps: int = 5,
        progress_cb: Callable[[str], Awaitable[None]] | None = None,
    ) -> AIScrapeResult:
        resolved_key, creds = resolve_creds_for_url(self.db, url, explicit_site_key=site_key)
        ai_cfg = resolve_ai_config(self.settings, self.db)
        domain = normalize_domain(url)
        mode = normalize_crawl_mode(crawl_mode)
        budget = clamp_max_steps(max_steps)

        headers, cookies = build_httpx_headers_and_cookies(creds)
        cookies_raw = (creds or {}).get("cookies_raw") or ""
        step_trace: list[str] = []

        async def trace(line: str) -> None:
            step_trace.append(line)
            if progress_cb is not None:
                try:
                    await progress_cb(line)
                except Exception:
                    pass

        # Saved domain recipe fast-path (0 LLM calls)
        saved_recipe_obj = None if force_ai else self.db.get_domain_recipe(domain)

        # Acquire initial page (respecting fetch_strategy and auto-escalation)
        page = await fetch_page_for_ai(
            url,
            creds=creds,
            strategy=fetch_strategy,
            chromium_path=self.settings.playwright_chromium_path,
            capture_screenshot=ai_cfg.vision_enabled,
        )
        initial_report = harvest_media_deterministic(
            page.html,
            page.final_url,
            network_media_urls=page.network_media_urls,
            json_payloads=page.json_payloads,
            live_dims=page.live_dims,
            bg_urls=page.bg_urls,
        )
        if page.escalation_reason:
            await trace(f"Step 1: {page.escalation_reason}")
        else:
            await trace(
                f"Step 1: Fetched via {page.fetch_method} "
                f"(HTTP {page.status_code if page.status_code is not None else '?'}) — "
                f"{len(initial_report.items)} candidate item(s)"
            )
        if page.captcha_detected or initial_report.captcha_detected:
            await trace("Interactive CAPTCHA/anti-bot challenge detected; stopping cleanly without bypassing.")

        # 1. Reuse saved domain recipe when present & matched (following pagination if requested)
        if saved_recipe_obj and saved_recipe_obj.get("recipe"):
            recipe_dict = saved_recipe_obj["recipe"]
            recipe_res = apply_domain_recipe(
                url=page.final_url,
                html=page.html,
                recipe=recipe_dict,
                network_media_urls=page.network_media_urls,
                fetch_method=page.fetch_method,
            )
            if recipe_res.media_items:
                visited: set[str] = {_canonical_url_no_frag(page.final_url)}
                merged: dict[str, ScrapedMediaItem] = {}
                _merge_media_items(merged, recipe_res.media_items)
                pending = [
                    u for u in recipe_res.next_page_urls if _canonical_url_no_frag(u) not in visited and normalize_domain(u) == domain
                ]
                pages_visited = 1
                while mode != "single" and pending and pages_visited < budget:
                    nxt = pending.pop(0)
                    nxt_canon = _canonical_url_no_frag(nxt)
                    if nxt_canon in visited:
                        continue
                    visited.add(nxt_canon)
                    try:
                        p_nxt = await fetch_page_for_ai(
                            nxt,
                            creds=creds,
                            strategy=fetch_strategy,
                            chromium_path=self.settings.playwright_chromium_path,
                        )
                        r_nxt = apply_domain_recipe(
                            url=p_nxt.final_url,
                            html=p_nxt.html,
                            recipe=recipe_dict,
                            network_media_urls=p_nxt.network_media_urls,
                            fetch_method=p_nxt.fetch_method,
                        )
                        pages_visited += 1
                        added = _merge_media_items(merged, r_nxt.media_items)
                        await trace(f"Step {pages_visited}: Recipe followed {nxt} (+{added} item(s))")
                        for u2 in r_nxt.next_page_urls:
                            if _canonical_url_no_frag(u2) not in visited and normalize_domain(u2) == domain:
                                pending.append(u2)
                    except Exception as exc:
                        await trace(f"Recipe pagination stopped on {nxt}: {_short_err(exc)}")
                        break

                final_items = list(merged.values())
                _cache_session_context(
                    page.final_url,
                    referer=page.final_url,
                    user_agent=page.user_agent or DEFAULT_BROWSER_UA,
                    cookies=page.cookies_dict,
                )
                vid_c = sum(1 for x in final_items if x.media_type == "video")
                await trace(f"Total: {len(final_items) - vid_c} image(s), {vid_c} video(s) across {pages_visited} page(s) (saved recipe).")
                recipe_res.media_items = final_items
                recipe_res.crawl_mode = mode
                recipe_res.pages_visited = pages_visited
                recipe_res.step_trace = step_trace
                recipe_res.external_links = initial_report.external_links
                recipe_res.referer = page.final_url
                recipe_res.user_agent = page.user_agent or DEFAULT_BROWSER_UA
                recipe_res.diagnostics = {
                    "http_status": page.status_code,
                    "fetch_method": page.fetch_method,
                    "escalated": bool(page.escalation_reason),
                    "escalation_reason": page.escalation_reason,
                    "captcha_detected": bool(page.captcha_detected or initial_report.captcha_detected),
                    **initial_report.raw_counts,
                    "ai_error": "",
                    "pages_visited": pages_visited,
                }
                return recipe_res

        # 2. Agentic multi-step / single-page crawl with resilient deterministic fallback
        collected_by_key: dict[str, ScrapedMediaItem] = {}
        collected_ext_links: list[str] = list(initial_report.external_links)
        seen_ext: set[str] = set(collected_ext_links)
        visited_urls: set[str] = {_canonical_url_no_frag(page.final_url)}
        clicked_controls: set[str] = set()
        pending_urls: list[str] = []
        pages_visited = 1
        step_num = 1
        fallback_mode = False
        fallback_reason = ""
        ai_failed = False

        meta_creator = ""
        meta_title = ""
        meta_tags: list[str] = []
        suggested_recipe: SuggestedDomainRecipe | None = None
        last_next_urls: list[str] = list(initial_report.next_page_urls)

        def _add_ext(links: list[str]) -> None:
            for elink in links:
                if elink not in seen_ext:
                    seen_ext.add(elink)
                    collected_ext_links.append(elink)

        browser_sess: _AgentBrowserSession | None = None
        cur_page = page
        cur_report = initial_report
        last_http_status = page.status_code
        last_fetch_method = page.fetch_method
        total_raw = dict(initial_report.raw_counts)
        captcha_hit = bool(page.captcha_detected or initial_report.captcha_detected)

        async def _ensure_browser_at(target_url: str) -> FetchedPage:
            nonlocal browser_sess, last_fetch_method, last_http_status
            if browser_sess is None:
                browser_sess = _AgentBrowserSession(
                    headers=headers,
                    cookies_raw=cookies_raw,
                    chromium_path=self.settings.playwright_chromium_path,
                    capture_screenshot=ai_cfg.vision_enabled,
                )
                await browser_sess.start(target_url)
            pw_p = await browser_sess.goto(target_url)
            last_fetch_method = pw_p.fetch_method
            last_http_status = pw_p.status_code
            return pw_p

        async def _fetch_next_page(target_url: str) -> FetchedPage:
            nonlocal last_fetch_method, last_http_status
            if browser_sess is not None:
                pw_p = await browser_sess.goto(target_url)
                last_fetch_method = pw_p.fetch_method
                last_http_status = pw_p.status_code
                return pw_p
            p_next = await fetch_page_for_ai(
                target_url,
                creds=creds,
                strategy=fetch_strategy,
                chromium_path=self.settings.playwright_chromium_path,
                capture_screenshot=ai_cfg.vision_enabled,
            )
            last_fetch_method = p_next.fetch_method
            last_http_status = p_next.status_code
            return p_next

        def _should_use_agent_nav(rep: HarvestReport) -> bool:
            if mode == "single" or budget <= 1:
                return False
            has_confirmation = any(c["kind"] == "confirmation" and c["id"] not in clicked_controls for c in rep.interactive_controls)
            has_more = any(c["kind"] == "load_more" and c["id"] not in clicked_controls for c in rep.interactive_controls)
            has_next = any(_canonical_url_no_frag(u) not in visited_urls for u in rep.next_page_urls)
            has_gal = mode == "explore" and any(_canonical_url_no_frag(u) not in visited_urls for u in rep.gallery_urls)
            return has_confirmation or has_more or has_next or has_gal

        try:
            client = self._get_ai_client()
            while True:
                _add_ext(cur_report.external_links)
                if cur_report.main_items:
                    _merge_media_items(collected_by_key, cur_report.main_items)
                else:
                    _merge_media_items(collected_by_key, cur_report.items)

                last_next_urls = list(cur_report.next_page_urls)

                if captcha_hit:
                    fallback_mode = True
                    fallback_reason = "Interactive CAPTCHA/anti-bot gate detected; stopped without bypassing."
                    break

                # Determine whether to call AI single-page extraction vs agentic step
                use_agent = (not ai_failed) and (_should_use_agent_nav(cur_report) or bool(pending_urls))

                if not ai_failed:
                    try:
                        if use_agent and step_num < budget:
                            snap = _build_page_snapshot_for_llm(
                                html=cur_page.html,
                                page_url=cur_page.final_url,
                                report=cur_report,
                                crawl_mode=mode,
                                step=step_num,
                                max_steps=budget,
                                visited_urls=visited_urls,
                            )
                            user_msg = (
                                f"USER INSTRUCTIONS: {prompt.strip() or 'Find and extract all high-resolution images and videos for the main set.'}\n\n"
                                f"PAGE SNAPSHOT:\n{snap}"
                            )
                            raw_json = await self._call_ai_json(
                                client,
                                system_prompt=AI_AGENT_SYSTEM_PROMPT,
                                user_prompt=user_msg,
                                image_base64_png=cur_page.screenshot_b64 if ai_cfg.vision_enabled else None,
                                response_schema=AI_AGENT_RESPONSE_SCHEMA,
                            )
                            action = str(raw_json.get("action") or "").strip().lower()
                            if not action:
                                # Compatibility for legacy extraction-only responses / simple mocks
                                action = "select_media"
                        else:
                            cleaned = clean_html_for_llm(
                                cur_page.html,
                                cur_page.final_url,
                                network_media_urls=cur_page.network_media_urls,
                                json_payloads=cur_page.json_payloads,
                                live_dims=cur_page.live_dims,
                                bg_urls=cur_page.bg_urls,
                            )
                            user_msg = (
                                f"USER INSTRUCTIONS: {prompt.strip() or 'Extract all high-resolution images and videos for the main set on this page.'}\n\n"
                                f"PAGE DATA:\n{cleaned}"
                            )
                            raw_json = await self._call_ai_json(
                                client,
                                system_prompt=AI_SCRAPER_SYSTEM_PROMPT,
                                user_prompt=user_msg,
                                image_base64_png=cur_page.screenshot_b64 if ai_cfg.vision_enabled else None,
                                response_schema=AI_AGENT_RESPONSE_SCHEMA,
                            )
                            action = "select_media"

                        # Harvest metadata if provided by AI
                        validated = self._validate_llm_result(raw_json, cur_page.final_url, domain, cur_page.fetch_method)
                        if validated.creator_name and not meta_creator:
                            meta_creator = validated.creator_name
                        if validated.set_title and not meta_title:
                            meta_title = validated.set_title
                        for t in validated.tags:
                            if t not in meta_tags:
                                meta_tags.append(t)
                        if validated.domain_recipe and suggested_recipe is None:
                            suggested_recipe = validated.domain_recipe

                        if action == "click" and step_num < budget:
                            ctrl_id = str(raw_json.get("target_control_id") or "").strip()
                            ctrl = next(
                                (c for c in cur_report.interactive_controls if c["id"] == ctrl_id and ctrl_id not in clicked_controls),
                                None,
                            )
                            if ctrl is not None:
                                clicked_controls.add(ctrl_id)
                                if fetch_strategy == "httpx":
                                    await trace(f"Step {step_num + 1}: Fast HTTP mode cannot click '{ctrl['text']}'; stopping click.")
                                    break
                                try:
                                    if browser_sess is None:
                                        cur_page = await _ensure_browser_at(cur_page.final_url)
                                        # Re-check selector on live browser DOM
                                    cur_page = await browser_sess.click_control(ctrl)
                                    cur_report = harvest_media_deterministic(
                                        cur_page.html,
                                        cur_page.final_url,
                                        network_media_urls=cur_page.network_media_urls,
                                        json_payloads=cur_page.json_payloads,
                                        live_dims=cur_page.live_dims,
                                        bg_urls=cur_page.bg_urls,
                                    )
                                    step_num += 1
                                    if cur_page.captcha_detected or cur_report.captcha_detected:
                                        captcha_hit = True
                                    for k, v in cur_report.raw_counts.items():
                                        total_raw[k] = max(total_raw.get(k, 0), v)
                                    await trace(f"Step {step_num}: Clicked '{ctrl['text']}' (now {len(cur_report.items)} item(s) visible)")
                                    continue
                                except Exception as exc:
                                    await trace(f"Step {step_num + 1}: Click on '{ctrl['text']}' failed ({_short_err(exc)})")
                                    # Fall through to follow_links/next if available

                        if action == "follow_links" and mode != "single" and step_num < budget:
                            allowed_links = {
                                _canonical_url_no_frag(nl["url"]): nl["url"]
                                for nl in cur_report.navigation_links
                                if mode == "explore" or nl["kind"] in {"next_page", "page_link"}
                            }
                            ai_urls = [str(u).strip() for u in (raw_json.get("urls_to_follow") or []) if str(u).strip()]
                            enqueued = 0
                            for candidate in ai_urls:
                                c_canon = _canonical_url_no_frag(urljoin(cur_page.final_url, candidate))
                                if c_canon in visited_urls or normalize_domain(c_canon) != domain:
                                    continue
                                if allowed_links and c_canon not in allowed_links:
                                    continue
                                if c_canon not in {_canonical_url_no_frag(p) for p in pending_urls}:
                                    pending_urls.append(allowed_links.get(c_canon, c_canon))
                                    enqueued += 1
                            if enqueued:
                                await trace(f"Step {step_num}: AI queued {enqueued} link(s) to explore")

                        if action in {"select_media", "done"}:
                            # If AI returned explicit media_items, merge them (when single-page w/ no nav, prefer AI curated list if non-empty)
                            if validated.media_items:
                                if pages_visited == 1 and not pending_urls and mode == "single":
                                    collected_by_key.clear()
                                elif pages_visited == 1 and not pending_urls and not use_agent:
                                    collected_by_key.clear()
                                _merge_media_items(collected_by_key, validated.media_items)
                            if action == "done" or not pending_urls:
                                if not pending_urls:
                                    break

                    except (AIContentBlockedError, AIRateLimitError, ValueError, RuntimeError, Exception) as exc:
                        ai_failed = True
                        fallback_mode = True
                        fallback_reason = _short_err(exc)
                        await trace(
                            f"Step {step_num}: AI unavailable ({fallback_reason}) -> deterministic harvester + heuristic navigation."
                        )

                # Heuristic navigation when AI failed (or draining queued follow_links)
                if ai_failed and not captcha_hit and mode != "single" and step_num < budget:
                    # 1. Try confirmation first
                    age_ctrl = next(
                        (c for c in cur_report.interactive_controls if c["kind"] == "confirmation" and c["id"] not in clicked_controls),
                        None,
                    )
                    if age_ctrl and fetch_strategy != "httpx":
                        clicked_controls.add(age_ctrl["id"])
                        try:
                            if browser_sess is None:
                                cur_page = await _ensure_browser_at(cur_page.final_url)
                            cur_page = await browser_sess.click_control(age_ctrl)
                            cur_report = harvest_media_deterministic(
                                cur_page.html,
                                cur_page.final_url,
                                network_media_urls=cur_page.network_media_urls,
                                json_payloads=cur_page.json_payloads,
                                live_dims=cur_page.live_dims,
                                bg_urls=cur_page.bg_urls,
                            )
                            step_num += 1
                            if cur_page.captcha_detected or cur_report.captcha_detected:
                                captcha_hit = True
                            await trace(f"Step {step_num}: Heuristic clicked '{age_ctrl['text']}' ({len(cur_report.items)} item(s))")
                            continue
                        except Exception as exc:
                            await trace(f"Heuristic confirmation click failed: {_short_err(exc)}")

                    # 2. Try Load More button
                    more_ctrl = next(
                        (c for c in cur_report.interactive_controls if c["kind"] == "load_more" and c["id"] not in clicked_controls),
                        None,
                    )
                    if more_ctrl and fetch_strategy != "httpx":
                        clicked_controls.add(more_ctrl["id"])
                        try:
                            before_cnt = len(cur_report.items)
                            if browser_sess is None:
                                cur_page = await _ensure_browser_at(cur_page.final_url)
                            cur_page = await browser_sess.click_control(more_ctrl)
                            cur_report = harvest_media_deterministic(
                                cur_page.html,
                                cur_page.final_url,
                                network_media_urls=cur_page.network_media_urls,
                                json_payloads=cur_page.json_payloads,
                                live_dims=cur_page.live_dims,
                                bg_urls=cur_page.bg_urls,
                            )
                            step_num += 1
                            if len(cur_report.items) > before_cnt:
                                await trace(
                                    f"Step {step_num}: Heuristic clicked '{more_ctrl['text']}' "
                                    f"(+{len(cur_report.items) - before_cnt} item(s))"
                                )
                                continue
                        except Exception as exc:
                            await trace(f"Heuristic load-more click failed: {_short_err(exc)}")

                    # 3. Queue next_page links
                    for nu in cur_report.next_page_urls:
                        nu_c = _canonical_url_no_frag(nu)
                        if nu_c not in visited_urls and normalize_domain(nu_c) == domain:
                            if nu_c not in {_canonical_url_no_frag(p) for p in pending_urls}:
                                pending_urls.append(nu)

                    # 4. In explore mode, queue discovered gallery links up to remaining step budget
                    if mode == "explore" and (pages_visited == 1 or len(cur_report.main_items) < 4):
                        for gu in cur_report.gallery_urls[: max(1, budget - step_num)]:
                            gu_c = _canonical_url_no_frag(gu)
                            if gu_c not in visited_urls and normalize_domain(gu_c) == domain:
                                if gu_c not in {_canonical_url_no_frag(p) for p in pending_urls}:
                                    pending_urls.append(gu)

                # Advance to next queued URL if budget allows
                if pending_urls and step_num < budget and mode != "single":
                    nxt = pending_urls.pop(0)
                    nxt_canon = _canonical_url_no_frag(nxt)
                    if nxt_canon in visited_urls or normalize_domain(nxt_canon) != domain:
                        continue
                    visited_urls.add(nxt_canon)
                    try:
                        cur_page = await _fetch_next_page(nxt)
                        cur_report = harvest_media_deterministic(
                            cur_page.html,
                            cur_page.final_url,
                            network_media_urls=cur_page.network_media_urls,
                            json_payloads=cur_page.json_payloads,
                            live_dims=cur_page.live_dims,
                            bg_urls=cur_page.bg_urls,
                        )
                        if cur_page.captcha_detected or cur_report.captcha_detected:
                            captcha_hit = True
                        pages_visited += 1
                        step_num += 1
                        for k, v in cur_report.raw_counts.items():
                            total_raw[k] = total_raw.get(k, 0) + v
                        await trace(
                            f"Step {step_num}: Visited {cur_page.final_url} ({len(cur_report.items)} item(s))"
                        )
                        continue
                    except Exception as exc:
                        await trace(f"Step {step_num + 1}: Failed visiting {nxt} ({_short_err(exc)})")
                        continue

                break
        finally:
            if browser_sess is not None:
                await browser_sess.close()

        # Fill metadata locally if missing
        det_title, det_creator_tag, det_tags = _extract_deterministic_metadata(page.html, page.final_url)
        final_title = meta_title or det_title
        final_creator_tag = meta_creator or det_creator_tag
        final_tags = meta_tags or det_tags
        final_items = list(collected_by_key.values())
        total_raw["kept"] = len(final_items)

        vid_c = sum(1 for m in final_items if m.media_type == "video")
        img_c = len(final_items) - vid_c
        await trace(f"Total: {img_c} image(s), {vid_c} video(s) across {pages_visited} page(s).")

        # Cache ephemeral session context for downstream downloads (Referer + UA + cookies)
        _cache_session_context(
            page.final_url,
            referer=cur_page.final_url or page.final_url,
            user_agent=cur_page.user_agent or page.user_agent or DEFAULT_BROWSER_UA,
            cookies={**page.cookies_dict, **cur_page.cookies_dict},
        )
        if cur_page.final_url != page.final_url:
            _cache_session_context(
                cur_page.final_url,
                referer=cur_page.final_url,
                user_agent=cur_page.user_agent or DEFAULT_BROWSER_UA,
                cookies={**page.cookies_dict, **cur_page.cookies_dict},
            )

        diagnostics = {
            "http_status": last_http_status,
            "fetch_method": last_fetch_method,
            "escalated": bool(page.escalation_reason),
            "escalation_reason": page.escalation_reason,
            "captcha_detected": captcha_hit,
            **total_raw,
            "ai_error": fallback_reason if fallback_mode else "",
            "pages_visited": pages_visited,
        }

        return AIScrapeResult(
            url=page.final_url,
            domain=domain,
            creator_name=final_creator_tag,
            set_title=final_title,
            tags=final_tags,
            media_items=final_items,
            next_page_urls=last_next_urls,
            domain_recipe=suggested_recipe if final_items else None,
            used_recipe=False,
            fetch_method=last_fetch_method,
            crawl_mode=mode,
            pages_visited=pages_visited,
            step_trace=step_trace,
            fallback_mode=fallback_mode,
            fallback_reason=fallback_reason,
            diagnostics=diagnostics,
            external_links=collected_ext_links,
            referer=page.final_url,
            user_agent=cur_page.user_agent or page.user_agent or DEFAULT_BROWSER_UA,
        )

    @staticmethod
    def _validate_llm_result(
        raw: dict[str, Any],
        page_url: str,
        domain: str,
        fetch_method: str,
    ) -> AIScrapeResult:
        creator_tag = str(raw.get("creator_name") or "").strip()
        if creator_tag and not creator_tag.startswith("#"):
            creator_tag = f"#{creator_tag}"

        tags_raw = raw.get("tags") or []
        if isinstance(tags_raw, str):
            tags_raw = tags_raw.split()
        tags = []
        for t in tags_raw:
            t_clean = str(t).strip().lstrip("#")
            if t_clean and f"#{t_clean}" not in tags:
                tags.append(f"#{t_clean}")

        media_items: list[ScrapedMediaItem] = []
        seen_urls: set[str] = set()
        for item in raw.get("media_items") or []:
            if isinstance(item, str):
                u = urljoin(page_url, item.strip())
                item_dict: dict[str, Any] = {"url": u}
            elif isinstance(item, dict):
                u = urljoin(page_url, str(item.get("url") or "").strip())
                item_dict = {**item, "url": u}
            else:
                continue
            if not u.startswith(("http://", "https://")) or u in seen_urls:
                continue
            seen_urls.add(u)
            mtype = str(item_dict.get("media_type") or "").lower()
            if mtype not in {"image", "video", "audio", "other"}:
                mtype = _guess_media_type(u)
            item_dict["media_type"] = mtype
            try:
                media_items.append(ScrapedMediaItem(**item_dict))
            except Exception:
                media_items.append(ScrapedMediaItem(url=u, media_type=mtype))  # type: ignore[arg-type]

        next_urls = []
        for nu in raw.get("next_page_urls") or []:
            full = _canonical_url_no_frag(urljoin(page_url, str(nu).strip()))
            if full.startswith(("http://", "https://")) and full not in next_urls:
                next_urls.append(full)

        recipe_obj = None
        if isinstance(raw.get("domain_recipe"), dict):
            try:
                recipe_obj = SuggestedDomainRecipe(
                    **{
                        k: str(v or "")
                        for k, v in raw["domain_recipe"].items()
                        if k in SuggestedDomainRecipe.model_fields
                    }
                )
            except Exception:
                recipe_obj = None

        return AIScrapeResult(
            url=page_url,
            domain=domain,
            creator_name=creator_tag,
            set_title=str(raw.get("set_title") or "").strip(),
            tags=tags,
            media_items=media_items,
            next_page_urls=next_urls,
            domain_recipe=recipe_obj,
            used_recipe=False,
            fetch_method=fetch_method,
        )


async def download_ai_scraped_media(
    *,
    settings: Settings | None = None,
    urls: list[str],
    dest_dir: Path,
    creds: dict[str, Any] | None,
    log_cb: Callable[[str], Awaitable[None]],
    check_control: Callable[[], Awaitable[None]] | None = None,
    referer: str = "",
    user_agent: str = "",
    extra_cookies: dict[str, str] | None = None,
) -> int:
    """Download selected AI-extracted media URLs forwarding Referer, User-Agent, and browser/site cookies."""
    dest_dir.mkdir(parents=True, exist_ok=True)
    headers, cookies = build_httpx_headers_and_cookies(creds)
    cookies_raw = (creds or {}).get("cookies_raw") or ""

    cached = get_cached_session_context(referer) if referer else None
    eff_referer = referer or (cached["referer"] if cached else "")
    eff_ua = user_agent or (cached["user_agent"] if cached else "")
    if eff_referer:
        headers["Referer"] = _latin1_safe(eff_referer)
    if eff_ua:
        headers["User-Agent"] = _latin1_safe(eff_ua)
    if cached and cached.get("cookies"):
        merged = dict(cached["cookies"])
        merged.update(cookies)
        cookies = merged
    if extra_cookies:
        cookies = {**cookies, **extra_cookies}

    headers = {k: _latin1_safe(str(v)) for k, v in headers.items()}

    stream_urls = [u for u in urls if ".m3u8" in u.lower()]
    direct_urls = [u for u in urls if u not in stream_urls]

    saved = 0
    if direct_urls:
        saved += await download_direct_urls(
            settings=settings,
            urls=direct_urls,
            dest_dir=dest_dir,
            headers=headers,
            cookies=cookies,
            delay_sec=0.4,
            log_cb=log_cb,
            check_control=check_control,
        )
    if stream_urls:
        yt_extra: list[str] = []
        if eff_referer:
            yt_extra.extend(["--referer", eff_referer])
        if eff_ua:
            yt_extra.extend(["--user-agent", eff_ua])
        await run_yt_dlp(
            urls=stream_urls,
            dest_dir=dest_dir,
            cookies_raw=cookies_raw,
            extra_args=yt_extra or None,
            log_cb=log_cb,
            check_control=check_control,
        )
        saved = sum(1 for p in dest_dir.rglob("*") if p.is_file() and p.name != "info.txt")
    return saved
