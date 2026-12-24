"""Reddit provider: full submitted.json pagination, rate-limit backoff, media extraction."""

from __future__ import annotations

import asyncio
import html
import inspect
import re
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Awaitable, Callable
from urllib.parse import parse_qs, urlencode, urlparse, urlunparse

import httpx

from app.archiver_core import StagedBundle, ensure_bundle_info_txt, reserve_bundle_dir
from app.db import normalize_reddit_post_id
from app.job_control import JobControlError
from app.providers.base import (
    AuthSchema,
    BaseSiteProvider,
    FieldSchema,
    JobContext,
    ProviderSchema,
    build_httpx_headers_and_cookies,
    parse_lines,
    sanitize_folder_name,
)
from app.providers.cli_runner import download_direct_urls, run_gallery_dl, run_yt_dlp

REDDIT_MAX_LISTING_ITEMS = 1000
REDDIT_PAGE_LIMIT = 100
REDDIT_NEW_ARCHIVE_STOP_STREAK = 10
ARCTIC_SHIFT_SEARCH_URL = "https://arctic-shift.photon-reddit.com/api/posts/search"
ARCTIC_SHIFT_PAGE_LIMIT = 100
REDDIT_INFO_URL = "https://www.reddit.com/api/info.json"
REDDIT_INFO_BATCH_SIZE = 100
DIRECT_MEDIA_EXTS = (".jpg", ".jpeg", ".png", ".webp", ".gif", ".mp4", ".webm")
GALLERY_DL_MEDIA_DOMAINS = (
    "imgur.com",
    "catbox.moe",
    "ibb.co",
    "postimg.cc",
    "pixeldrain.com",
)
VIDEO_DOMAINS = ("streamable.com", "v.redd.it")
REDDIT_HOSTS = ("reddit.com", "redd.it")


def _parse_bool(value: Any, default: bool = True) -> bool:
    if value is None:
        return default
    if isinstance(value, bool):
        return value
    if isinstance(value, (int, float)):
        return bool(value)
    text = str(value).strip().lower()
    if text in {"true", "1", "yes", "on"}:
        return True
    if text in {"false", "0", "no", "off"}:
        return False
    return default


def _post_matches_legacy_reddit_media(
    extracted: dict[str, Any],
    archived_media_keys: set[str],
) -> bool:
    """Return True if all extractable media keys for a post match committed legacy `archive_set_thumbs` rows."""
    if not archived_media_keys:
        return False
    if extracted.get("gallery_or_embed_urls"):
        return False
    candidate_keys: list[str] = []
    for u in extracted.get("direct_media") or ():
        base = urlparse(str(u)).path.rstrip("/").split("/")[-1].strip().lower()
        if not base:
            return False
        candidate_keys.append(base)
    if extracted.get("video_post_urls"):
        return False
    return bool(candidate_keys) and all(k in archived_media_keys for k in candidate_keys)


def _infer_effective_sort(base_req_params: dict[str, Any], path: str, default_sort: str) -> str:
    q_sort = str(base_req_params.get("sort") or "").strip().lower()
    if q_sort in {"new", "top", "hot", "rising", "controversial"}:
        return q_sort
    parts = [p.lower().removesuffix(".json") for p in (path or "").split("/") if p]
    for p in parts:
        if p in {"new", "top", "hot", "rising", "controversial"}:
            return p
    return (default_sort or "new").strip().lower()


def _parse_nonneg_int(value: Any, default: int = 0) -> int:
    if value is None or str(value).strip() == "":
        return default
    try:
        return max(0, int(float(value)))
    except (TypeError, ValueError):
        return default


def _extract_host(url: str) -> str:
    raw = (url or "").strip()
    if not raw:
        return ""
    if raw.startswith("//"):
        raw = f"https:{raw}"
    try:
        return (urlparse(raw).hostname or "").strip().lower()
    except Exception:
        return ""


def _host_matches(host: str, domain: str) -> bool:
    h = (host or "").strip().lower().rstrip(".")
    d = domain.strip().lower().rstrip(".")
    return h == d or h.endswith(f".{d}")


def _unwrap_crosspost(post: dict[str, Any]) -> tuple[dict[str, Any], bool]:
    """Return `(effective_post, is_crosspost)` following `crosspost_parent_list` up to depth 5."""
    cur = post
    is_crosspost = False
    seen_ids: set[str] = set()
    for _ in range(5):
        cid = str(cur.get("id") or cur.get("name") or "")
        if cid:
            seen_ids.add(cid)
        cplist = cur.get("crosspost_parent_list")
        if not isinstance(cplist, list) or not cplist or not isinstance(cplist[0], dict):
            break
        nxt = cplist[0]
        nid = str(nxt.get("id") or nxt.get("name") or "")
        if nid and nid in seen_ids:
            break
        cur = nxt
        is_crosspost = True
    return cur, is_crosspost


_MIME_TO_EXT: dict[str, str] = {
    "image/jpg": ".jpg",
    "image/jpeg": ".jpg",
    "image/png": ".png",
    "image/webp": ".webp",
    "image/gif": ".gif",
    "video/mp4": ".mp4",
    "video/webm": ".webm",
}
_VALID_MEDIA_EXTS = frozenset({".jpg", ".jpeg", ".png", ".webp", ".gif", ".mp4", ".webm"})


def rewrite_preview_to_ireddit(
    url: str,
    *,
    media_id: str = "",
    mime_type: str = "",
) -> tuple[str, str]:
    """Rewrite a signed `preview.redd.it/<id>.<ext>?...` URL to direct `https://i.redd.it/<id>.<ext>`.

    Returns `(primary_url, fallback_preview_url)`. Leaves non-preview URLs untouched with `fallback=""`.
    """
    clean_url = html.unescape(str(url or "").strip())
    if not clean_url:
        return "", ""
    parsed = urlparse(clean_url)
    host = (parsed.hostname or "").strip().lower()
    if not _host_matches(host, "preview.redd.it"):
        return clean_url, ""

    path_parts = [p for p in (parsed.path or "").split("/") if p]
    if len(path_parts) != 1:
        # Avoid rewriting nested non-standard paths such as /award_images/...
        return clean_url, ""
    tail = path_parts[0]
    stem, ext = Path(tail).stem, Path(tail).suffix.lower()
    if ext not in _VALID_MEDIA_EXTS:
        ext = _MIME_TO_EXT.get(str(mime_type or "").strip().lower(), "")
    eff_id = str(media_id or "").strip() or stem
    if not eff_id or not ext or not re.fullmatch(r"[A-Za-z0-9_-]{2,40}", eff_id):
        return clean_url, ""
    primary = f"https://i.redd.it/{eff_id}{ext}"
    return primary, clean_url


def _extract_gallery_urls_with_fallbacks(post: dict[str, Any]) -> tuple[list[str], dict[str, str]]:
    """Extract ordered direct `i.redd.it` URLs (plus `preview.redd.it` fallbacks) from `gallery_data` + `media_metadata`."""
    gdata = post.get("gallery_data")
    mmeta = post.get("media_metadata")
    if not isinstance(gdata, dict) or not isinstance(mmeta, dict):
        return [], {}
    items = gdata.get("items")
    if not isinstance(items, list):
        return [], {}
    urls: list[str] = []
    fallbacks: dict[str, str] = {}
    seen: set[str] = set()
    for item in items:
        if not isinstance(item, dict):
            continue
        mid = str(item.get("media_id") or "").strip()
        if not mid:
            continue
        meta = mmeta.get(mid)
        if not isinstance(meta, dict):
            continue
        status = str(meta.get("status") or "valid").lower()
        if status and status != "valid":
            continue
        src = meta.get("s")
        if not isinstance(src, dict):
            continue
        raw_url = str(src.get("u") or src.get("gif") or src.get("mp4") or "").strip()
        if not raw_url:
            continue
        mime = str(meta.get("m") or "").strip()
        primary_url, fb_url = rewrite_preview_to_ireddit(raw_url, media_id=mid, mime_type=mime)
        if not primary_url:
            continue
        if primary_url not in seen:
            seen.add(primary_url)
            urls.append(primary_url)
        if fb_url and primary_url not in fallbacks:
            fallbacks[primary_url] = fb_url
    return urls, fallbacks


def _extract_gallery_urls(post: dict[str, Any]) -> list[str]:
    """Extract ordered direct image/gif/mp4 URLs from `gallery_data` + `media_metadata`."""
    urls, _ = _extract_gallery_urls_with_fallbacks(post)
    return urls


def _has_native_reddit_video(post: dict[str, Any]) -> bool:
    if post.get("is_video"):
        return True
    dest = str(post.get("url_overridden_by_dest") or post.get("url") or "")
    if _host_matches(_extract_host(dest), "v.redd.it"):
        return True
    for mkey in ("secure_media", "media"):
        mobj = post.get(mkey)
        if isinstance(mobj, dict) and isinstance(mobj.get("reddit_video"), dict):
            return True
    return False


def _build_reddit_permalink(post: dict[str, Any]) -> str:
    permalink = str(post.get("permalink") or "").strip()
    if permalink.startswith("http://") or permalink.startswith("https://"):
        return permalink
    if permalink:
        return f"https://www.reddit.com{permalink if permalink.startswith('/') else '/' + permalink}"
    return ""


def extract_reddit_post_media(
    post: dict[str, Any],
    *,
    media_filter: str = "all",
) -> dict[str, Any]:
    """Classify one Reddit post dict into direct media, gallery-dl URLs, yt-dlp URLs, or skip reason."""
    result: dict[str, Any] = {
        "direct_media": [],
        "direct_media_fallbacks": {},
        "gallery_or_embed_urls": [],
        "video_post_urls": [],
        "skipped_domain": "",
        "skipped_reason": "",
        "is_crosspost": False,
    }
    if not isinstance(post, dict):
        result["skipped_reason"] = "invalid_post"
        return result

    eff_post, is_crosspost = _unwrap_crosspost(post)
    result["is_crosspost"] = is_crosspost

    if post.get("over_18") or eff_post.get("over_18"):
        result["skipped_reason"] = "content_filter"
        return result
    post_url = _build_reddit_permalink(eff_post) or _build_reddit_permalink(post)
    dest_url = html.unescape(
        str(eff_post.get("url_overridden_by_dest") or eff_post.get("url") or "").strip()
    )
    dest_host = _extract_host(dest_url)
    dest_path_low = urlparse(dest_url).path.lower() if dest_url else ""

    # 1. Native Reddit video (v.redd.it / is_video)
    if _has_native_reddit_video(eff_post):
        if media_filter == "images_galleries":
            result["skipped_reason"] = "media_filter"
            return result
        target_vid = post_url or dest_url
        if target_vid:
            result["video_post_urls"].append(target_vid)
        return result

    # 2. Multi-image Reddit gallery (gallery_data + media_metadata, fallback to gallery-dl)
    is_gallery = bool(eff_post.get("is_gallery") or "/gallery/" in dest_path_low)
    if is_gallery or (eff_post.get("gallery_data") and eff_post.get("media_metadata")):
        if media_filter == "videos_only":
            result["skipped_reason"] = "media_filter"
            return result
        gallery_urls, gallery_fallbacks = _extract_gallery_urls_with_fallbacks(eff_post)
        if gallery_urls:
            result["direct_media"].extend(gallery_urls)
            result["direct_media_fallbacks"].update(gallery_fallbacks)
        elif post_url or dest_url:
            result["gallery_or_embed_urls"].append(post_url or dest_url)
        return result

    # 3. Direct images / videos (i.redd.it, preview.redd.it -> i.redd.it, Imgur direct, .mp4/.webm/.gif/etc.)
    if dest_url and any(dest_path_low.endswith(ext) for ext in DIRECT_MEDIA_EXTS):
        is_direct_video = dest_path_low.endswith((".mp4", ".webm"))
        if media_filter == "videos_only" and not is_direct_video:
            result["skipped_reason"] = "media_filter"
            return result
        if media_filter == "images_galleries" and is_direct_video:
            result["skipped_reason"] = "media_filter"
            return result
        primary_u, fb_u = rewrite_preview_to_ireddit(dest_url)
        result["direct_media"].append(primary_u)
        if fb_u:
            result["direct_media_fallbacks"][primary_u] = fb_u
        return result

    # 4. Pure self/text post with no external media link
    if eff_post.get("is_self") and (not dest_url or any(_host_matches(dest_host, rh) for rh in REDDIT_HOSTS)):
        result["skipped_reason"] = "self_post"
        return result

    # 5. Known external video hosts (Streamable)
    if dest_url and any(_host_matches(dest_host, d) for d in VIDEO_DOMAINS):
        if media_filter == "images_galleries":
            result["skipped_reason"] = "media_filter"
            return result
        result["video_post_urls"].append(dest_url)
        return result

    # 6. Known external gallery/image hosts (Imgur albums/gifv, etc.)
    if dest_url and any(_host_matches(dest_host, d) for d in GALLERY_DL_MEDIA_DOMAINS):
        is_gifv = dest_path_low.endswith(".gifv")
        if media_filter == "videos_only" and not is_gifv:
            result["skipped_reason"] = "media_filter"
            return result
        if media_filter == "images_galleries" and is_gifv:
            result["skipped_reason"] = "media_filter"
            return result
        result["gallery_or_embed_urls"].append(dest_url if not _host_matches(dest_host, "imgur.com") else (dest_url or post_url))
        return result

    # 7. Unsupported or non-media external domain (log transparently rather than stalling gallery-dl)
    if dest_host:
        result["skipped_domain"] = dest_host
        result["skipped_reason"] = "unsupported_domain"
    else:
        result["skipped_reason"] = "no_media"
    return result


def normalize_reddit_target(target: str, sort: str = "new", time_filter: str = "week") -> tuple[str, str]:
    """Return `(json_api_url, label)` for a subreddit, user profile (`submitted.json`), or post URL."""
    t = (target or "").strip().rstrip("/")
    eff_sort = (sort or "new").strip().lower()
    if eff_sort not in {"new", "top", "hot", "rising", "controversial"}:
        eff_sort = "new"
    eff_t = (time_filter or "week").strip().lower()

    if t.startswith("http://") or t.startswith("https://"):
        parsed = urlparse(t)
        path = (parsed.path or "").rstrip("/")
        qs = parse_qs(parsed.query)
        parts = [p for p in path.split("/") if p]
        lower_parts = [p.lower() for p in parts]

        # User profile URLs: /user/<name>, /u/<name>, .../overview, .../submitted(.json)
        if len(parts) >= 2 and lower_parts[0] in {"user", "u"}:
            username = parts[1].removesuffix(".json")
            sub_section = lower_parts[2].removesuffix(".json") if len(parts) >= 3 else ""
            if sub_section in {"", "overview", "submitted", "posts"}:
                q_dict: dict[str, str] = {"sort": (qs.get("sort") or [eff_sort])[0]}
                t_val = (qs.get("t") or ([eff_t] if q_dict["sort"] == "top" else []))[0] if (qs.get("t") or q_dict["sort"] == "top") else ""
                if t_val:
                    q_dict["t"] = t_val
                return f"https://www.reddit.com/user/{username}/submitted.json?{urlencode(q_dict)}", username

        # Subreddit root URLs: /r/<sub>
        if len(parts) == 2 and lower_parts[0] == "r":
            sub = parts[1].removesuffix(".json")
            return f"https://www.reddit.com/r/{sub}/{eff_sort}.json?t={eff_t}", sub

        # Single post URL / subreddit listing URL
        base_path = path if path.endswith(".json") else f"{path}.json"
        if path.startswith("/") and lower_parts and "comments" in lower_parts:
            c_idx = lower_parts.index("comments")
            label = parts[c_idx + 1] if len(parts) > c_idx + 1 else (parts[-1] if parts else "reddit")
        else:
            label = parts[-1].removesuffix(".json") if parts else "reddit"
        clean_url = urlunparse(("https", "www.reddit.com", base_path, "", "", ""))
        if parsed.query and lower_parts and "comments" not in lower_parts:
            keep = {k: v[0] for k, v in qs.items() if k in {"sort", "t"} and v}
            if keep:
                clean_url = f"{clean_url}?{urlencode(keep)}"
        return clean_url, label

    cleaned = t.lstrip("/")
    low = cleaned.lower()
    if low.startswith("u/") or low.startswith("user/"):
        parts = [p for p in cleaned.split("/") if p]
        username = parts[1] if len(parts) >= 2 else parts[0]
        q_dict = {"sort": eff_sort}
        if eff_sort == "top":
            q_dict["t"] = eff_t
        return f"https://www.reddit.com/user/{username}/submitted.json?{urlencode(q_dict)}", username

    if low.startswith("r/"):
        parts = [p for p in cleaned.split("/") if p]
        sub = parts[1] if len(parts) >= 2 else parts[0]
        return f"https://www.reddit.com/r/{sub}/{eff_sort}.json?t={eff_t}", sub

    return f"https://www.reddit.com/r/{cleaned}/{eff_sort}.json?t={eff_t}", cleaned


def _parse_float_header(headers: Any, name: str) -> float | None:
    try:
        raw = headers.get(name)
        if raw is None or str(raw).strip() == "":
            return None
        return float(str(raw).strip())
    except (TypeError, ValueError):
        return None


def _swap_to_oauth_url(url: str) -> str:
    parsed = urlparse(url)
    if _host_matches(parsed.hostname or "", "reddit.com"):
        return urlunparse(("https", "oauth.reddit.com", parsed.path, parsed.params, parsed.query, ""))
    return url


async def _sleep_interruptible(
    seconds: float,
    *,
    sleep_fn: Callable[[float], Awaitable[Any]] = asyncio.sleep,
    check_control: Callable[[], Awaitable[None]] | None = None,
) -> None:
    rem = max(0.0, float(seconds))
    while rem > 0:
        if check_control:
            await check_control()
        step = min(2.0, rem)
        await sleep_fn(step)
        rem -= step


async def _maybe_fetch_reddit_oauth_token(
    client: httpx.AsyncClient,
    creds: dict[str, Any] | None,
    user_agent: str,
    log_cb: Callable[[str], Awaitable[None]],
) -> str:
    if not creds:
        return ""
    client_id = str(creds.get("client_id") or "").strip()
    client_secret = str(creds.get("client_secret") or "").strip()
    if not client_id or not client_secret:
        return ""
    username = str(creds.get("username") or "").strip()
    password = str(creds.get("password") or "").strip()
    data = (
        {"grant_type": "password", "username": username, "password": password}
        if (username and password)
        else {"grant_type": "client_credentials"}
    )
    try:
        resp = await client.post(
            "https://www.reddit.com/api/v1/access_token",
            auth=(client_id, client_secret),
            data=data,
            headers={"User-Agent": user_agent},
        )
        if resp.status_code >= 400:
            await log_cb(f"[Reddit] OAuth token request failed (HTTP {resp.status_code}); continuing with session/cookies.")
            return ""
        token = str((resp.json() or {}).get("access_token") or "").strip()
        if token:
            await log_cb("[Reddit] OAuth bearer token acquired.")
        return token
    except Exception as exc:
        await log_cb(f"[Reddit] OAuth token request error ({exc}); continuing with session/cookies.")
        return ""


class RedditProvider(BaseSiteProvider):
    """Built-in Reddit media/gallery/video downloader with full cursor pagination."""

    def __init__(
        self,
        *,
        http_client_factory: Callable[..., httpx.AsyncClient] | None = None,
        sleep_fn: Callable[[float], Awaitable[Any]] | None = None,
        direct_downloader: Callable[..., Awaitable[int]] | None = None,
        gallery_dl_runner: Callable[..., Awaitable[int]] | None = None,
        yt_dlp_runner: Callable[..., Awaitable[int]] | None = None,
        rate_backoff_base_sec: float = 4.0,
    ) -> None:
        self._http_client_factory = http_client_factory
        self._sleep_fn = sleep_fn or asyncio.sleep
        self._direct_downloader = direct_downloader or download_direct_urls
        self._gallery_dl_runner = gallery_dl_runner or run_gallery_dl
        self._yt_dlp_runner = yt_dlp_runner or run_yt_dlp
        self._rate_backoff_base_sec = max(0.0, float(rate_backoff_base_sec))

    def get_schema(self) -> ProviderSchema:
        return ProviderSchema(
            site_key="reddit",
            display_name="Reddit",
            icon="🤖",
            description="Download photos, galleries, and videos from subreddits, Reddit users, or post links.",
            provider_type="builtin",
            base_url="https://www.reddit.com",
            auth=AuthSchema(
                supports_cookies=True,
                cookies_primary=False,
                cookies_help="Optional: add browser cookies or Reddit login details below if you want access to private posts.",
                login_fields=[
                    FieldSchema(key="client_id", label="Reddit App Client ID (Optional)", type="text", help="Optional Reddit app ID if you want higher download limits."),
                    FieldSchema(key="client_secret", label="Reddit App Secret (Optional)", type="password", help="Saved encrypted on your server."),
                    FieldSchema(key="user_agent", label="User-Agent (Optional)", type="text", placeholder="tg_archiver/2.0 by u/yourname", help="A custom name sent to Reddit (helps avoid blocks on heavy runs)."),
                    FieldSchema(key="username", label="Reddit Username (Optional)", type="text", help="Optional Reddit account for private posts."),
                    FieldSchema(key="password", label="Reddit Password (Optional)", type="password", help="Saved encrypted on your server."),
                ],
                supports_test_login=True,
            ),
            params=[
                FieldSchema(
                    key="targets",
                    label="Subreddits (r/...), Users (u/...), or Post URLs (one per line)",
                    type="textarea",
                    required=True,
                    placeholder="r/photography\nu/creator\nhttps://www.reddit.com/r/photography/comments/...",
                    help="Type r/subreddit names, u/username profiles, or full post links.",
                ),
                FieldSchema(
                    key="sort",
                    label="Sort",
                    type="select",
                    default="new",
                    help="Choose New, Top, or Hot when scanning subreddits or profiles.",
                    options=[
                        {"value": "new", "label": "New"},
                        {"value": "top", "label": "Top"},
                        {"value": "hot", "label": "Hot"},
                    ],
                ),
                FieldSchema(
                    key="time_filter",
                    label="Time Filter (for Top)",
                    type="select",
                    default="week",
                    help="Only used when Sort is set to Top (for example: Past Week or All Time).",
                    options=[
                        {"value": "all", "label": "All Time"},
                        {"value": "year", "label": "Past Year"},
                        {"value": "month", "label": "Past Month"},
                        {"value": "week", "label": "Past Week"},
                        {"value": "day", "label": "Past 24 Hours"},
                    ],
                ),
                FieldSchema(
                    key="media_filter",
                    label="Media Type Filter",
                    type="select",
                    default="all",
                    help="Download all media, only photos/galleries, or only videos.",
                    options=[
                        {"value": "all", "label": "All (Images, Galleries, Videos, Embedded)"},
                        {"value": "images_galleries", "label": "Images & Galleries Only"},
                        {"value": "videos_only", "label": "Videos Only"},
                    ],
                ),
                FieldSchema(
                    key="deep_history",
                    label="Deep History Backfill (>1,000 posts)",
                    type="boolean",
                    default=False,
                    help="When live Reddit hits its 1,000-post cap, continue walking older history via Arctic Shift archive API (with multi-sort Reddit fallback). Disables sort=new early-stop so partial prior runs reach older posts.",
                ),
                FieldSchema(key="creator_override", label="Creator Tag Override (Optional)", type="text", help="Optional #name to save in your Archive Browser so it's easy to find later."),
                FieldSchema(key="min_upvotes", label="Minimum Upvotes", type="number", default=0, advanced=True, help="Skip posts that have fewer upvotes than this number."),
                FieldSchema(key="max_items", label="Max New Posts (0 = all)", type="number", default=0, advanced=True, help="Stop after queueing this many new unarchived posts per link (0 or blank = all new posts, up to Reddit's ~1,000-item listing cap). Already-archived posts do not count against this limit."),
                FieldSchema(key="max_pages", label="Max Pages per Link (0 = all)", type="number", default=0, advanced=True, help="Stop after fetching this many 100-post listing pages (0 = follow cursor until exhausted)."),
                FieldSchema(key="request_delay_sec", label="Request Delay (seconds)", type="number", default=1.5, advanced=True, help="Seconds to wait between pages so Reddit doesn't block requests."),
            ],
            supports_ai_mode=True,
            default_destination="telegram",
        )

    def validate_params(self, params: dict[str, Any]) -> None:
        if not parse_lines(params.get("targets")):
            raise ValueError("Reddit requires at least one subreddit, user, or post URL.")
        if params.get("max_items") not in (None, ""):
            if int(float(params["max_items"])) < 0:
                raise ValueError("Max Posts must be 0 (unlimited) or a positive integer.")
        if params.get("max_pages") not in (None, ""):
            if int(float(params["max_pages"])) < 0:
                raise ValueError("Max Pages must be 0 (unlimited) or a positive integer.")

    async def _fetch_listing_page(
        self,
        client: httpx.AsyncClient,
        url: str,
        *,
        query_params: dict[str, Any],
        page_num: int,
        ctx: JobContext,
        max_retries: int = 5,
    ) -> tuple[Any, dict[str, float | None]]:
        for attempt in range(max_retries + 1):
            await ctx.check_control()
            resp = await client.get(url, params=query_params)
            remaining = _parse_float_header(resp.headers, "X-Ratelimit-Remaining")
            reset_sec = _parse_float_header(resp.headers, "X-Ratelimit-Reset")
            retry_after = _parse_float_header(resp.headers, "Retry-After")

            if resp.status_code == 429 or resp.status_code in {502, 503, 504}:
                if attempt >= max_retries:
                    resp.raise_for_status()
                exp_wait = min(120.0, self._rate_backoff_base_sec * (2 ** attempt))
                hdr_wait = retry_after if retry_after is not None else (reset_sec if resp.status_code == 429 else None)
                wait_s = max(exp_wait, min(120.0, float(hdr_wait) + 0.5)) if hdr_wait is not None else exp_wait
                await ctx.log(
                    f"[Reddit] HTTP {resp.status_code} on page {page_num}; backing off {wait_s:.1f}s "
                    f"(retry {attempt + 1}/{max_retries})..."
                )
                await _sleep_interruptible(wait_s, sleep_fn=self._sleep_fn, check_control=ctx.check_control)
                continue

            resp.raise_for_status()
            return resp.json(), {"remaining": remaining, "reset": reset_sec}

        raise RuntimeError(f"Reddit listing request failed after {max_retries} retries: {url}")

    async def _fetch_arctic_shift_page(
        self,
        client: httpx.AsyncClient,
        *,
        query_params: dict[str, Any],
        page_num: int,
        ctx: JobContext,
        max_retries: int = 3,
    ) -> list[dict[str, Any]] | None:
        """Fetch one page from Arctic Shift with retry/backoff on 422/429/5xx/timeouts. Returns None on permanent failure."""
        for attempt in range(max_retries + 1):
            await ctx.check_control()
            try:
                resp = await client.get(ARCTIC_SHIFT_SEARCH_URL, params=query_params, timeout=30.0)
            except (httpx.TimeoutException, httpx.TransportError) as exc:
                if attempt >= max_retries:
                    await ctx.log(
                        f"[Reddit][ArcticShift] Page {page_num} network error after {max_retries + 1} attempts: {exc}"
                    )
                    return None
                wait_s = min(30.0, max(1.0, self._rate_backoff_base_sec) * (2 ** attempt))
                await ctx.log(
                    f"[Reddit][ArcticShift] Page {page_num} transient error ({type(exc).__name__}); "
                    f"backing off {wait_s:.1f}s (retry {attempt + 1}/{max_retries})..."
                )
                await _sleep_interruptible(wait_s, sleep_fn=self._sleep_fn, check_control=ctx.check_control)
                continue

            if resp.status_code in {422, 429, 500, 502, 503, 504}:
                if attempt >= max_retries:
                    await ctx.log(
                        f"[Reddit][ArcticShift] Page {page_num} HTTP {resp.status_code} after {max_retries + 1} attempts; falling back."
                    )
                    return None
                retry_after = _parse_float_header(resp.headers, "Retry-After")
                exp_wait = min(45.0, max(1.0, self._rate_backoff_base_sec) * (2 ** attempt))
                wait_s = max(exp_wait, min(45.0, float(retry_after) + 0.5)) if retry_after is not None else exp_wait
                await ctx.log(
                    f"[Reddit][ArcticShift] HTTP {resp.status_code} on page {page_num}; "
                    f"backing off {wait_s:.1f}s (retry {attempt + 1}/{max_retries})..."
                )
                await _sleep_interruptible(wait_s, sleep_fn=self._sleep_fn, check_control=ctx.check_control)
                continue

            if resp.status_code >= 400:
                await ctx.log(
                    f"[Reddit][ArcticShift] Page {page_num} HTTP {resp.status_code}; skipping Arctic Shift backfill."
                )
                return None

            try:
                payload = resp.json()
            except Exception as exc:
                await ctx.log(f"[Reddit][ArcticShift] Page {page_num} invalid JSON: {exc}")
                return None

            data = payload.get("data") if isinstance(payload, dict) else None
            if not isinstance(data, list):
                return []
            return [p for p in data if isinstance(p, dict)]

        return None

    async def _hydrate_reddit_posts_info(
        self,
        client: httpx.AsyncClient,
        posts: list[dict[str, Any]],
        *,
        use_oauth: bool,
        ctx: JobContext,
    ) -> dict[str, dict[str, Any]]:
        """Batch-fetch live Reddit metadata via `/api/info.json` for Arctic Shift galleries/videos missing metadata."""
        fullnames: list[str] = []
        for p in posts:
            nid = normalize_reddit_post_id(str(p.get("name") or p.get("id") or ""))
            if nid:
                fn = f"t3_{nid}"
                if fn not in fullnames:
                    fullnames.append(fn)
        if not fullnames:
            return {}
        info_url = _swap_to_oauth_url(REDDIT_INFO_URL) if use_oauth else REDDIT_INFO_URL
        hydrated: dict[str, dict[str, Any]] = {}
        for start in range(0, len(fullnames), REDDIT_INFO_BATCH_SIZE):
            batch = fullnames[start : start + REDDIT_INFO_BATCH_SIZE]
            try:
                payload, _ = await self._fetch_listing_page(
                    client,
                    info_url,
                    query_params={"id": ",".join(batch), "raw_json": 1},
                    page_num=1,
                    ctx=ctx,
                    max_retries=2,
                )
                children = ((payload or {}).get("data") or {}).get("children") or [] if isinstance(payload, dict) else []
                for ch in children:
                    pdata = (ch or {}).get("data") or {}
                    pid = normalize_reddit_post_id(str(pdata.get("name") or pdata.get("id") or ""))
                    if pid:
                        hydrated[pid] = pdata
            except JobControlError:
                raise
            except Exception as exc:
                await ctx.log(f"[Reddit][ArcticShift] /api/info.json hydration skipped ({exc}).")
        return hydrated

    async def run_job(
        self,
        ctx: JobContext,
        params: dict[str, Any],
        creds: dict[str, Any] | None,
    ) -> list[StagedBundle]:
        targets = parse_lines(params.get("targets"))
        if not targets:
            raise ValueError("Reddit requires at least one subreddit, user, or post URL.")

        ckpt = dict(getattr(ctx, "checkpoint", None) or {})
        sort = str(params.get("sort") or "new")
        time_filter = str(params.get("time_filter") or "week")
        media_filter = str(params.get("media_filter") or "all")
        deep_history = (
            _parse_bool(params.get("deep_history"), default=False)
            if "deep_history" in params
            else _parse_bool(ckpt.get("deep_history"), default=False)
        )
        min_upvotes = _parse_nonneg_int(params.get("min_upvotes"), default=0)
        max_items = _parse_nonneg_int(params.get("max_items"), default=0)
        max_pages = _parse_nonneg_int(params.get("max_pages"), default=0)
        delay_sec = max(0.0, float(params.get("request_delay_sec") if params.get("request_delay_sec") not in (None, "") else 1.5))
        creator_tag_override = str(params.get("creator_override") or "").strip()

        headers, cookies = build_httpx_headers_and_cookies(
            creds, default_ua="tg_archiver/2.0"
        )
        cookies_raw = (creds or {}).get("cookies_raw") or ""
        bundles: list[StagedBundle] = []

        archived_post_ids = ctx.db.get_archived_reddit_ids()
        archived_media_keys = ctx.db.get_archived_reddit_media_keys()

        # Listing pages and staged bundles are volatile. Only the archive
        # transaction can prove which posts survived a retry or restart.
        scanned_targets: set[str] = set()
        save_ckpt_fn = getattr(ctx, "save_checkpoint", None)
        report_transfer_fn = getattr(ctx, "report_transfer", None)

        async def _save_ckpt(payload: dict[str, Any]) -> None:
            data = {
                "provider": "reddit",
                "completed_targets": [],
                "after": "",
                "deep_history": deep_history,
                **payload,
            }
            if save_ckpt_fn:
                await save_ckpt_fn(data)

        client_factory = self._http_client_factory or httpx.AsyncClient
        async with client_factory(
            headers=headers, cookies=cookies, follow_redirects=True, timeout=30.0
        ) as client:
            oauth_token = await _maybe_fetch_reddit_oauth_token(
                client, creds, headers.get("User-Agent", "tg_archiver/2.0"), ctx.log
            )
            if oauth_token:
                headers = {**headers, "Authorization": f"Bearer {oauth_token}"}
                client.headers["Authorization"] = f"Bearer {oauth_token}"

            for target in targets:
                if target in scanned_targets:
                    await ctx.log(f"[Reddit] Skipping duplicate target in this scan: {target}")
                    continue

                await ctx.check_control()
                json_url, label = normalize_reddit_target(target, sort, time_filter)
                req_url = _swap_to_oauth_url(json_url) if oauth_token else json_url
                parsed_req = urlparse(req_url)
                base_req_url = urlunparse((parsed_req.scheme, parsed_req.netloc, parsed_req.path, "", "", ""))
                base_req_params: dict[str, Any] = {
                    k: v[0] for k, v in parse_qs(parsed_req.query).items() if v
                }
                is_single_post = "/comments/" in parsed_req.path.lower()
                eff_sort = _infer_effective_sort(base_req_params, parsed_req.path, sort)
                is_user_target = "/user/" in parsed_req.path.lower() or "/u/" in parsed_req.path.lower()

                pages_fetched = 0
                posts_scanned = 0
                skipped_archived = 0
                await ctx.log(
                    f"[Reddit] Fetching {req_url} ("
                    f"deep_history={deep_history}, max_items={max_items or 'all'}, max_pages={max_pages or 'all'})..."
                )

                direct_media: list[str] = []
                direct_fallback_map: dict[str, str] = {}
                gallery_or_embed_urls: list[str] = []
                video_post_urls: list[str] = []
                direct_post_ids: set[str] = set()
                direct_owners: dict[str, set[str]] = {}
                failed_direct: set[str] = set()
                gallery_post_ids: set[str] = set()
                video_url_post_id: dict[str, str] = {}
                post_meta_map: dict[str, dict[str, str]] = {}
                new_posts_queued = 0
                archived_streak = 0
                seen_direct: set[str] = set()
                seen_gallery: set[str] = set()
                seen_video: set[str] = set()
                seen_post_ids: set[str] = set()
                seen_after: set[str] = set()

                skipped_other = 0
                skipped_domains: dict[str, int] = {}
                errors = 0
                stop_reason = "exhausted"
                after = ""
                last_after_cursor = ""
                oldest_created_utc: int | None = None
                arctic_shift_posts = 0
                fallback_sweep_posts = 0

                def _track_created_utc(post_obj: dict[str, Any]) -> None:
                    nonlocal oldest_created_utc
                    raw_ts = post_obj.get("created_utc")
                    if raw_ts is None:
                        return
                    try:
                        ts_val = int(float(raw_ts))
                    except (TypeError, ValueError):
                        return
                    if ts_val > 0 and (oldest_created_utc is None or ts_val < oldest_created_utc):
                        oldest_created_utc = ts_val

                def _ingest_post(post: dict[str, Any], *, allow_streak_stop: bool) -> str:
                    """Process one Reddit/Arctic Shift post dict. Returns `'streak_stop'`, `'queued'`, `'archived'`, or `'skipped'`."""
                    nonlocal skipped_archived, archived_streak, skipped_other, new_posts_queued
                    raw_post_id = str(post.get("name") or post.get("id") or "").strip()
                    norm_post_id = normalize_reddit_post_id(raw_post_id)
                    is_pinned = bool(post.get("stickied") or post.get("pinned"))

                    if norm_post_id and norm_post_id in archived_post_ids:
                        skipped_archived += 1
                        if allow_streak_stop and not is_pinned and eff_sort == "new" and not is_single_post:
                            archived_streak += 1
                            if archived_streak >= REDDIT_NEW_ARCHIVE_STOP_STREAK:
                                return "streak_stop"
                        return "archived"

                    if int(post.get("score") or 0) < min_upvotes:
                        if not is_pinned:
                            archived_streak = 0
                        skipped_other += 1
                        return "skipped"

                    extracted = extract_reddit_post_media(
                        post,
                        media_filter=media_filter,
                    )
                    if extracted["skipped_domain"]:
                        if not is_pinned:
                            archived_streak = 0
                        dom = extracted["skipped_domain"]
                        skipped_domains[dom] = skipped_domains.get(dom, 0) + 1
                        skipped_other += 1
                        return "skipped"
                    if extracted["skipped_reason"]:
                        if not is_pinned:
                            archived_streak = 0
                        skipped_other += 1
                        return "skipped"

                    if _post_matches_legacy_reddit_media(extracted, archived_media_keys):
                        skipped_archived += 1
                        if allow_streak_stop and not is_pinned and eff_sort == "new" and not is_single_post:
                            archived_streak += 1
                            if archived_streak >= REDDIT_NEW_ARCHIVE_STOP_STREAK:
                                return "streak_stop"
                        return "archived"

                    if not is_pinned:
                        archived_streak = 0

                    new_posts_queued += 1
                    if norm_post_id:
                        post_meta_map[norm_post_id] = {
                            "author": str(post.get("author") or (label if is_user_target else "")).strip(),
                            "subreddit": str(post.get("subreddit") or ("" if is_user_target else label)).strip(),
                            "source_url": _build_reddit_permalink(post) or target,
                        }

                    for u in extracted["direct_media"]:
                        if u not in seen_direct:
                            seen_direct.add(u)
                            direct_media.append(u)
                        if norm_post_id:
                            direct_post_ids.add(norm_post_id)
                            direct_owners.setdefault(u, set()).add(norm_post_id)
                    for p_u, fb_u in (extracted.get("direct_media_fallbacks") or {}).items():
                        if p_u not in direct_fallback_map:
                            direct_fallback_map[p_u] = fb_u
                    for u in extracted["gallery_or_embed_urls"]:
                        if u not in seen_gallery:
                            seen_gallery.add(u)
                            gallery_or_embed_urls.append(u)
                        if norm_post_id:
                            gallery_post_ids.add(norm_post_id)
                    for idx_v, u in enumerate(extracted["video_post_urls"]):
                        if u not in seen_video:
                            seen_video.add(u)
                            video_post_urls.append(u)
                        if norm_post_id:
                            video_url_post_id[u] = norm_post_id
                    return "queued"

                # Do not early-stop sort=new on archived streak when deep_history is explicitly enabled
                allow_new_streak_stop = not deep_history

                while True:
                    await ctx.check_control()
                    remaining_listing = REDDIT_MAX_LISTING_ITEMS - posts_scanned
                    if remaining_listing <= 0:
                        stop_reason = "listing_cap"
                        break
                    if max_items > 0 and new_posts_queued >= max_items:
                        stop_reason = "max_items"
                        break
                    if max_pages > 0 and pages_fetched >= max_pages:
                        stop_reason = "max_pages"
                        break

                    page_limit = min(REDDIT_PAGE_LIMIT, max(1, remaining_listing))
                    q_params: dict[str, Any] = {**base_req_params, "limit": page_limit, "raw_json": 1}
                    if after:
                        q_params["after"] = after

                    page_num = pages_fetched + 1
                    try:
                        payload, rl = await self._fetch_listing_page(
                            client,
                            base_req_url,
                            query_params=q_params,
                            page_num=page_num,
                            ctx=ctx,
                        )
                    except JobControlError:
                        raise
                    except Exception as exc:
                        errors += 1
                        await ctx.log(f"[Reddit] Error fetching page {page_num} for {label}: {exc}")
                        raise

                    pages_fetched = page_num
                    # Single post returns a list of 2 listings; feed listing returns a dict
                    if isinstance(payload, list):
                        listing_data = (payload[0].get("data") or {}) if payload and isinstance(payload[0], dict) else {}
                        children = listing_data.get("children") or []
                        next_after = None
                    elif isinstance(payload, dict):
                        listing_data = payload.get("data") or {}
                        children = listing_data.get("children") or []
                        next_after = listing_data.get("after")
                    else:
                        children = []
                        next_after = None

                    if not children:
                        await ctx.log(f"[Reddit] Page {page_num}: fetched 0 posts (end of listing).")
                        stop_reason = "exhausted"
                        break

                    hit_archived_streak = False
                    for child in children:
                        if posts_scanned >= REDDIT_MAX_LISTING_ITEMS:
                            stop_reason = "listing_cap"
                            break
                        if max_items > 0 and new_posts_queued >= max_items:
                            stop_reason = "max_items"
                            break
                        post = (child or {}).get("data") or {}
                        raw_post_id = str(post.get("name") or post.get("id") or "").strip()
                        norm_post_id = normalize_reddit_post_id(raw_post_id)
                        dedup_key = norm_post_id or raw_post_id
                        if dedup_key:
                            if dedup_key in seen_post_ids:
                                continue
                            seen_post_ids.add(dedup_key)

                        posts_scanned += 1
                        _track_created_utc(post)
                        outcome = _ingest_post(post, allow_streak_stop=allow_new_streak_stop)
                        if outcome == "streak_stop":
                            hit_archived_streak = True
                            stop_reason = "archived_streak"
                            break

                    last_after_cursor = str(next_after or "").strip()
                    await ctx.log(
                        f"[Reddit] Page {page_num}: fetched {len(children)} posts "
                        f"(after={next_after or 'none'}, scanned={posts_scanned}, "
                        f"skipped_archived={skipped_archived}, new={new_posts_queued})"
                    )
                    if report_transfer_fn is not None:
                        try:
                            report_transfer_fn(delta_bytes=0, phase="scanning", file_name=f"u/{label} page {page_num}")
                        except Exception:
                            pass
                    await ctx.emit_progress(
                        {
                            "stage": "scanning",
                            "volume_name": f"u/{label} page {page_num}",
                            "files_done": posts_scanned,
                        }
                    )
                    await _save_ckpt(
                        {
                            "scanned_targets": sorted(scanned_targets),
                            "active_target": target,
                            "scan_after": str(next_after or ""),
                            "pages_fetched": pages_fetched,
                            "posts_scanned": posts_scanned,
                            "skipped_archived": skipped_archived,
                        }
                    )

                    if hit_archived_streak:
                        await ctx.log(
                            f"[Reddit] Early-stopped pagination on sort=new after {archived_streak} "
                            f"consecutive non-pinned already-archived posts."
                        )
                        break

                    if is_single_post or not next_after:
                        stop_reason = "exhausted"
                        break
                    after_str = str(next_after).strip()
                    if after_str in seen_after:
                        await ctx.log(f"[Reddit] Stopping pagination: repeated cursor {after_str}.")
                        stop_reason = "repeated_cursor"
                        break
                    seen_after.add(after_str)
                    after = after_str

                    if posts_scanned >= REDDIT_MAX_LISTING_ITEMS:
                        stop_reason = "listing_cap"
                        break
                    if max_items > 0 and new_posts_queued >= max_items:
                        stop_reason = "max_items"
                        break
                    if max_pages > 0 and pages_fetched >= max_pages:
                        stop_reason = "max_pages"
                        break

                    # Respect Reddit's X-Ratelimit-Remaining / X-Ratelimit-Reset headers politely
                    rl_rem = rl.get("remaining")
                    rl_reset = rl.get("reset")
                    if rl_rem is not None and rl_rem <= 1.0 and rl_reset is not None and rl_reset > 0:
                        wait_rl = min(120.0, rl_reset + 1.0)
                        await ctx.log(
                            f"[Reddit] Rate limit remaining={rl_rem:.0f}; pausing {wait_rl:.1f}s until reset..."
                        )
                        await _sleep_interruptible(wait_rl, sleep_fn=self._sleep_fn, check_control=ctx.check_control)
                    elif delay_sec > 0:
                        await _sleep_interruptible(delay_sec, sleep_fn=self._sleep_fn, check_control=ctx.check_control)

                # Phase 2: Deep history backfill past Reddit's 1,000-post listing cap
                need_deep_backfill = (
                    deep_history
                    and not is_single_post
                    and stop_reason == "listing_cap"
                    and bool(last_after_cursor)
                    and (max_items == 0 or new_posts_queued < max_items)
                )
                if need_deep_backfill:
                    await ctx.log(
                        f"[Reddit][ArcticShift] Live Reddit hit 1,000-post cap (after={last_after_cursor}); "
                        f"continuing history backfill for {label}..."
                    )
                    as_failed = False
                    as_page = 0
                    before_cursor: int | None = (oldest_created_utc + 1) if oldest_created_utc is not None else None
                    as_base_params: dict[str, Any] = {
                        "author" if is_user_target else "subreddit": label,
                        "sort": "desc",
                        "limit": ARCTIC_SHIFT_PAGE_LIMIT,
                    }
                    hydration_queue: list[dict[str, Any]] = []

                    async def _flush_hydration() -> None:
                        if not hydration_queue:
                            return
                        batch = list(hydration_queue)
                        hydration_queue.clear()
                        info_map = await self._hydrate_reddit_posts_info(
                            client,
                            batch,
                            use_oauth=bool(oauth_token),
                            ctx=ctx,
                        )
                        for raw_p in batch:
                            if max_items > 0 and new_posts_queued >= max_items:
                                break
                            pid = normalize_reddit_post_id(str(raw_p.get("name") or raw_p.get("id") or ""))
                            eff_p = info_map.get(pid, raw_p)
                            _ingest_post(eff_p, allow_streak_stop=False)

                    while max_items == 0 or new_posts_queued < max_items:
                        await ctx.check_control()
                        as_page += 1
                        qp = dict(as_base_params)
                        if before_cursor is not None:
                            qp["before"] = int(before_cursor)
                        as_items = await self._fetch_arctic_shift_page(
                            client,
                            query_params=qp,
                            page_num=as_page,
                            ctx=ctx,
                        )
                        if as_items is None:
                            as_failed = True
                            break
                        if not as_items:
                            await ctx.log(f"[Reddit][ArcticShift] Page {as_page}: fetched 0 older posts (end of archive).")
                            stop_reason = "arctic_shift_exhausted"
                            break

                        page_utcs: list[int] = []
                        unseen_on_page = 0
                        for post in as_items:
                            if max_items > 0 and new_posts_queued >= max_items:
                                stop_reason = "max_items"
                                break
                            raw_ts = post.get("created_utc")
                            if raw_ts is not None:
                                try:
                                    ts_i = int(float(raw_ts))
                                    if ts_i > 0:
                                        page_utcs.append(ts_i)
                                except (TypeError, ValueError):
                                    pass
                            raw_pid = str(post.get("name") or post.get("id") or "").strip()
                            norm_pid = normalize_reddit_post_id(raw_pid)
                            dedup_k = norm_pid or raw_pid
                            if dedup_k and dedup_k in seen_post_ids:
                                continue
                            if dedup_k:
                                seen_post_ids.add(dedup_k)
                            unseen_on_page += 1
                            posts_scanned += 1
                            arctic_shift_posts += 1

                            missing_gallery_meta = bool(post.get("is_gallery")) and not (
                                post.get("gallery_data") and post.get("media_metadata")
                            )
                            missing_video_meta = bool(post.get("is_video")) and not (
                                post.get("permalink") or post.get("url_overridden_by_dest")
                            )
                            if (missing_gallery_meta or missing_video_meta) and norm_pid:
                                hydration_queue.append(post)
                                if len(hydration_queue) >= REDDIT_INFO_BATCH_SIZE:
                                    await _flush_hydration()
                                continue
                            _ingest_post(post, allow_streak_stop=False)

                        await _flush_hydration()
                        await ctx.log(
                            f"[Reddit][ArcticShift] Page {as_page}: fetched {len(as_items)} older posts "
                            f"(before={before_cursor if before_cursor is not None else 'none'}, "
                            f"unseen={unseen_on_page}, new={new_posts_queued})"
                        )
                        if report_transfer_fn is not None:
                            try:
                                report_transfer_fn(
                                    delta_bytes=0,
                                    phase="scanning",
                                    file_name=f"ArcticShift {label} page {as_page}",
                                )
                            except Exception:
                                pass
                        await ctx.emit_progress(
                            {
                                "stage": "scanning",
                                "volume_name": f"ArcticShift {label} page {as_page}",
                                "files_done": posts_scanned,
                            }
                        )
                        if max_items > 0 and new_posts_queued >= max_items:
                            stop_reason = "max_items"
                            break
                        if not page_utcs:
                            stop_reason = "arctic_shift_no_timestamp"
                            break
                        min_utc = min(page_utcs)
                        if unseen_on_page == 0:
                            # Already saw every post on this page — step strictly earlier to prevent loops
                            next_before = min_utc if (before_cursor is None or min_utc < before_cursor) else min_utc - 1
                        else:
                            # Use min_utc + 1 so posts sharing the boundary second aren't dropped (`<` semantics)
                            next_before = min_utc + 1
                            if before_cursor is not None and next_before >= before_cursor:
                                next_before = min_utc if min_utc < before_cursor else min_utc - 1
                        if next_before <= 0:
                            stop_reason = "arctic_shift_exhausted"
                            break
                        if before_cursor is not None and next_before >= before_cursor:
                            await ctx.log("[Reddit][ArcticShift] Stopping pagination: cursor stopped advancing.")
                            stop_reason = "arctic_shift_cursor_stuck"
                            break
                        before_cursor = next_before
                        if delay_sec > 0:
                            await _sleep_interruptible(min(delay_sec, 1.0), sleep_fn=self._sleep_fn, check_control=ctx.check_control)

                    # Phase 2B: Multi-sort live Reddit fallback if Arctic Shift failed or yielded 0 older posts
                    if (as_failed or arctic_shift_posts == 0) and (max_items == 0 or new_posts_queued < max_items):
                        await ctx.log(
                            f"[Reddit][Fallback] Arctic Shift yielded 0 older posts; sweeping live multi-sort (top, controversial)..."
                        )
                        for fb_sort in ("top", "controversial"):
                            if max_items > 0 and new_posts_queued >= max_items:
                                break
                            fb_url, _ = normalize_reddit_target(target, fb_sort, "all")
                            fb_req = _swap_to_oauth_url(fb_url) if oauth_token else fb_url
                            fb_parsed = urlparse(fb_req)
                            fb_base = urlunparse((fb_parsed.scheme, fb_parsed.netloc, fb_parsed.path, "", "", ""))
                            fb_params: dict[str, Any] = {
                                k: v[0] for k, v in parse_qs(fb_parsed.query).items() if v
                            }
                            fb_after = ""
                            fb_seen_after: set[str] = set()
                            fb_scanned = 0
                            fb_page = 0
                            while fb_scanned < REDDIT_MAX_LISTING_ITEMS and (max_items == 0 or new_posts_queued < max_items):
                                await ctx.check_control()
                                fb_page += 1
                                q_fb: dict[str, Any] = {
                                    **fb_params,
                                    "limit": min(REDDIT_PAGE_LIMIT, REDDIT_MAX_LISTING_ITEMS - fb_scanned),
                                    "raw_json": 1,
                                }
                                if fb_after:
                                    q_fb["after"] = fb_after
                                try:
                                    fb_payload, _ = await self._fetch_listing_page(
                                        client,
                                        fb_base,
                                        query_params=q_fb,
                                        page_num=fb_page,
                                        ctx=ctx,
                                        max_retries=2,
                                    )
                                except JobControlError:
                                    raise
                                except Exception as exc:
                                    await ctx.log(f"[Reddit][Fallback] sort={fb_sort} page {fb_page} error: {exc}")
                                    break
                                fb_data = (fb_payload.get("data") or {}) if isinstance(fb_payload, dict) else {}
                                fb_children = fb_data.get("children") or []
                                if not fb_children:
                                    break
                                for ch in fb_children:
                                    if max_items > 0 and new_posts_queued >= max_items:
                                        break
                                    post = (ch or {}).get("data") or {}
                                    raw_pid = str(post.get("name") or post.get("id") or "").strip()
                                    norm_pid = normalize_reddit_post_id(raw_pid)
                                    dedup_k = norm_pid or raw_pid
                                    fb_scanned += 1
                                    if dedup_k and dedup_k in seen_post_ids:
                                        continue
                                    if dedup_k:
                                        seen_post_ids.add(dedup_k)
                                    posts_scanned += 1
                                    fallback_sweep_posts += 1
                                    _ingest_post(post, allow_streak_stop=False)
                                fb_next = str(fb_data.get("after") or "").strip()
                                await ctx.log(
                                    f"[Reddit][Fallback] sort={fb_sort} page {fb_page}: fetched {len(fb_children)} "
                                    f"(fallback_new_total={new_posts_queued})"
                                )
                                if not fb_next or fb_next in fb_seen_after:
                                    break
                                fb_seen_after.add(fb_next)
                                fb_after = fb_next
                                if delay_sec > 0:
                                    await _sleep_interruptible(min(delay_sec, 1.0), sleep_fn=self._sleep_fn, check_control=ctx.check_control)
                        stop_reason = "fallback_sweep_complete"

                await ctx.log(
                    f"[Reddit] Skipped {skipped_archived} already-archived post(s); "
                    f"downloading {new_posts_queued} new post(s)..."
                )

                if new_posts_queued == 0:
                    dom_summary = f", skipped_domains={skipped_domains}" if skipped_domains else ""
                    await ctx.log(
                        f"[Reddit] Summary for {label}: pages_fetched={pages_fetched}, posts_scanned={posts_scanned}, "
                        f"media_downloaded=0, skipped_archived={skipped_archived}, "
                        f"skipped_other={skipped_other}, errors={errors}, stop_reason={stop_reason}{dom_summary}"
                    )
                    scanned_targets.add(target)
                    await _save_ckpt(
                        {
                            "scanned_targets": sorted(scanned_targets),
                            "active_target": "",
                            "scan_after": "",
                            "pages_fetched": pages_fetched,
                            "posts_scanned": posts_scanned,
                            "skipped_archived": skipped_archived,
                            "media_downloaded": 0,
                        }
                    )
                    continue

                creator = creator_tag_override or f"#{label}"
                if not creator.startswith("#"):
                    creator = f"#{creator}"
                folder_name = sanitize_folder_name(
                    f"{datetime.now(timezone.utc).strftime('%Y-%m-%d')}_{creator.lstrip('#')}_reddit"
                )
                bundle_dir = reserve_bundle_dir(ctx.staging_dir, folder_name)
                folder_name = bundle_dir.name

                direct_ok = True
                gallery_ok = True
                failed_video_post_ids: set[str] = set()
                direct_stats: dict[str, int] = {}
                skipped_404 = 0
                total_dl_items = len(direct_media) + len(gallery_or_embed_urls) + len(video_post_urls)
                dl_completed = 0
                dl_bytes_total = 0

                def _measure_dir_bytes(d: Path) -> int:
                    tot = 0
                    try:
                        for p in d.rglob("*"):
                            if p.is_file() and p.name != "info.txt":
                                try:
                                    tot += int(p.stat().st_size)
                                except OSError:
                                    pass
                    except OSError:
                        pass
                    return tot

                def _supports_kw(fn: Any, kw_name: str) -> bool:
                    try:
                        sig = inspect.signature(fn)
                        return kw_name in sig.parameters or any(
                            p.kind == inspect.Parameter.VAR_KEYWORD for p in sig.parameters.values()
                        )
                    except (TypeError, ValueError):
                        return False

                async def _emit_dl_progress(label_item: str, files_done: int, bytes_done: int) -> None:
                    pct = round((min(files_done, total_dl_items) / max(1, total_dl_items)) * 100.0, 1)
                    await ctx.emit_progress(
                        {
                            "stage": "downloading",
                            "volume_name": label_item,
                            "files_done": files_done,
                            "files_total": total_dl_items,
                            "bytes_done": bytes_done,
                            "percent": pct,
                        }
                    )

                await _emit_dl_progress(
                    f"u/{label} ({len(direct_media)} img, {len(gallery_or_embed_urls)} gal, {len(video_post_urls)} vid)",
                    0,
                    0,
                )
                if report_transfer_fn is not None:
                    try:
                        report_transfer_fn(delta_bytes=0, phase="downloading", file_name=f"u/{label}")
                    except Exception:
                        pass

                if direct_media:
                    direct_before_bytes = _measure_dir_bytes(bundle_dir)

                    async def _on_direct_prog(p: dict[str, Any]) -> None:
                        nonlocal dl_bytes_total
                        cur_b = int(p.get("bytes_done") or 0)
                        dl_bytes_total = max(dl_bytes_total, direct_before_bytes + cur_b)
                        await _emit_dl_progress(
                            str(p.get("volume_name") or f"u/{label}"),
                            int(p.get("files_done") or 0),
                            dl_bytes_total,
                        )

                    try:
                        direct_kw: dict[str, Any] = {
                            "urls": direct_media,
                            "dest_dir": bundle_dir,
                            "headers": headers,
                            "cookies": cookies,
                            "delay_sec": min(delay_sec, 1.0),
                            "log_cb": ctx.log,
                            "check_control": ctx.check_control,
                        }
                        if _supports_kw(self._direct_downloader, "failed_urls"):
                            direct_kw["failed_urls"] = failed_direct
                        if _supports_kw(self._direct_downloader, "settings"):
                            direct_kw["settings"] = ctx.settings
                        if _supports_kw(self._direct_downloader, "progress_cb"):
                            direct_kw["progress_cb"] = _on_direct_prog
                        if _supports_kw(self._direct_downloader, "activity_cb") and report_transfer_fn is not None:
                            direct_kw["activity_cb"] = report_transfer_fn
                        if _supports_kw(self._direct_downloader, "fallback_urls") and direct_fallback_map:
                            direct_kw["fallback_urls"] = direct_fallback_map
                        if _supports_kw(self._direct_downloader, "stats"):
                            direct_kw["stats"] = direct_stats
                        await self._direct_downloader(**direct_kw)
                        skipped_404 += int(direct_stats.get("skipped_404") or 0)
                    except JobControlError:
                        raise
                    except Exception as exc:
                        direct_ok = False
                        errors += 1
                        await ctx.log(f"[Reddit] Direct media download error: {exc}")
                    dl_completed += len(direct_media)
                    after_b = _measure_dir_bytes(bundle_dir)
                    if after_b > dl_bytes_total:
                        if report_transfer_fn is not None:
                            try:
                                report_transfer_fn(
                                    delta_bytes=after_b - dl_bytes_total,
                                    phase="downloading",
                                    file_name=f"u/{label} images",
                                )
                            except Exception:
                                pass
                        dl_bytes_total = after_b
                    await _emit_dl_progress(f"u/{label} images done", dl_completed, dl_bytes_total)

                if gallery_or_embed_urls:
                    try:
                        gdl_kw: dict[str, Any] = {
                            "urls": gallery_or_embed_urls,
                            "dest_dir": bundle_dir,
                            "cookies_raw": cookies_raw,
                            "log_cb": ctx.log,
                            "check_control": ctx.check_control,
                        }
                        if _supports_kw(self._gallery_dl_runner, "activity_cb") and report_transfer_fn is not None:
                            gdl_kw["activity_cb"] = report_transfer_fn
                        rc = await self._gallery_dl_runner(**gdl_kw)
                        if rc and rc != 0:
                            gallery_ok = False
                            errors += 1
                            await ctx.log(f"[Reddit] gallery-dl exited with status {rc}.")
                    except JobControlError:
                        raise
                    except Exception as exc:
                        gallery_ok = False
                        errors += 1
                        await ctx.log(f"[Reddit] gallery-dl error: {exc}")
                    dl_completed += len(gallery_or_embed_urls)
                    after_b = _measure_dir_bytes(bundle_dir)
                    if after_b > dl_bytes_total:
                        if report_transfer_fn is not None:
                            try:
                                report_transfer_fn(
                                    delta_bytes=after_b - dl_bytes_total,
                                    phase="downloading",
                                    file_name=f"u/{label} galleries",
                                )
                            except Exception:
                                pass
                        dl_bytes_total = after_b
                    await _emit_dl_progress(f"u/{label} galleries done", dl_completed, dl_bytes_total)

                if video_post_urls:
                    for v_idx, vid_url in enumerate(video_post_urls, start=1):
                        v_pid = video_url_post_id.get(vid_url, "")
                        v_label = vid_url.rstrip("/").split("/")[-1] or f"video_{v_idx}"
                        await _emit_dl_progress(v_label, dl_completed, dl_bytes_total)
                        if report_transfer_fn is not None:
                            try:
                                report_transfer_fn(delta_bytes=0, phase="downloading", file_name=v_label)
                            except Exception:
                                pass
                        try:
                            yt_kw: dict[str, Any] = {
                                "urls": [vid_url],
                                "dest_dir": bundle_dir,
                                "cookies_raw": cookies_raw,
                                "log_cb": ctx.log,
                                "check_control": ctx.check_control,
                            }
                            if _supports_kw(self._yt_dlp_runner, "activity_cb") and report_transfer_fn is not None:
                                yt_kw["activity_cb"] = report_transfer_fn
                            rc = await self._yt_dlp_runner(**yt_kw)
                            if rc and rc != 0:
                                errors += 1
                                if v_pid:
                                    failed_video_post_ids.add(v_pid)
                        except JobControlError:
                            raise
                        except Exception as exc:
                            errors += 1
                            if v_pid:
                                failed_video_post_ids.add(v_pid)
                            await ctx.log(f"[Reddit] yt-dlp error on {vid_url}: {exc}")
                        dl_completed += 1
                        after_b = _measure_dir_bytes(bundle_dir)
                        if after_b > dl_bytes_total:
                            if report_transfer_fn is not None:
                                try:
                                    report_transfer_fn(
                                        delta_bytes=after_b - dl_bytes_total,
                                        phase="downloading",
                                        file_name=v_label,
                                    )
                                except Exception:
                                    pass
                            dl_bytes_total = after_b
                        await _emit_dl_progress(v_label, dl_completed, dl_bytes_total)
                files = [p for p in bundle_dir.rglob("*") if p.is_file() and p.name != "info.txt"]
                media_downloaded = len(files)
                dom_summary = (
                    f", skipped_domains={skipped_domains}" if skipped_domains else ""
                )
                extra_hist = (
                    f", arctic_shift_posts={arctic_shift_posts}, fallback_sweep_posts={fallback_sweep_posts}"
                    if (arctic_shift_posts or fallback_sweep_posts)
                    else ""
                )
                await ctx.log(
                    f"[Reddit] Summary for {label}: pages_fetched={pages_fetched}, posts_scanned={posts_scanned}, "
                    f"media_downloaded={media_downloaded}, skipped_404={skipped_404}, "
                    f"skipped_archived={skipped_archived}, "
                    f"skipped_other={skipped_other}, errors={errors}, stop_reason={stop_reason}{extra_hist}{dom_summary}"
                )
                if skipped_404 > 0:
                    await ctx.log(
                        f"[Reddit] Downloaded {media_downloaded} file(s); skipped {skipped_404} deleted/404 URL(s)."
                    )

                if media_downloaded == 0:
                    scanned_targets.add(target)
                    await _save_ckpt(
                        {
                            "scanned_targets": sorted(scanned_targets),
                            "active_target": "",
                            "scan_after": "",
                            "pages_fetched": pages_fetched,
                            "posts_scanned": posts_scanned,
                            "skipped_archived": skipped_archived,
                            "media_downloaded": 0,
                        }
                    )
                    continue

                committed_post_ids: set[str] = set()
                if direct_ok:
                    committed_post_ids.update(direct_post_ids)
                if gallery_ok:
                    committed_post_ids.update(gallery_post_ids)
                for v_pid in video_url_post_id.values():
                    if v_pid and v_pid not in failed_video_post_ids:
                        committed_post_ids.add(v_pid)

                # A successful sibling URL does not complete a partial gallery.
                for url in failed_direct:
                    committed_post_ids.difference_update(direct_owners.get(url, ()))
                if not direct_ok:
                    committed_post_ids.difference_update(direct_post_ids)
                if not gallery_ok:
                    committed_post_ids.difference_update(gallery_post_ids)
                committed_post_ids.difference_update(failed_video_post_ids)

                bundle = StagedBundle(
                    folder_name=folder_name,
                    staging_path=bundle_dir,
                    source_site="reddit",
                    source_url=target,
                    post_date=datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M:%S"),
                    file_count=media_downloaded,
                    caption=(
                        f"Reddit: {target} (sort={sort}, min_upvotes={min_upvotes}, "
                        f"pages={pages_fetched}, posts={posts_scanned})"
                    ),
                    creator_name=creator,
                    all_tags=f"{creator} #reddit",
                    set_group_key=f"reddit:{label.lower()}:{datetime.now(timezone.utc).strftime('%Y%m%d%H%M')}",
                    archived_external_ids=sorted(committed_post_ids),
                    archived_external_meta={
                        pid: post_meta_map[pid] for pid in committed_post_ids if pid in post_meta_map
                    },
                )
                ensure_bundle_info_txt(bundle)
                bundles.append(bundle)

                scanned_targets.add(target)
                await _save_ckpt(
                    {
                        "scanned_targets": sorted(scanned_targets),
                        "active_target": "",
                        "scan_after": "",
                        "pages_fetched": pages_fetched,
                        "posts_scanned": posts_scanned,
                        "skipped_archived": skipped_archived,
                        "media_downloaded": media_downloaded,
                    }
                )
                if delay_sec > 0:
                    await _sleep_interruptible(delay_sec, sleep_fn=self._sleep_fn, check_control=ctx.check_control)

        return bundles
