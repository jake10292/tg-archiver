"""SQLite + FTS5 database layer for tg_archiver."""

from __future__ import annotations

import hashlib
import json
import re
import secrets
import sqlite3
from contextlib import contextmanager
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Iterator
from urllib.parse import parse_qs, unquote, urlparse

from app.crypto import CryptoManager
from app.telegram_links import build_source_post_links, build_telegram_links

REFCODE_RE = re.compile(r"(refcode[A-Za-z0-9]+)", re.IGNORECASE)
REPLY_PREFIX_RE = re.compile(r"\[(?:Reply|Comment)#(\d+)(?::\s*)?")
FOLDER_PARENT_RE = re.compile(r"_(re|cmt)(\d+)_id\d+$")
HASHTAG_RE = re.compile(r"#([^\s#|\[\]\"'\uff0c,\u3002.!\uff01?\uff1f\uff1b;\u3001]+)")
CJK_RUN_RE = re.compile(r"[\u3040-\u30ff\u3400-\u4dbf\u4e00-\u9fff\uf900-\ufaff\uac00-\ud7af]+")
ASCII_RUN_RE = re.compile(r"[A-Za-z0-9][A-Za-z0-9_-]*")

IGNORED_CREATOR_TAGS = {"archive", "collection", "gallery", "photo"}

GENERIC_CATEGORY_TAGS_LOWER = IGNORED_CREATOR_TAGS | {
    "ad", "ads", "promo", "sponsored", "newsletter", "updates", "featured",
    "twitter", "x", "instagram", "ins", "bilibili", "douyin", "weibo", "telegram", "tg", "reddit", "mega", "mediafire",
    "ai_importer", "uncategorized", "media", "studio", "stream", "recording",
    "photos", "photography",
    "video", "videos", "album", "art", "music", "travel", "nature", "wildlife",
    "landscape", "outdoors", "city", "street", "sky", "night", "lighting",
    "forest", "ocean", "sunset", "winter", "spring", "flowers", "desert",
    "plants", "painting", "sports", "food", "morning", "portrait", "preview",
}

_SYNTHETIC_FOLDER_PREFIX_RE = re.compile(r"^\d{4}-\d{2}-\d{2}(?:_\d{2}-\d{2}-\d{2})?_")
_SYNTHETIC_FOLDER_ID_SUFFIX_RE = re.compile(r"_(?:(?:re|cmt)\d+_)?id\d+$", re.IGNORECASE)


def clean_synthetic_folder_name(text: str) -> str:
    """Strip synthetic archive folder timestamp prefixes and trailing `_idNNNN` / `_cmtX_idNNNN` suffixes."""
    cleaned = str(text or "").strip()
    if not cleaned:
        return ""
    cleaned = _SYNTHETIC_FOLDER_PREFIX_RE.sub("", cleaned)
    cleaned = _SYNTHETIC_FOLDER_ID_SUFFIX_RE.sub("", cleaned)
    return cleaned.strip(" _-")

CREATOR_LABEL_RE = re.compile(
    r"\b(?:author|creator|artist|photographer|illustrator|credit)\s*[:@\uff1a]\s*[#@]?([\w.-]{1,40})",
    re.IGNORECASE,
)

BOOKMARK_HASHTAG_RE = re.compile(r"🔖\s*" + HASHTAG_RE.pattern)

INLINE_AUTHOR_RE = re.compile(
    r"\b(?:photos? by|created by|art by|shot by|photography by)\s+[#@]?([\w.-]{2,40})",
    re.IGNORECASE,
)

TITLE_DASH_AUTHOR_RE = re.compile(
    r"^\s*(?:\[[^\]]{1,24}\]\s*)*([\w.]{2,40})\s*[-—]\s*(?:author|creator|photographer|artist)\b",
    re.IGNORECASE,
)

_DESCRIPTOR_SUFFIX_RE = re.compile(
    r"[-_](?:gallery|archive|collection|preview|\d+[-_]?(?:photos?|videos?))$", re.IGNORECASE
)

_INLINE_PROMO_TAIL_RE = re.compile(
    r"\b(?:subscribe (?:now|for (?:more|updates))|follow us for more|join our (?:channel|newsletter)|"
    r"click here to (?:subscribe|join)|sign up for updates|use promo code)\b.*|"
    r"(?:https?://)?(?:t\.me|telegram\.me)/\S+",
    re.IGNORECASE,
)

_EMPTY_OR_DECOR_LINE_RE = re.compile(r"^[\s\W_→←↑↓►▶●•·\-—=|/\\~`]+$", re.UNICODE)

_ROW_UNCATEGORIZED_SQL = """
    (TRIM(COALESCE(s.creator_name, '')) = ''
     OR LOWER(TRIM(LTRIM(s.creator_name, '#'))) = 'uncategorized')
"""

# Filter before aggregation and again when hydrating all parts of matching groups.
# Keep the physical archive available to exports, maintenance and deduplication.
_BROWSER_SETS_SQL = "(SELECT * FROM archive_sets WHERE NOT (is_comment = 1 AND file_count = 0))"

_GROUP_UNCATEGORIZED_SQL = f"""
    s.set_group_key IN (
        SELECT set_group_key FROM {_BROWSER_SETS_SQL}
        GROUP BY set_group_key
        HAVING MAX(CASE WHEN TRIM(COALESCE(creator_name, '')) != ''
                         AND LOWER(TRIM(LTRIM(creator_name, '#'))) != 'uncategorized'
                        THEN 1 ELSE 0 END) = 0
    )
"""


def strip_promo_footer_lines(text: str, *, extra_keywords: list[str] | tuple[str, ...] | None = None) -> str:
    """Strip promo CTA tails, invite links, and ad-only lines while keeping valid author/tag lines intact."""
    raw = str(text or "")
    if not raw.strip():
        return ""
    out_lines: list[str] = []
    kw_list = [str(k or "").strip() for k in (extra_keywords or ()) if str(k or "").strip() and len(str(k or "").strip()) >= 2]
    for seg in re.split(r"[\r\n]+", raw):
        # Preserve pipe-delimited subsegments inside single-line DB captions too
        sub_parts = [p.strip() for p in seg.split("|")]
        kept_subs: list[str] = []
        for sub in sub_parts:
            if not sub:
                continue
            cur = _INLINE_PROMO_TAIL_RE.sub("", sub)
            for kw in kw_list:
                cur = re.sub(re.escape(kw), "", cur, flags=re.IGNORECASE)
            cur = cur.strip(" \t\r\n|·•→←↑↓📷👉👇👆")
            # Drop lines left with only emojis/punctuation/symbols
            if not cur or _EMPTY_OR_DECOR_LINE_RE.match(cur):
                continue
            if not any(ch.isalnum() for ch in cur):
                continue
            kept_subs.append(cur)
        if kept_subs:
            out_lines.append(" | ".join(kept_subs))
    return "\n".join(out_lines)


def _trim_inline_creator_candidate(raw_cand: str) -> str:
    cand = raw_cand.strip(".-")
    cand = _DESCRIPTOR_SUFFIX_RE.sub("", cand)
    if len(cand) < 2 or cand.isdigit():
        return ""
    return cand[:40]


SCHEMA_SQL = """
PRAGMA journal_mode = WAL;
PRAGMA foreign_keys = ON;
PRAGMA busy_timeout = 30000;

CREATE TABLE IF NOT EXISTS app_settings (
    key TEXT PRIMARY KEY,
    value TEXT NOT NULL,
    updated_at TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS sources (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    site_key TEXT UNIQUE NOT NULL,
    display_name TEXT NOT NULL,
    provider_type TEXT NOT NULL DEFAULT 'builtin',
    base_url TEXT NOT NULL DEFAULT '',
    is_builtin INTEGER NOT NULL DEFAULT 1,
    enabled INTEGER NOT NULL DEFAULT 1,
    config_json TEXT NOT NULL DEFAULT '{}',
    created_at TEXT NOT NULL,
    updated_at TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS telegram_channels (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    channel_id INTEGER UNIQUE NOT NULL,
    title TEXT NOT NULL DEFAULT '',
    username TEXT NOT NULL DEFAULT '',
    role TEXT NOT NULL DEFAULT 'source',
    last_msg_id INTEGER NOT NULL DEFAULT 0,
    caption_at_end INTEGER NOT NULL DEFAULT 1,
    fetch_comments INTEGER NOT NULL DEFAULT 1,
    concurrent_downloads INTEGER NOT NULL DEFAULT 4,
    catalog_channel_id INTEGER,
    smart_ai_assist INTEGER NOT NULL DEFAULT 1,
    skip_promo_chatter INTEGER NOT NULL DEFAULT 1,
    ai_profile_json TEXT NOT NULL DEFAULT '{}',
    ai_profile_updated_at TEXT NOT NULL DEFAULT '',
    rule_profile_json TEXT,
    linked_chat_id INTEGER,
    enabled INTEGER NOT NULL DEFAULT 1,
    updated_at TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS creator_aliases (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    alias TEXT NOT NULL,
    alias_norm TEXT UNIQUE NOT NULL,
    canonical_name TEXT NOT NULL,
    created_at TEXT NOT NULL,
    updated_at TEXT NOT NULL
);

CREATE INDEX IF NOT EXISTS idx_creator_aliases_canon ON creator_aliases(canonical_name);

CREATE TABLE IF NOT EXISTS ai_cleanup_batches (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    provider TEXT NOT NULL DEFAULT '',
    model TEXT NOT NULL DEFAULT '',
    approved_count INTEGER NOT NULL DEFAULT 0,
    updated_rows INTEGER NOT NULL DEFAULT 0,
    input_tokens INTEGER NOT NULL DEFAULT 0,
    output_tokens INTEGER NOT NULL DEFAULT 0,
    estimated_cost_usd REAL NOT NULL DEFAULT 0.0,
    snapshot_json TEXT NOT NULL,
    reverted_at TEXT,
    created_at TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS archived_telegram_messages (
    chat_id INTEGER NOT NULL,
    msg_id INTEGER NOT NULL,
    source_channel_id INTEGER NOT NULL DEFAULT 0,
    parent_msg_id INTEGER,
    batch_id INTEGER REFERENCES batches(id) ON DELETE SET NULL,
    folder_name TEXT NOT NULL DEFAULT '',
    status TEXT NOT NULL DEFAULT 'archived',
    created_at TEXT NOT NULL,
    PRIMARY KEY (chat_id, msg_id)
);

CREATE INDEX IF NOT EXISTS idx_archived_tg_msgs_parent
    ON archived_telegram_messages(source_channel_id, parent_msg_id);
CREATE INDEX IF NOT EXISTS idx_archived_tg_msgs_src
    ON archived_telegram_messages(source_channel_id, chat_id, msg_id);

CREATE TABLE IF NOT EXISTS site_credentials (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    site_key TEXT UNIQUE NOT NULL,
    auth_type TEXT NOT NULL DEFAULT 'none',
    cookies_enc TEXT NOT NULL DEFAULT '',
    cookies_format TEXT NOT NULL DEFAULT '',
    cookies_meta_json TEXT NOT NULL DEFAULT '{}',
    credentials_enc TEXT NOT NULL DEFAULT '',
    last_verified_at TEXT,
    last_status TEXT NOT NULL DEFAULT '',
    updated_at TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS batches (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    batch_num INTEGER UNIQUE,
    batch_code TEXT NOT NULL,
    source_site TEXT NOT NULL DEFAULT 'telegram',
    source_channel_id INTEGER,
    destination TEXT NOT NULL DEFAULT 'telegram',
    status TEXT NOT NULL DEFAULT 'archived',
    total_files INTEGER NOT NULL DEFAULT 0,
    total_bytes INTEGER,
    created_at TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS archive_volumes (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    batch_id INTEGER NOT NULL REFERENCES batches(id) ON DELETE CASCADE,
    volume_name TEXT UNIQUE NOT NULL,
    volume_index INTEGER NOT NULL DEFAULT 1,
    size_bytes INTEGER,
    backup_channel_id INTEGER,
    telegram_msg_id INTEGER,
    web_link TEXT NOT NULL DEFAULT '',
    tg_link TEXT NOT NULL DEFAULT '',
    uploaded_at TEXT,
    mirror_channel_id INTEGER,
    mirror_msg_id INTEGER,
    mirror_web_link TEXT NOT NULL DEFAULT '',
    mirror_tg_link TEXT NOT NULL DEFAULT '',
    mirrored_at TEXT
);

CREATE INDEX IF NOT EXISTS idx_archive_volumes_batch_id ON archive_volumes(batch_id);
CREATE INDEX IF NOT EXISTS idx_archive_volumes_msg_id ON archive_volumes(telegram_msg_id);

CREATE TABLE IF NOT EXISTS archive_sets (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    batch_id INTEGER REFERENCES batches(id) ON DELETE SET NULL,
    source_site TEXT NOT NULL DEFAULT 'telegram',
    source_channel_id INTEGER NOT NULL DEFAULT 0,
    source_channel_username TEXT NOT NULL DEFAULT '',
    source_url TEXT NOT NULL DEFAULT '',
    post_date TEXT NOT NULL DEFAULT '',
    first_msg_id INTEGER NOT NULL DEFAULT 0,
    last_msg_id INTEGER NOT NULL DEFAULT 0,
    file_count INTEGER NOT NULL DEFAULT 0,
    folder_name TEXT NOT NULL,
    caption TEXT NOT NULL DEFAULT '',
    creator_name TEXT NOT NULL DEFAULT '',
    all_tags TEXT NOT NULL DEFAULT '',
    catalog_caption TEXT NOT NULL DEFAULT '',
    refcode_code TEXT NOT NULL DEFAULT '',
    set_group_key TEXT NOT NULL DEFAULT '',
    parent_msg_id INTEGER,
    is_comment INTEGER NOT NULL DEFAULT 0,
    local_path TEXT NOT NULL DEFAULT '',
    archive_files_raw TEXT NOT NULL DEFAULT '',
    search_tokens TEXT NOT NULL DEFAULT '',
    thumb_relpath TEXT NOT NULL DEFAULT '',
    thumb_status TEXT NOT NULL DEFAULT '',
    is_favorite INTEGER NOT NULL DEFAULT 0,
    favorited_at TEXT,
    updated_at TEXT NOT NULL DEFAULT '',
    created_at TEXT NOT NULL
);

CREATE INDEX IF NOT EXISTS idx_archive_sets_batch_id ON archive_sets(batch_id);
CREATE INDEX IF NOT EXISTS idx_archive_sets_group_key ON archive_sets(set_group_key);
CREATE INDEX IF NOT EXISTS idx_archive_sets_creator ON archive_sets(creator_name);
CREATE INDEX IF NOT EXISTS idx_archive_sets_post_date ON archive_sets(post_date);
CREATE INDEX IF NOT EXISTS idx_archive_sets_refcode ON archive_sets(refcode_code);

CREATE TABLE IF NOT EXISTS archive_set_thumbs (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    set_id INTEGER NOT NULL REFERENCES archive_sets(id) ON DELETE CASCADE,
    seq_index INTEGER NOT NULL,
    relpath TEXT NOT NULL,
    media_type TEXT NOT NULL DEFAULT 'image',
    source_msg_id INTEGER,
    filename TEXT NOT NULL DEFAULT '',
    size_bytes INTEGER NOT NULL DEFAULT 0,
    created_at TEXT NOT NULL
);

CREATE INDEX IF NOT EXISTS idx_archive_set_thumbs_set_seq ON archive_set_thumbs(set_id, seq_index);
CREATE UNIQUE INDEX IF NOT EXISTS idx_archive_set_thumbs_set_msg
    ON archive_set_thumbs(set_id, source_msg_id)
    WHERE source_msg_id IS NOT NULL;

CREATE VIRTUAL TABLE IF NOT EXISTS archive_sets_fts USING fts5(
    creator_name,
    all_tags,
    folder_name,
    caption,
    catalog_caption,
    refcode_code,
    source_site,
    search_tokens,
    content='archive_sets',
    content_rowid='id',
    tokenize='unicode61 remove_diacritics 2'
);

CREATE TRIGGER IF NOT EXISTS archive_sets_ai AFTER INSERT ON archive_sets BEGIN
    INSERT INTO archive_sets_fts(
        rowid, creator_name, all_tags, folder_name, caption,
        catalog_caption, refcode_code, source_site, search_tokens
    ) VALUES (
        new.id, new.creator_name, new.all_tags, new.folder_name, new.caption,
        new.catalog_caption, new.refcode_code, new.source_site, new.search_tokens
    );
END;

CREATE TRIGGER IF NOT EXISTS archive_sets_ad AFTER DELETE ON archive_sets BEGIN
    INSERT INTO archive_sets_fts(
        archive_sets_fts, rowid, creator_name, all_tags, folder_name, caption,
        catalog_caption, refcode_code, source_site, search_tokens
    ) VALUES (
        'delete', old.id, old.creator_name, old.all_tags, old.folder_name, old.caption,
        old.catalog_caption, old.refcode_code, old.source_site, old.search_tokens
    );
END;

CREATE TRIGGER IF NOT EXISTS archive_sets_au AFTER UPDATE ON archive_sets BEGIN
    INSERT INTO archive_sets_fts(
        archive_sets_fts, rowid, creator_name, all_tags, folder_name, caption,
        catalog_caption, refcode_code, source_site, search_tokens
    ) VALUES (
        'delete', old.id, old.creator_name, old.all_tags, old.folder_name, old.caption,
        old.catalog_caption, old.refcode_code, old.source_site, old.search_tokens
    );
    INSERT INTO archive_sets_fts(
        rowid, creator_name, all_tags, folder_name, caption,
        catalog_caption, refcode_code, source_site, search_tokens
    ) VALUES (
        new.id, new.creator_name, new.all_tags, new.folder_name, new.caption,
        new.catalog_caption, new.refcode_code, new.source_site, new.search_tokens
    );
END;

CREATE TABLE IF NOT EXISTS parent_cache (
    channel_id INTEGER NOT NULL,
    msg_id INTEGER NOT NULL,
    text TEXT NOT NULL,
    PRIMARY KEY (channel_id, msg_id)
);

CREATE TABLE IF NOT EXISTS jobs (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    site_key TEXT NOT NULL,
    job_type TEXT NOT NULL DEFAULT 'standard',
    destination TEXT NOT NULL DEFAULT 'telegram',
    status TEXT NOT NULL DEFAULT 'queued',
    params_json TEXT NOT NULL DEFAULT '{}',
    progress_json TEXT NOT NULL DEFAULT '{}',
    checkpoint_json TEXT NOT NULL DEFAULT '{}',
    auto_resume INTEGER NOT NULL DEFAULT 0,
    error_text TEXT NOT NULL DEFAULT '',
    created_at TEXT NOT NULL,
    started_at TEXT,
    finished_at TEXT
);

CREATE TABLE IF NOT EXISTS domain_recipes (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    domain TEXT UNIQUE NOT NULL,
    recipe_json TEXT NOT NULL,
    created_at TEXT NOT NULL,
    updated_at TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS hosted_media (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    short_id TEXT UNIQUE NOT NULL,
    original_filename TEXT NOT NULL,
    storage_relpath TEXT NOT NULL,
    is_bundle INTEGER NOT NULL DEFAULT 0,
    file_count INTEGER NOT NULL DEFAULT 1,
    mime_type TEXT NOT NULL DEFAULT 'application/octet-stream',
    size_bytes INTEGER NOT NULL DEFAULT 0,
    width INTEGER,
    height INTEGER,
    is_public INTEGER NOT NULL DEFAULT 0,
    created_at TEXT NOT NULL,
    expires_at TEXT,
    archived_batch_num INTEGER,
    telegram_web_link TEXT NOT NULL DEFAULT '',
    embed_relpath TEXT NOT NULL DEFAULT '',
    embed_size_bytes INTEGER NOT NULL DEFAULT 0,
    embed_status TEXT NOT NULL DEFAULT ''
);

CREATE INDEX IF NOT EXISTS idx_hosted_media_short_id ON hosted_media(short_id);
CREATE INDEX IF NOT EXISTS idx_hosted_media_expires_at ON hosted_media(expires_at);

CREATE TABLE IF NOT EXISTS telegram_dialogs (
    channel_id INTEGER PRIMARY KEY,
    title TEXT NOT NULL DEFAULT '',
    username TEXT NOT NULL DEFAULT '',
    entity_type TEXT NOT NULL DEFAULT 'channel',
    participants_count INTEGER,
    refreshed_at TEXT NOT NULL
);


CREATE TABLE IF NOT EXISTS archived_reddit_posts (
    post_id TEXT PRIMARY KEY,
    target_key TEXT NOT NULL DEFAULT '',
    author TEXT NOT NULL DEFAULT '',
    subreddit TEXT NOT NULL DEFAULT '',
    batch_id INTEGER,
    source_url TEXT NOT NULL DEFAULT '',
    archived_at TEXT NOT NULL
);

CREATE INDEX IF NOT EXISTS idx_archived_reddit_posts_target
    ON archived_reddit_posts(target_key);
"""


def utc_now_iso() -> str:
    return datetime.now(timezone.utc).isoformat()


def normalize_creator_key(value: str | None) -> str:
    """Normalize a creator name/alias for case-insensitive matching (strips leading '#' & whitespace)."""
    raw = str(value or "").strip()
    if not raw:
        return ""
    cleaned = " ".join(raw.lstrip("#").split()).strip().lstrip("#").strip()
    if not cleaned or cleaned.lower() in {"uncategorized", "none", "null", "unknown"}:
        return ""
    return cleaned.lower()


def format_creator_canonical(value: str | None) -> str:
    """Format a non-empty creator name consistently with a single leading '#'."""
    raw = str(value or "").strip()
    if not raw:
        return ""
    cleaned = " ".join(raw.lstrip("#").split()).strip().lstrip("#").strip()
    if not cleaned or cleaned.lower() in {"uncategorized", "none", "null", "unknown"}:
        return ""
    return f"#{cleaned}"


def resolve_alias_in_map(
    value: str | None,
    alias_map: dict[str, str] | None,
    *,
    max_hops: int = 4,
) -> str:
    """Resolve `value` against `alias_map` (case-insensitive, '#'-agnostic) safely."""
    formatted = format_creator_canonical(value)
    if not formatted or not alias_map:
        return formatted
    cur_key = normalize_creator_key(formatted)
    seen: set[str] = set()
    cur_val = formatted
    for _ in range(max(1, max_hops)):
        if not cur_key or cur_key in seen:
            break
        seen.add(cur_key)
        mapped = alias_map.get(cur_key)
        if not mapped:
            break
        mapped_fmt = format_creator_canonical(mapped)
        if not mapped_fmt:
            break
        cur_val = mapped_fmt
        nxt_key = normalize_creator_key(cur_val)
        if nxt_key == cur_key:
            break
        cur_key = nxt_key
    return cur_val


def rewrite_tags_with_aliases(
    all_tags: str | None,
    alias_map: dict[str, str] | None,
    *,
    canonical_creator: str = "",
) -> str:
    """Normalize hashtags in `all_tags` against `alias_map`, preserving order & deduplicating."""
    ordered: list[str] = []
    seen: set[str] = set()
    for raw_tok in re.split(r"[\s,]+", str(all_tags or "").strip()):
        tok = raw_tok.strip()
        if not tok:
            continue
        clean_core = tok.lstrip("#").strip()
        if not clean_core:
            continue
        if alias_map:
            key = " ".join(clean_core.split()).lower()
            mapped = resolve_alias_in_map(clean_core, alias_map) if key in alias_map else f"#{clean_core}"
        else:
            mapped = f"#{clean_core}"
        low = mapped.lower()
        if low not in seen:
            seen.add(low)
            ordered.append(mapped)
    c_fmt = format_creator_canonical(canonical_creator)
    if c_fmt and c_fmt.lower() not in seen and " " not in c_fmt:
        # Prepend canonical creator tag when replacing an alias tag cleanly
        ordered.insert(0, c_fmt)
    return " ".join(ordered)


def extract_refcode(text: str) -> str:
    if not text:
        return ""
    match = REFCODE_RE.search(text)
    return match.group(1) if match else ""




_REDDIT_POST_ID_RE = re.compile(r"^[a-z0-9]{3,16}$")
_REDDIT_TEXT_ID_RE = re.compile(
    r"(?:/comments/([a-z0-9]{4,16})(?:/|$|\?)|\bt3_([a-z0-9]{4,16})\b|\breddit_([a-z0-9]{4,16})\b)",
    re.IGNORECASE,
)
_REDDIT_IREDDIT_FILE_RE = re.compile(
    r"^(?:\d+_)?([a-z0-9]{10,16}\.(?:jpe?g|png|webp|gif))$",
    re.IGNORECASE,
)


def normalize_reddit_post_id(raw: str) -> str:
    """Normalize a Reddit post ID or fullname (`t3_abc123` -> `abc123`)."""
    text = str(raw or "").strip().lower()
    if text.startswith("t3_"):
        text = text[3:]
    if not text or not _REDDIT_POST_ID_RE.fullmatch(text):
        return ""
    return text


def extract_reddit_post_id_from_text(text: str) -> str:
    """Extract a normalized Reddit post ID from URLs, captions, folder names, or filenames."""
    raw = str(text or "").strip()
    if not raw:
        return ""
    m = _REDDIT_TEXT_ID_RE.search(raw)
    if not m:
        return ""
    hit = m.group(1) or m.group(2) or m.group(3) or ""
    return normalize_reddit_post_id(hit)


def extract_reddit_legacy_media_keys(filename: str) -> set[str]:
    """Extract recoverable media asset keys from legacy Reddit archive_set_thumbs filenames."""
    raw = str(filename or "").strip()
    if not raw:
        return set()
    base = raw.split("?")[0].rstrip("/").replace("\\", "/").split("/")[-1]
    keys: set[str] = set()
    m_img = _REDDIT_IREDDIT_FILE_RE.fullmatch(base)
    if m_img:
        keys.add(m_img.group(1).lower())
    return keys


def extract_parent_info(caption: str, folder_name: str) -> tuple[int | None, bool]:
    """Return (parent_msg_id, is_comment) inferred from folder_name or caption."""
    if folder_name:
        m = FOLDER_PARENT_RE.search(folder_name)
        if m:
            return int(m.group(2)), m.group(1) == "cmt"
    if caption:
        m = REPLY_PREFIX_RE.search(caption)
        if m:
            is_comment = "[Comment#" in caption
            return int(m.group(1)), is_comment
    return None, False


def extract_tags_from_caption(
    caption: str,
    *,
    extra_ignored: set[str] | list[str] | None = None,
    known_aliases: dict[str, str] | None = None,
) -> tuple[str, str]:
    """Extract (creator_name, all_tags) while ignoring generic category/platform tags."""
    if not caption:
        return "", ""
    cleaned = REPLY_PREFIX_RE.sub("", caption)
    cleaned = cleaned.replace("]", " ")
    if _SYNTHETIC_FOLDER_PREFIX_RE.match(cleaned.strip()):
        cleaned = clean_synthetic_folder_name(cleaned)
    # Strip promo CTA footers/invite links so ad lines never hide valid tags/names above them
    stripped_for_parse = strip_promo_footer_lines(cleaned)
    parse_text = stripped_for_parse if stripped_for_parse else cleaned

    ignored_lower = set(GENERIC_CATEGORY_TAGS_LOWER)
    for t in IGNORED_CREATOR_TAGS:
        ignored_lower.add(t.lower())
    for t in extra_ignored or ():
        clean_t = str(t or "").strip().lstrip("#").lower()
        if clean_t:
            ignored_lower.add(clean_t)

    alias_map: dict[str, str] = {}
    for k, v in (known_aliases or {}).items():
        ck = str(k or "").strip().lstrip("#").lower()
        cv = str(v or "").strip()
        if ck and cv:
            alias_map[ck] = cv if cv.startswith("#") else f"#{cv}"

    def collect_tags(pattern: re.Pattern, text: str) -> list[str]:
        tags = []
        for match in pattern.findall(text):
            tag = match.rstrip(":\uff1a").strip()
            if tag and not tag.isdigit():
                tags.append(tag)
        return tags

    raw_tags = collect_tags(HASHTAG_RE, parse_text)

    # Deduplicate preserving order
    seen: set[str] = set()
    unique_tags: list[str] = []
    for t in raw_tags:
        low = t.lower()
        if low not in seen:
            seen.add(low)
            unique_tags.append(t)

    all_tags = " ".join(f"#{t}" for t in unique_tags)

    # Prefer bookmarked names, then tags appearing before the category list.
    bookmark_tags = collect_tags(BOOKMARK_HASHTAG_RE, parse_text)
    pre_label_part = re.split(
        r"\b(?:tags|labels)\s*🏷?\s*:", parse_text, maxsplit=1, flags=re.IGNORECASE
    )[0]
    pre_tags = collect_tags(HASHTAG_RE, pre_label_part)

    ordered_candidates: list[str] = []
    seen_cand: set[str] = set()
    for t in bookmark_tags + pre_tags + unique_tags:
        tl = t.lower()
        if tl not in seen_cand:
            seen_cand.add(tl)
            ordered_candidates.append(t)

    creator = ""
    for candidate in ordered_candidates:
        low = candidate.lower()
        if low in alias_map:
            creator = alias_map[low]
            break
        if low not in ignored_lower:
            creator = f"#{candidate}"
            break

    if not creator:
        m_lbl = CREATOR_LABEL_RE.search(parse_text)
        if m_lbl:
            cand = _trim_inline_creator_candidate(m_lbl.group(1)) or m_lbl.group(1).strip().lstrip("#@")
            if cand and cand.lower() not in ignored_lower and not cand.isdigit():
                creator = alias_map.get(cand.lower(), f"#{cand}")

    if not creator:
        for m_in in INLINE_AUTHOR_RE.finditer(parse_text):
            cand = _trim_inline_creator_candidate(m_in.group(1))
            if cand and cand.lower() not in ignored_lower and not cand.isdigit():
                creator = alias_map.get(cand.lower(), f"#{cand}")
                break

    if not creator:
        first_ln = next((ln.strip() for ln in re.split(r"[\r\n|]+", parse_text) if ln.strip()), "")
        m_dash = TITLE_DASH_AUTHOR_RE.match(first_ln) if first_ln else None
        if m_dash:
            cand = _trim_inline_creator_candidate(m_dash.group(1))
            if cand and cand.lower() not in ignored_lower and not cand.isdigit():
                creator = alias_map.get(cand.lower(), f"#{cand}")

    return creator, all_tags


def tokenize_for_fts(*parts: str) -> str:
    """Produce normalized ASCII + CJK/Kana/Hangul unigram & bigram tokens for FTS5."""
    tokens: list[str] = []
    seen: set[str] = set()

    def add_tok(tok: str) -> None:
        if tok and tok not in seen:
            seen.add(tok)
            tokens.append(tok)

    combined = " ".join(p for p in parts if p)
    for run in CJK_RUN_RE.findall(combined):
        length = len(run)
        for i, ch in enumerate(run):
            add_tok(ch)
            if i + 1 < length:
                add_tok(run[i : i + 2])

    for word in ASCII_RUN_RE.findall(combined):
        low = word.lower()
        add_tok(low)
        if "-" in low or "_" in low:
            for sub in re.split(r"[-_]+", low):
                add_tok(sub)

    return " ".join(tokens)


def build_fts_match_query(user_query: str) -> str:
    """Convert a user search string into a safe FTS5 MATCH expression."""
    cleaned = (user_query or "").strip()
    if not cleaned:
        return ""

    clauses: list[str] = []
    for raw_term in cleaned.split():
        term = raw_term.lstrip("#").strip()
        if not term:
            continue

        # Walk segments of CJK vs ASCII inside the term
        pos = 0
        for m in CJK_RUN_RE.finditer(term):
            if m.start() > pos:
                ascii_seg = term[pos : m.start()]
                for w in ASCII_RUN_RE.findall(ascii_seg):
                    safe_w = w.lower().replace('"', "")
                    if safe_w:
                        clauses.append(f'"{safe_w}"*')
            cjk = m.group(0)
            if len(cjk) == 1:
                clauses.append(f'"{cjk}"')
            else:
                for i in range(len(cjk) - 1):
                    clauses.append(f'"{cjk[i:i + 2]}"')
            pos = m.end()

        if pos < len(term):
            tail = term[pos:]
            for w in ASCII_RUN_RE.findall(tail):
                safe_w = w.lower().replace('"', "")
                if safe_w:
                    clauses.append(f'"{safe_w}"*')

    return " AND ".join(clauses)


def parse_volume_index(volume_name: str) -> int:
    m = re.search(r"\.7z\.(\d+)$", volume_name, re.IGNORECASE)
    return int(m.group(1)) if m else 1


def parse_batch_num(volume_name: str) -> int | None:
    m = re.match(r"backup_(\d+)\.7z", volume_name, re.IGNORECASE)
    return int(m.group(1)) if m else None


def _short_url_slug(raw_url: str) -> str:
    """Return a compact `host/path` summary for a URL without secrets or query bloat."""
    txt = (raw_url or "").strip()
    if not txt:
        return ""
    if not txt.startswith(("http://", "https://")):
        txt = f"https://{txt}"
    try:
        parsed = urlparse(txt)
    except Exception:
        return txt[:60]
    host = (parsed.netloc or "").lower().removeprefix("www.")
    parts = [p for p in parsed.path.split("/") if p]
    if "mega.nz" in host or "mega.co.nz" in host or "mega.app" in host:
        if len(parts) >= 2 and parts[0].lower() in {"file", "folder"}:
            return f"mega.nz/{parts[0].lower()}/{parts[1]}"
        frag = (parsed.fragment or "").lstrip("!F")
        if "!" in frag:
            return f"mega.nz/{frag.split('!', 1)[0]}"
        return f"mega.nz/{'/'.join(parts[:2])}".rstrip("/")
    if "mediafire.com" in host:
        if len(parts) >= 2 and parts[0].lower() in {"file", "file_premium", "view", "download", "folder"}:
            kind = "folder" if parts[0].lower() == "folder" else "file"
            return f"mediafire.com/{kind}/{parts[1].split(',')[0]}"
        return f"mediafire.com/{'/'.join(parts[:2])}".rstrip("/")
    if parts:
        clean_parts = "/".join(unquote(p) for p in parts[:2])
        return f"{host}/{clean_parts}"
    return host or txt[:60]


def _extract_http_urls_from_params(raw_val: Any) -> list[str]:
    if isinstance(raw_val, list):
        raw_lines = [str(x).strip() for x in raw_val if str(x).strip()]
    else:
        raw_lines = [ln.strip() for ln in str(raw_val or "").splitlines() if ln.strip()]
    found: list[str] = []
    seen: set[str] = set()
    for ln in raw_lines:
        matches = re.findall(r"https?://[^\s<>'\"\]]+", ln, flags=re.IGNORECASE)
        if matches:
            for u in matches:
                u_clean = u.rstrip(".,);]>\"'")
                if u_clean not in seen:
                    seen.add(u_clean)
                    found.append(u_clean)
        elif "." in ln and " " not in ln:
            if ln not in seen:
                seen.add(ln)
                found.append(ln)
    return found


def _summarize_crawler_url(raw_url: str) -> str:
    txt = (raw_url or "").strip()
    if not txt:
        return ""
    try:
        p = urlparse(txt if txt.startswith(("http://", "https://")) else f"https://{txt}")
    except Exception:
        return txt[:50]
    qs = parse_qs(p.query)
    if qs.get("s"):
        return f"Search: {unquote(qs['s'][0]).strip()}"
    parts = [unquote(seg) for seg in p.path.split("/") if seg]
    if len(parts) >= 2 and parts[0].lower() == "tag":
        return f"Tag: {parts[1].replace('-', ' ')}"
    if len(parts) >= 2 and parts[0].lower() == "category":
        return f"Category: {parts[1].replace('-', ' ')}"
    if parts:
        last = parts[-1]
        if last.isdigit() and len(parts) >= 2:
            last = parts[-2]
        last = re.sub(r"\.html?$", "", last, flags=re.IGNORECASE).replace("-", " ").strip()
        if last and last.lower() != "file":
            return last[:60]
    return _short_url_slug(txt)


def derive_job_display_name(
    job: dict[str, Any],
    channel_meta: dict[int, tuple[str, str]] | None = None,
) -> str:
    """Derive a human-readable `display_name` for any job row across all statuses."""
    site = str(job.get("site_key") or "").strip().lower()
    jtype = str(job.get("job_type") or "standard").strip().lower()
    params = job.get("params") or {}

    if site == "telegram":
        action = str(params.get("action") or "sync_channel").strip().lower()
        if action == "download_links":
            links = params.get("links") or []
            lines = links.splitlines() if isinstance(links, str) else links
            count = sum(bool(str(line).strip()) for line in lines)
            return f"Telegram · {count} post link{'s' if count != 1 else ''}"
        if action == "enrich_catalog":
            cat_id = params.get("catalog_channel_id")
            return f"Catalog Enrichment ({cat_id})" if cat_id else "Catalog Enrichment"
        if action == "backfill_thumbs":
            return "Backfill Thumbnails (Force)" if params.get("force") else "Backfill Thumbnails"
        if action == "mirror_backfill":
            return "Mirror Existing Archives"
        try:
            ch_id = int(params.get("channel_id") or 0)
        except (TypeError, ValueError):
            ch_id = 0
        db_title, db_uname = (channel_meta or {}).get(ch_id, ("", ""))
        title = str(params.get("channel_title") or db_title or "").strip()
        uname = str(params.get("channel_username") or db_uname or "").strip().lstrip("@")
        if title:
            return title if (not ch_id or str(ch_id) in title) else f"{title} ({ch_id})"
        if uname:
            return f"@{uname} ({ch_id})" if ch_id else f"@{uname}"
        return f"Channel {ch_id}" if ch_id else "Telegram Sync"

    if jtype == "ai" or site == "ai_importer":
        direct = params.get("direct_media_urls")
        if isinstance(direct, list) and direct:
            count = len(direct)
            first_u = str(direct[0])
        else:
            raw_urls = _extract_http_urls_from_params(params.get("urls") or params.get("targets"))
            count = len(raw_urls)
            first_u = raw_urls[0] if raw_urls else ""
        title = str(params.get("set_title") or "").strip()
        creator_tag = str(params.get("creator_name") or params.get("creator_override") or "").strip()
        src_url = str(params.get("source_url") or first_u or "").strip()
        host = urlparse(src_url).netloc.lower().removeprefix("www.") if src_url.startswith(("http://", "https://")) else ""
        label = title or creator_tag or (f"{creator_tag} • {host}" if creator_tag and host else "") or host or "AI Importer"
        if creator_tag and title and creator_tag.lstrip("#").lower() not in title.lower():
            label = f"{creator_tag} • {title}"
        return f"{label} ({count} link{'s' if count != 1 else ''})" if count > 0 else label

    if site == "upload":
        creator_tag = str(params.get("creator_name") or params.get("creator_override") or "").strip()
        orig = str(params.get("original_filename") or params.get("folder_name") or params.get("caption") or "").strip()
        if creator_tag and orig:
            return f"{creator_tag} • {orig}"
        return orig or creator_tag or "Uploaded Files"

    if site in {"mega", "mediafire"}:
        creator_tag = str(params.get("creator_override") or params.get("creator_name") or "").strip()
        resolved = str(params.get("resolved_title") or params.get("set_title") or "").strip()
        urls = _extract_http_urls_from_params(params.get("urls") or params.get("source_url"))
        if site == "mediafire" and not resolved and len(urls) == 1:
            try:
                p_parts = [unquote(unquote(seg)) for seg in urlparse(urls[0]).path.split("/") if seg]
                if len(p_parts) >= 3 and p_parts[0].lower() in {"file", "file_premium", "view", "download"} and p_parts[2].lower() != "file":
                    resolved = p_parts[2]
            except Exception:
                pass
        label = ""
        if creator_tag and resolved and creator_tag.lstrip("#").lower() not in resolved.lower():
            label = f"{creator_tag} • {resolved}"
        else:
            label = creator_tag or resolved
        if len(urls) > 1:
            base = label or _short_url_slug(urls[0]) or site.upper()
            return f"{base} ({len(urls)} links)"
        if len(urls) == 1:
            slug = _short_url_slug(urls[0])
            if label and slug and label != slug:
                return f"{label} • {slug}"
            return label or slug or site.upper()
        return label or site.upper()

    if site in {"twitter"}:
        creator_tag = str(params.get("creator_override") or "").strip()
        raw_lines = [ln.strip() for ln in str(params.get("targets") or params.get("urls") or "").splitlines() if ln.strip()]
        handles: list[str] = []
        for t in raw_lines:
            if t.startswith(("http://", "https://")):
                segs = [seg for seg in urlparse(t).path.split("/") if seg]
                seg = segs[0] if segs else t
                handles.append(f"@{seg.lstrip('@')}" if site == "twitter" else seg)
            else:
                handles.append(f"@{t.lstrip('@')}" if site == "twitter" else t)
        summary = f"{handles[0]} (+{len(handles) - 1} more)" if len(handles) > 1 else (handles[0] if handles else "")
        if creator_tag and summary and creator_tag.lstrip("#").lower() not in summary.lower():
            return f"{creator_tag} • {summary}"
        return summary or creator_tag or site.title()

    if site == "reddit":
        creator_tag = str(params.get("creator_override") or "").strip()
        raw_lines = [ln.strip() for ln in str(params.get("targets") or params.get("urls") or "").splitlines() if ln.strip()]
        subs: list[str] = []
        for t in raw_lines:
            if t.startswith(("http://", "https://")):
                segs = [seg for seg in urlparse(t).path.split("/") if seg]
                if len(segs) >= 2 and segs[0].lower() == "r":
                    subs.append(f"r/{segs[1]}")
                elif segs:
                    subs.append(segs[-1])
            else:
                clean_s = t.lstrip("/")
                subs.append(clean_s if clean_s.lower().startswith("r/") else f"r/{clean_s}")
        summary = f"{subs[0]} (+{len(subs) - 1} more)" if len(subs) > 1 else (subs[0] if subs else "")
        if creator_tag and summary:
            return f"{creator_tag} • {summary}"
        return summary or creator_tag or "Reddit"

    # Custom Sites, etc.
    creator_tag = str(params.get("creator_override") or "").strip()
    title = str(params.get("set_title") or params.get("resolved_title") or "").strip()
    urls = _extract_http_urls_from_params(params.get("urls") or params.get("targets"))
    url_summary = _summarize_crawler_url(urls[0]) if urls else ""
    base = creator_tag or title or url_summary or site.title() or f"Job #{job.get('id', '?')}"
    if creator_tag and title and creator_tag.lstrip("#").lower() not in title.lower():
        base = f"{creator_tag} • {title}"
    elif creator_tag and url_summary and creator_tag.lstrip("#").lower() not in url_summary.lower() and not url_summary.startswith(("Search:", "Tag:")):
        base = f"{creator_tag} • {url_summary}"
    if len(urls) > 1:
        return f"{base} ({len(urls)} links)"
    return base


def derive_job_display_tooltip(job: dict[str, Any], display_name: str) -> str:
    """Build detailed hover tooltip containing full display_name plus raw channel ID or URL(s)."""
    params = job.get("params") or {}
    parts = [display_name] if display_name else []
    ch_id = params.get("channel_id")
    if ch_id and str(ch_id) not in display_name:
        parts.append(f"ID: {ch_id}")
    urls = _extract_http_urls_from_params(params.get("urls") or params.get("targets") or params.get("source_url"))
    for u in urls[:3]:
        if u not in display_name:
            parts.append(u)
    if len(urls) > 3:
        parts.append(f"... +{len(urls) - 3} more URL(s)")
    return "\n".join(parts)


class Database:
    """Thread-safe SQLite helper managing connections, FTS5 search, and encrypted credentials."""

    def __init__(self, db_path: Path, crypto: CryptoManager | None = None):
        self.db_path = Path(db_path)
        self.crypto = crypto
        self._wal_initialized = False
        self.db_path.parent.mkdir(parents=True, exist_ok=True)

    @contextmanager
    def connect(self) -> Iterator[sqlite3.Connection]:
        conn = sqlite3.connect(str(self.db_path), timeout=30.0)
        conn.row_factory = sqlite3.Row
        if not self._wal_initialized:
            try:
                conn.execute("PRAGMA journal_mode = WAL;")
            except sqlite3.OperationalError:
                pass
            self._wal_initialized = True
        conn.execute("PRAGMA foreign_keys = ON;")
        conn.execute("PRAGMA busy_timeout = 30000;")
        conn.execute("PRAGMA synchronous = NORMAL;")
        conn.execute("PRAGMA temp_store = MEMORY;")
        conn.execute("PRAGMA cache_size = -16384;")
        try:
            yield conn
            conn.commit()
        except Exception:
            conn.rollback()
            raise
        finally:
            conn.close()

    @staticmethod
    def _ensure_archive_identity(conn: sqlite3.Connection) -> None:
        # SQLite cannot drop an inline UNIQUE constraint. Rebuild only legacy
        # tables, preserving column order, FTS rowids and child thumbnail IDs.
        columns = "source_site, source_channel_id, first_msg_id, last_msg_id, folder_name"
        legacy = r",\s*UNIQUE\s*\(\s*" + r"\s*,\s*".join(columns.split(", ")) + r"\s*\)"
        if conn.in_transaction:
            raise RuntimeError("Archive identity migration requires a fresh transaction")
        conn.execute("PRAGMA foreign_keys = OFF")
        try:
            conn.execute("BEGIN IMMEDIATE")
            ddl = conn.execute(
                "SELECT sql FROM sqlite_master WHERE type='table' AND name='archive_sets'"
            ).fetchone()[0]
            updated, count = re.subn(legacy, "", ddl, flags=re.I)
            if count:
                objects = conn.execute(
                    "SELECT sql FROM sqlite_master WHERE tbl_name='archive_sets' "
                    "AND type IN ('index','trigger') AND sql IS NOT NULL"
                ).fetchall()
                sequence = conn.execute(
                    "SELECT seq FROM sqlite_sequence WHERE name='archive_sets'"
                ).fetchone()
                updated = re.sub(r'^CREATE TABLE "?archive_sets"?', "CREATE TABLE archive_sets_new",
                                 updated, count=1, flags=re.I)
                conn.execute(updated)
                conn.execute("INSERT INTO archive_sets_new SELECT * FROM archive_sets")
                conn.execute("DROP TABLE archive_sets")
                conn.execute("ALTER TABLE archive_sets_new RENAME TO archive_sets")
                if sequence:
                    conn.execute("UPDATE sqlite_sequence SET seq=max(seq, ?) WHERE name='archive_sets'",
                                 (sequence[0],))
                for obj in objects:
                    conn.execute(obj[0])
                if conn.execute("PRAGMA foreign_key_check(archive_set_thumbs)").fetchone():
                    raise sqlite3.IntegrityError("Invalid thumbnail reference during archive migration")
            conn.execute(
                f"CREATE UNIQUE INDEX IF NOT EXISTS idx_archive_telegram_identity "
                f"ON archive_sets({columns}) WHERE source_site = 'telegram'"
            )
            conn.commit()
        finally:
            conn.rollback()
            conn.execute("PRAGMA foreign_keys = ON")

    def init_schema(self) -> None:
        with self.connect() as conn:
            conn.executescript(SCHEMA_SQL)
            hm_cols = {
                row["name"]
                for row in conn.execute("PRAGMA table_info(hosted_media)").fetchall()
            }
            if "embed_relpath" not in hm_cols:
                conn.execute(
                    "ALTER TABLE hosted_media ADD COLUMN embed_relpath TEXT NOT NULL DEFAULT ''"
                )
            if "embed_size_bytes" not in hm_cols:
                conn.execute(
                    "ALTER TABLE hosted_media ADD COLUMN embed_size_bytes INTEGER NOT NULL DEFAULT 0"
                )
            if "embed_status" not in hm_cols:
                conn.execute(
                    "ALTER TABLE hosted_media ADD COLUMN embed_status TEXT NOT NULL DEFAULT ''"
                )

            tc_cols = {
                row["name"]
                for row in conn.execute("PRAGMA table_info(telegram_channels)").fetchall()
            }
            if "username" not in tc_cols:
                conn.execute(
                    "ALTER TABLE telegram_channels ADD COLUMN username TEXT NOT NULL DEFAULT ''"
                )
            if "smart_ai_assist" not in tc_cols:
                conn.execute(
                    "ALTER TABLE telegram_channels ADD COLUMN smart_ai_assist INTEGER NOT NULL DEFAULT 1"
                )
            if "skip_promo_chatter" not in tc_cols:
                conn.execute(
                    "ALTER TABLE telegram_channels ADD COLUMN skip_promo_chatter INTEGER NOT NULL DEFAULT 1"
                )
            if "ai_profile_json" not in tc_cols:
                conn.execute(
                    "ALTER TABLE telegram_channels ADD COLUMN ai_profile_json TEXT NOT NULL DEFAULT '{}'"
                )
            if "ai_profile_updated_at" not in tc_cols:
                conn.execute(
                    "ALTER TABLE telegram_channels ADD COLUMN ai_profile_updated_at TEXT NOT NULL DEFAULT ''"
                )
            if "linked_chat_id" not in tc_cols:
                conn.execute(
                    "ALTER TABLE telegram_channels ADD COLUMN linked_chat_id INTEGER"
                )
            if "rule_profile_json" not in tc_cols:
                conn.execute(
                    "ALTER TABLE telegram_channels ADD COLUMN rule_profile_json TEXT"
                )

            as_cols = {
                row["name"]
                for row in conn.execute("PRAGMA table_info(archive_sets)").fetchall()
            }
            if "source_channel_id" not in as_cols:
                conn.execute(
                    "ALTER TABLE archive_sets ADD COLUMN source_channel_id INTEGER NOT NULL DEFAULT 0"
                )
            if "source_channel_username" not in as_cols:
                conn.execute(
                    "ALTER TABLE archive_sets ADD COLUMN source_channel_username TEXT NOT NULL DEFAULT ''"
                )
            if "thumb_relpath" not in as_cols:
                conn.execute(
                    "ALTER TABLE archive_sets ADD COLUMN thumb_relpath TEXT NOT NULL DEFAULT ''"
                )
            if "thumb_status" not in as_cols:
                conn.execute(
                    "ALTER TABLE archive_sets ADD COLUMN thumb_status TEXT NOT NULL DEFAULT ''"
                )
            if "is_favorite" not in as_cols:
                conn.execute(
                    "ALTER TABLE archive_sets ADD COLUMN is_favorite INTEGER NOT NULL DEFAULT 0"
                )
            if "favorited_at" not in as_cols:
                conn.execute("ALTER TABLE archive_sets ADD COLUMN favorited_at TEXT")
            if "updated_at" not in as_cols:
                conn.execute(
                    "ALTER TABLE archive_sets ADD COLUMN updated_at TEXT NOT NULL DEFAULT ''"
                )

            self._ensure_archive_identity(conn)
            conn.execute(
                "CREATE INDEX IF NOT EXISTS idx_archive_sets_source_site ON archive_sets(source_site)"
            )
            conn.execute(
                "CREATE INDEX IF NOT EXISTS idx_archive_sets_source_channel ON archive_sets(source_channel_id)"
            )
            conn.execute(
                "CREATE INDEX IF NOT EXISTS idx_archive_sets_site_ch_created ON archive_sets(source_site, source_channel_id, created_at)"
            )
            conn.execute(
                "CREATE INDEX IF NOT EXISTS idx_archive_sets_favorite ON archive_sets(is_favorite)"
            )
            conn.execute(
                "CREATE INDEX IF NOT EXISTS idx_archive_set_thumbs_media_set ON archive_set_thumbs(media_type, set_id)"
            )

            av_cols = {
                row["name"]
                for row in conn.execute("PRAGMA table_info(archive_volumes)").fetchall()
            }
            if "mirror_channel_id" not in av_cols:
                conn.execute(
                    "ALTER TABLE archive_volumes ADD COLUMN mirror_channel_id INTEGER"
                )
            if "mirror_msg_id" not in av_cols:
                conn.execute(
                    "ALTER TABLE archive_volumes ADD COLUMN mirror_msg_id INTEGER"
                )
            if "mirror_web_link" not in av_cols:
                conn.execute(
                    "ALTER TABLE archive_volumes ADD COLUMN mirror_web_link TEXT NOT NULL DEFAULT ''"
                )
            if "mirror_tg_link" not in av_cols:
                conn.execute(
                    "ALTER TABLE archive_volumes ADD COLUMN mirror_tg_link TEXT NOT NULL DEFAULT ''"
                )
            if "mirrored_at" not in av_cols:
                conn.execute(
                    "ALTER TABLE archive_volumes ADD COLUMN mirrored_at TEXT"
                )
            conn.execute(
                "CREATE INDEX IF NOT EXISTS idx_archive_volumes_mirror_msg ON archive_volumes(mirror_channel_id, mirror_msg_id)"
            )

            job_cols = {
                row["name"]
                for row in conn.execute("PRAGMA table_info(jobs)").fetchall()
            }
            if "checkpoint_json" not in job_cols:
                conn.execute(
                    "ALTER TABLE jobs ADD COLUMN checkpoint_json TEXT NOT NULL DEFAULT '{}'"
                )
            if "auto_resume" not in job_cols:
                conn.execute(
                    "ALTER TABLE jobs ADD COLUMN auto_resume INTEGER NOT NULL DEFAULT 0"
                )
            conn.execute(
                "CREATE INDEX IF NOT EXISTS idx_jobs_status_site_id ON jobs(status, site_key, auto_resume, id)"
            )

            # Reconcile legacy batches.total_bytes from distinct archive_volumes when missing
            conn.execute(
                """
                UPDATE batches
                SET total_bytes = (
                    SELECT COALESCE(SUM(v.size_bytes), 0)
                    FROM archive_volumes v
                    WHERE v.batch_id = batches.id AND v.size_bytes IS NOT NULL
                )
                WHERE total_bytes IS NULL
                  AND EXISTS (
                      SELECT 1 FROM archive_volumes v
                      WHERE v.batch_id = batches.id AND COALESCE(v.size_bytes, 0) > 0
                  )
                """
            )

            base_cnt = conn.execute("SELECT COUNT(*) FROM archive_sets").fetchone()[0]
            fts_cnt = conn.execute("SELECT COUNT(*) FROM archive_sets_fts_docsize").fetchone()[0]
            if base_cnt > 0 and fts_cnt == 0:
                conn.execute("INSERT INTO archive_sets_fts(archive_sets_fts) VALUES('rebuild')")

            # One-time migration marker for per-media v2 backfill: re-enable legacy 'skipped' sets with archived files
            migrated_v2 = conn.execute(
                "SELECT value FROM app_settings WHERE key = 'thumbs_v2_reset_skipped_v1'"
            ).fetchone()
            if not migrated_v2:
                conn.execute(
                    """
                    UPDATE archive_sets
                    SET thumb_status = ''
                    WHERE source_site = 'telegram'
                      AND thumb_status = 'skipped'
                      AND file_count > 0
                      AND NOT EXISTS (
                          SELECT 1 FROM archive_set_thumbs t WHERE t.set_id = archive_sets.id
                      )
                    """
                )
                conn.execute(
                    """
                    INSERT INTO app_settings(key, value, updated_at)
                    VALUES ('thumbs_v2_reset_skipped_v1', '1', ?)
                    ON CONFLICT(key) DO UPDATE SET value = excluded.value, updated_at = excluded.updated_at
                    """,
                    (utc_now_iso(),),
                )

            # One-time seed of archived_telegram_messages from existing Telegram rows for thread-first dedup
            seeded_msgs = conn.execute(
                "SELECT value FROM app_settings WHERE key = 'archived_tg_msgs_seeded_v1'"
            ).fetchone()
            if not seeded_msgs:
                existing_rows = conn.execute(
                    """
                    SELECT id, batch_id, source_channel_id, first_msg_id, last_msg_id,
                           parent_msg_id, folder_name, created_at
                    FROM archive_sets
                    WHERE source_site = 'telegram'
                      AND source_channel_id != 0
                      AND first_msg_id > 0
                      AND is_comment = 0
                    """
                ).fetchall()
                seed_tuples: list[tuple[Any, ...]] = []
                for er in existing_rows:
                    ch_id = int(er["source_channel_id"])
                    f_id = int(er["first_msg_id"])
                    l_id = max(f_id, int(er["last_msg_id"] or f_id))
                    if (l_id - f_id) > 1000:
                        l_id = f_id
                    for mid in range(f_id, l_id + 1):
                        seed_tuples.append(
                            (
                                ch_id,
                                mid,
                                ch_id,
                                er["parent_msg_id"],
                                er["batch_id"],
                                er["folder_name"] or "",
                                "archived",
                                er["created_at"] or utc_now_iso(),
                            )
                        )
                if seed_tuples:
                    conn.executemany(
                        """
                        INSERT OR IGNORE INTO archived_telegram_messages(
                            chat_id, msg_id, source_channel_id, parent_msg_id,
                            batch_id, folder_name, status, created_at
                        ) VALUES (?, ?, ?, ?, ?, ?, ?, ?)
                        """,
                        seed_tuples,
                    )
                conn.execute(
                    """
                    INSERT INTO app_settings(key, value, updated_at)
                    VALUES ('archived_tg_msgs_seeded_v1', '1', ?)
                    ON CONFLICT(key) DO UPDATE SET value = excluded.value, updated_at = excluded.updated_at
                    """,
                    (utc_now_iso(),),
                )

            self._backfill_telegram_source_metadata_conn(conn)

    def backfill_telegram_source_metadata(
        self,
        conn: sqlite3.Connection | None = None,
        *,
        default_source_channel_id: int = 0,
    ) -> int:
        """Backfill missing source_channel_id / source_channel_username on Telegram archive rows."""
        if conn is not None:
            return self._backfill_telegram_source_metadata_conn(
                conn, default_source_channel_id=default_source_channel_id
            )
        with self.connect() as c:
            return self._backfill_telegram_source_metadata_conn(
                c, default_source_channel_id=default_source_channel_id
            )

    def _backfill_telegram_source_metadata_conn(
        self,
        conn: sqlite3.Connection,
        default_source_channel_id: int = 0,
    ) -> int:
        updated = 0

        # 1. Sync known usernames from cached dialogs into telegram_channels
        conn.execute(
            """
            UPDATE telegram_channels
            SET username = LTRIM((SELECT d.username FROM telegram_dialogs d WHERE d.channel_id = telegram_channels.channel_id), '@')
            WHERE COALESCE(username, '') = ''
              AND EXISTS (
                  SELECT 1 FROM telegram_dialogs d
                  WHERE d.channel_id = telegram_channels.channel_id AND COALESCE(d.username, '') != ''
              )
            """
        )

        # 2. Backfill archive_sets.source_channel_id from batches where missing/zero
        cur_batch = conn.execute(
            """
            UPDATE archive_sets
            SET source_channel_id = (
                SELECT b.source_channel_id FROM batches b
                WHERE b.id = archive_sets.batch_id AND COALESCE(b.source_channel_id, 0) != 0
            )
            WHERE source_site = 'telegram'
              AND COALESCE(source_channel_id, 0) = 0
              AND batch_id IS NOT NULL
              AND EXISTS (
                  SELECT 1 FROM batches b
                  WHERE b.id = archive_sets.batch_id AND COALESCE(b.source_channel_id, 0) != 0
              )
            """
        )
        updated += cur_batch.rowcount if cur_batch.rowcount and cur_batch.rowcount > 0 else 0

        # 2b. Match remaining Telegram rows via jobs.params.channel_id or single source channel
        missing_rows = conn.execute(
            """
            SELECT s.id, s.batch_id, b.created_at AS batch_created_at
            FROM archive_sets s
            LEFT JOIN batches b ON b.id = s.batch_id
            WHERE s.source_site = 'telegram' AND COALESCE(s.source_channel_id, 0) = 0
            """
        ).fetchall()
        if missing_rows:
            job_rows = conn.execute(
                """
                SELECT params_json, started_at, finished_at, created_at
                FROM jobs
                WHERE site_key = 'telegram'
                ORDER BY id DESC
                """
            ).fetchall()
            sync_jobs: list[tuple[int, str, str]] = []
            distinct_job_channels: set[int] = set()
            for jr in job_rows:
                try:
                    p = json.loads(jr["params_json"] or "{}")
                except Exception:
                    continue
                if p.get("action") in {None, "", "sync_channel"} and p.get("channel_id"):
                    try:
                        ch_id = int(p["channel_id"])
                    except (TypeError, ValueError):
                        continue
                    distinct_job_channels.add(ch_id)
                    sync_jobs.append(
                        (
                            ch_id,
                            str(jr["started_at"] or jr["created_at"] or ""),
                            str(jr["finished_at"] or "9999-12-31"),
                        )
                    )

            src_channels = [
                int(r["channel_id"])
                for r in conn.execute(
                    "SELECT channel_id FROM telegram_channels WHERE role = 'source'"
                ).fetchall()
            ]
            fallback_ch = 0
            if len(distinct_job_channels) == 1:
                fallback_ch = next(iter(distinct_job_channels))
            elif len(src_channels) == 1:
                fallback_ch = src_channels[0]
            elif default_source_channel_id:
                fallback_ch = int(default_source_channel_id)

            for mr in missing_rows:
                resolved_ch = 0
                b_ts = str(mr["batch_created_at"] or "")
                if b_ts:
                    for ch_id, j_start, j_end in sync_jobs:
                        if j_start and j_start <= b_ts <= j_end:
                            resolved_ch = ch_id
                            break
                if resolved_ch == 0 and fallback_ch != 0:
                    resolved_ch = fallback_ch
                if resolved_ch == 0 and default_source_channel_id:
                    resolved_ch = int(default_source_channel_id)
                if resolved_ch != 0:
                    conn.execute(
                        "UPDATE archive_sets SET source_channel_id = ? WHERE id = ?",
                        (resolved_ch, int(mr["id"])),
                    )
                    updated += 1

        # 3. Backfill archive_sets.source_channel_username from telegram_dialogs / telegram_channels
        cur_uname = conn.execute(
            """
            UPDATE archive_sets
            SET source_channel_username = LTRIM(COALESCE(
                NULLIF((SELECT d.username FROM telegram_dialogs d WHERE d.channel_id = archive_sets.source_channel_id), ''),
                NULLIF((SELECT c.username FROM telegram_channels c WHERE c.channel_id = archive_sets.source_channel_id), ''),
                ''
            ), '@')
            WHERE source_site = 'telegram'
              AND COALESCE(source_channel_username, '') = ''
              AND COALESCE(source_channel_id, 0) != 0
              AND (
                  EXISTS (
                      SELECT 1 FROM telegram_dialogs d
                      WHERE d.channel_id = archive_sets.source_channel_id AND COALESCE(d.username, '') != ''
                  )
                  OR EXISTS (
                      SELECT 1 FROM telegram_channels c
                      WHERE c.channel_id = archive_sets.source_channel_id AND COALESCE(c.username, '') != ''
                  )
              )
            """
        )
        updated += cur_uname.rowcount if cur_uname.rowcount and cur_uname.rowcount > 0 else 0
        return updated

    # ---------- App Settings ----------

    def set_setting(self, key: str, value: str) -> None:
        now = utc_now_iso()
        with self.connect() as conn:
            conn.execute(
                """
                INSERT INTO app_settings(key, value, updated_at)
                VALUES (?, ?, ?)
                ON CONFLICT(key) DO UPDATE SET value = excluded.value, updated_at = excluded.updated_at
                """,
                (key, str(value), now),
            )

    def get_setting(self, key: str, default: str | None = None) -> str | None:
        with self.connect() as conn:
            row = conn.execute(
                "SELECT value FROM app_settings WHERE key = ?", (key,)
            ).fetchone()
            return row["value"] if row else default

    def delete_setting(self, key: str) -> None:
        with self.connect() as conn:
            conn.execute("DELETE FROM app_settings WHERE key = ?", (key,))

    # ---------- Telegram Channels ----------

    @staticmethod
    def _decode_channel_profile(raw: str | None) -> dict[str, Any]:
        if not raw:
            return {}
        try:
            parsed = json.loads(raw)
            return dict(parsed) if isinstance(parsed, dict) else {}
        except Exception:
            return {}

    @staticmethod
    def _decode_channel_rule_profile(raw: str | None) -> dict[str, Any] | None:
        if not raw:
            return None
        try:
            parsed = json.loads(raw)
            return dict(parsed) if isinstance(parsed, dict) and parsed else None
        except Exception:
            return None

    def upsert_telegram_channel(
        self,
        channel_id: int,
        title: str = "",
        role: str = "source",
        last_msg_id: int | None = None,
        caption_at_end: bool = True,
        fetch_comments: bool = True,
        concurrent_downloads: int = 4,
        catalog_channel_id: int | None = None,
        username: str | None = None,
        smart_ai_assist: bool | None = None,
        skip_promo_chatter: bool | None = None,
        ai_profile_json: str | None = None,
        ai_profile_updated_at: str | None = None,
        linked_chat_id: int | None = None,
        rule_profile_json: str | None = None,
    ) -> None:
        now = utc_now_iso()
        clean_uname = username.strip().lstrip("@") if username is not None else None
        smart_flag = (1 if smart_ai_assist else 0) if smart_ai_assist is not None else None
        promo_flag = (1 if skip_promo_chatter else 0) if skip_promo_chatter is not None else None
        with self.connect() as conn:
            existing = conn.execute(
                "SELECT last_msg_id, smart_ai_assist, skip_promo_chatter, rule_profile_json FROM telegram_channels WHERE channel_id = ?",
                (channel_id,),
            ).fetchone()
            eff_last_msg = (
                last_msg_id
                if last_msg_id is not None
                else (existing["last_msg_id"] if existing else 0)
            )
            eff_smart = (
                smart_flag
                if smart_flag is not None
                else (int(existing["smart_ai_assist"]) if existing else 1)
            )
            eff_promo = (
                promo_flag
                if promo_flag is not None
                else (int(existing["skip_promo_chatter"]) if existing else 1)
            )
            conn.execute(
                """
                INSERT INTO telegram_channels(
                    channel_id, title, username, role, last_msg_id, caption_at_end,
                    fetch_comments, concurrent_downloads, catalog_channel_id,
                    smart_ai_assist, skip_promo_chatter, ai_profile_json,
                    ai_profile_updated_at, rule_profile_json, linked_chat_id, enabled, updated_at
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, 1, ?)
                ON CONFLICT(channel_id) DO UPDATE SET
                    title = CASE WHEN excluded.title != '' THEN excluded.title ELSE telegram_channels.title END,
                    username = CASE WHEN ? IS NOT NULL THEN excluded.username ELSE telegram_channels.username END,
                    role = excluded.role,
                    last_msg_id = CASE WHEN ? IS NOT NULL THEN excluded.last_msg_id ELSE telegram_channels.last_msg_id END,
                    caption_at_end = excluded.caption_at_end,
                    fetch_comments = excluded.fetch_comments,
                    concurrent_downloads = excluded.concurrent_downloads,
                    catalog_channel_id = COALESCE(excluded.catalog_channel_id, telegram_channels.catalog_channel_id),
                    smart_ai_assist = COALESCE(?, telegram_channels.smart_ai_assist),
                    skip_promo_chatter = COALESCE(?, telegram_channels.skip_promo_chatter),
                    ai_profile_json = CASE WHEN ? IS NOT NULL THEN excluded.ai_profile_json ELSE telegram_channels.ai_profile_json END,
                    ai_profile_updated_at = CASE WHEN ? IS NOT NULL THEN excluded.ai_profile_updated_at ELSE telegram_channels.ai_profile_updated_at END,
                    rule_profile_json = CASE WHEN ? IS NOT NULL THEN excluded.rule_profile_json ELSE telegram_channels.rule_profile_json END,
                    linked_chat_id = COALESCE(?, telegram_channels.linked_chat_id),
                    updated_at = excluded.updated_at
                """,
                (
                    channel_id,
                    title,
                    clean_uname or "",
                    role,
                    eff_last_msg,
                    1 if caption_at_end else 0,
                    1 if fetch_comments else 0,
                    concurrent_downloads,
                    catalog_channel_id,
                    eff_smart,
                    eff_promo,
                    ai_profile_json or "{}",
                    ai_profile_updated_at or "",
                    rule_profile_json,
                    linked_chat_id,
                    now,
                    clean_uname,
                    last_msg_id,
                    smart_flag,
                    promo_flag,
                    ai_profile_json,
                    ai_profile_updated_at,
                    rule_profile_json,
                    linked_chat_id,
                ),
            )

    def get_telegram_channel(self, channel_id: int) -> dict[str, Any] | None:
        with self.connect() as conn:
            row = conn.execute(
                "SELECT * FROM telegram_channels WHERE channel_id = ?", (channel_id,)
            ).fetchone()
            if not row:
                return None
            d = dict(row)
            d["ai_profile"] = self._decode_channel_profile(d.get("ai_profile_json"))
            d["rule_profile"] = self._decode_channel_rule_profile(d.get("rule_profile_json"))
            return d

    def save_telegram_channel_rule_profile(
        self,
        channel_id: int,
        rule_profile: dict[str, Any] | None,
        *,
        title: str = "",
        username: str | None = None,
        linked_chat_id: int | None = None,
    ) -> dict[str, Any] | None:
        """Persist nullable `rule_profile_json` onto `telegram_channels` safely."""
        existing = self.get_telegram_channel(channel_id)
        if not existing:
            self.upsert_telegram_channel(
                channel_id=channel_id,
                title=title,
                role="source",
                last_msg_id=0,
                username=username,
                linked_chat_id=linked_chat_id,
            )
        raw_json = json.dumps(rule_profile, ensure_ascii=False) if rule_profile is not None else None
        now = utc_now_iso()
        with self.connect() as conn:
            conn.execute(
                """
                UPDATE telegram_channels
                SET rule_profile_json = ?,
                    title = CASE WHEN ? != '' AND title = '' THEN ? ELSE title END,
                    username = COALESCE(NULLIF(?, ''), username),
                    linked_chat_id = COALESCE(?, linked_chat_id),
                    updated_at = ?
                WHERE channel_id = ?
                """,
                (
                    raw_json,
                    title,
                    title,
                    (username or "").strip().lstrip("@"),
                    linked_chat_id,
                    now,
                    channel_id,
                ),
            )
        return self.get_telegram_channel(channel_id)

    def save_telegram_channel_profile(
        self,
        channel_id: int,
        profile: dict[str, Any],
        *,
        title: str = "",
        username: str | None = None,
        linked_chat_id: int | None = None,
    ) -> dict[str, Any] | None:
        now = utc_now_iso()
        profile_json = json.dumps(profile, ensure_ascii=False)
        existing = self.get_telegram_channel(channel_id)
        if existing:
            self.upsert_telegram_channel(
                channel_id=channel_id,
                title=title or str(existing.get("title") or ""),
                role=str(existing.get("role") or "source"),
                last_msg_id=None,
                caption_at_end=bool(existing.get("caption_at_end", 1)),
                fetch_comments=bool(existing.get("fetch_comments", 1)),
                concurrent_downloads=int(existing.get("concurrent_downloads") or 4),
                catalog_channel_id=existing.get("catalog_channel_id"),
                username=username,
                smart_ai_assist=bool(existing.get("smart_ai_assist", 1)),
                skip_promo_chatter=bool(existing.get("skip_promo_chatter", 1)),
                ai_profile_json=profile_json,
                ai_profile_updated_at=now,
                linked_chat_id=linked_chat_id,
            )
        else:
            caption_at_end = bool(profile.get("caption_at_end", True))
            self.upsert_telegram_channel(
                channel_id=channel_id,
                title=title,
                role="source",
                last_msg_id=0,
                caption_at_end=caption_at_end,
                fetch_comments=True,
                concurrent_downloads=4,
                username=username,
                smart_ai_assist=True,
                skip_promo_chatter=True,
                ai_profile_json=profile_json,
                ai_profile_updated_at=now,
                linked_chat_id=linked_chat_id,
            )
        return self.get_telegram_channel(channel_id)

    def get_archived_telegram_msg_keys(self, *chat_or_channel_ids: int) -> set[tuple[int, int]]:
        ids = sorted({int(x) for x in chat_or_channel_ids if x})
        if not ids:
            return set()
        ph = ",".join("?" for _ in ids)
        with self.connect() as conn:
            rows = conn.execute(
                f"""
                SELECT chat_id, msg_id
                FROM archived_telegram_messages
                WHERE chat_id IN ({ph}) OR source_channel_id IN ({ph})
                """,
                ids + ids,
            ).fetchall()
            return {(int(r["chat_id"]), int(r["msg_id"])) for r in rows}

    def archived_telegram_ids(self, chat_id: int, message_ids: list[int]) -> set[int]:
        """Check one post or album against the (chat_id, msg_id) primary key."""
        if not message_ids:
            return set()
        placeholders = ",".join("?" for _ in message_ids)
        with self.connect() as conn:
            rows = conn.execute(
                f"SELECT msg_id FROM archived_telegram_messages WHERE chat_id=? AND msg_id IN ({placeholders})",
                (chat_id, *message_ids),
            )
            return {row["msg_id"] for row in rows}

    def record_scanned_telegram_comments(
        self, channel_id: int, parent_id: int, keys: list[tuple[int, int]]
    ) -> None:
        """Deduplicate replies that require no transfer, without creating a batch or set."""
        with self.connect() as conn:
            self.record_archived_telegram_messages_conn(
                conn, [(chat, mid, channel_id, parent_id, None, "") for chat, mid in keys]
            )

    def record_archived_telegram_messages_conn(
        self,
        conn: sqlite3.Connection,
        refs: list[tuple[int, int, int, int | None, int | None, str]],
        *,
        now: str | None = None,
    ) -> int:
        if not refs:
            return 0
        ts = now or utc_now_iso()
        rows = [
            (int(chat_id), int(msg_id), int(src_ch_id), parent_id, batch_id, folder_name or "", "archived", ts)
            for (chat_id, msg_id, src_ch_id, parent_id, batch_id, folder_name) in refs
            if int(msg_id) > 0 and int(chat_id) != 0
        ]
        if not rows:
            return 0
        conn.executemany(
            """
            INSERT INTO archived_telegram_messages(
                chat_id, msg_id, source_channel_id, parent_msg_id,
                batch_id, folder_name, status, created_at
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?)
            ON CONFLICT(chat_id, msg_id) DO UPDATE SET
                batch_id = COALESCE(excluded.batch_id, archived_telegram_messages.batch_id),
                parent_msg_id = COALESCE(excluded.parent_msg_id, archived_telegram_messages.parent_msg_id),
                folder_name = CASE WHEN excluded.folder_name != '' THEN excluded.folder_name ELSE archived_telegram_messages.folder_name END
            """,
            rows,
        )
        return len(rows)

    def get_thread_parent_meta(self, channel_id: int, parent_msg_id: int) -> dict[str, str] | None:
        with self.connect() as conn:
            row = conn.execute(
                """
                SELECT creator_name, all_tags, refcode_code, set_group_key, caption, catalog_caption
                FROM archive_sets
                WHERE source_site = 'telegram'
                  AND source_channel_id = ?
                  AND is_comment = 0
                  AND first_msg_id <= ?
                  AND last_msg_id >= ?
                ORDER BY id DESC
                LIMIT 1
                """,
                (channel_id, parent_msg_id, parent_msg_id),
            ).fetchone()
            if row:
                return {k: str(row[k] or "") for k in row.keys()}
            # Fallback via archived_telegram_messages (covers album siblings/linked discussion msgs)
            ref = conn.execute(
                """
                SELECT batch_id, folder_name, parent_msg_id
                FROM archived_telegram_messages
                WHERE source_channel_id = ? AND msg_id = ?
                ORDER BY created_at DESC
                LIMIT 1
                """,
                (channel_id, parent_msg_id),
            ).fetchone()
            if ref:
                if ref["batch_id"] and ref["folder_name"]:
                    row2 = conn.execute(
                        """
                        SELECT creator_name, all_tags, refcode_code, set_group_key, caption, catalog_caption
                        FROM archive_sets
                        WHERE batch_id = ? AND folder_name = ?
                        ORDER BY id DESC LIMIT 1
                        """,
                        (int(ref["batch_id"]), str(ref["folder_name"])),
                    ).fetchone()
                    if row2:
                        return {k: str(row2[k] or "") for k in row2.keys()}
                if ref["parent_msg_id"]:
                    pid2 = int(ref["parent_msg_id"])
                    if pid2 != parent_msg_id:
                        row3 = conn.execute(
                            """
                            SELECT creator_name, all_tags, refcode_code, set_group_key, caption, catalog_caption
                            FROM archive_sets
                            WHERE source_site = 'telegram'
                              AND source_channel_id = ?
                              AND is_comment = 0
                              AND first_msg_id <= ?
                              AND last_msg_id >= ?
                            ORDER BY id DESC LIMIT 1
                            """,
                            (channel_id, pid2, pid2),
                        ).fetchone()
                        if row3:
                            return {k: str(row3[k] or "") for k in row3.keys()}
            return None

    def list_archive_creator_names(self, channel_id: int | None = None, limit: int = 80) -> list[str]:
        with self.connect() as conn:
            if channel_id:
                rows = conn.execute(
                    """
                    SELECT creator_name, COUNT(*) AS cnt
                    FROM archive_sets
                    WHERE creator_name != '' AND source_channel_id = ?
                    GROUP BY creator_name
                    ORDER BY cnt DESC, creator_name ASC
                    LIMIT ?
                    """,
                    (channel_id, limit),
                ).fetchall()
            else:
                rows = conn.execute(
                    """
                    SELECT creator_name, COUNT(*) AS cnt
                    FROM archive_sets
                    WHERE creator_name != ''
                    GROUP BY creator_name
                    ORDER BY cnt DESC, creator_name ASC
                    LIMIT ?
                    """,
                    (limit,),
                ).fetchall()
            return [str(r["creator_name"]) for r in rows if r["creator_name"]]

    def list_sets_for_creator_cleanup(
        self, *, channel_id: int | None = None, limit: int = 1000
    ) -> list[dict[str, Any]]:
        ch_clause = "AND source_channel_id = ?" if channel_id else ""
        args: list[Any] = [int(channel_id)] if channel_id else []
        args.append(int(limit))
        with self.connect() as conn:
            rows = conn.execute(
                f"""
                SELECT id, source_site, source_channel_id, folder_name, caption,
                       catalog_caption, refcode_code, creator_name, all_tags,
                       parent_msg_id, is_comment, set_group_key
                FROM archive_sets
                WHERE 1=1 {ch_clause}
                ORDER BY id DESC
                LIMIT ?
                """,
                args,
            ).fetchall()
            return [dict(r) for r in rows]

    def update_set_creator_and_tags(
        self, set_id: int, *, creator_name: str, all_tags: str
    ) -> bool:
        with self.connect() as conn:
            row = conn.execute(
                """
                SELECT source_site, folder_name, caption, catalog_caption, refcode_code
                FROM archive_sets WHERE id = ?
                """,
                (set_id,),
            ).fetchone()
            if not row:
                return False
            tokens = tokenize_for_fts(
                creator_name,
                all_tags,
                row["folder_name"],
                row["caption"],
                row["catalog_caption"],
                row["refcode_code"],
                row["source_site"],
            )
            cur = conn.execute(
                """
                UPDATE archive_sets
                SET creator_name = ?,
                    all_tags = ?,
                    search_tokens = ?
                WHERE id = ?
                """,
                (creator_name, all_tags, tokens, set_id),
            )
            return cur.rowcount > 0

    # ---------- Encrypted Site Credentials ----------

    def save_site_credentials(
        self,
        site_key: str,
        *,
        auth_type: str = "mixed",
        cookies_raw: str | None = None,
        cookies_format: str = "",
        cookies_meta: dict[str, Any] | None = None,
        credentials: dict[str, Any] | None = None,
        last_status: str = "",
    ) -> None:
        if not self.crypto:
            raise RuntimeError("CryptoManager is required to save encrypted site credentials.")
        now = utc_now_iso()
        cookies_enc = self.crypto.encrypt_str(cookies_raw) if cookies_raw is not None else None
        creds_enc = self.crypto.encrypt_json(credentials) if credentials is not None else None
        meta_json = json.dumps(cookies_meta or {}, ensure_ascii=False)

        meta_param = meta_json if cookies_meta is not None else None

        with self.connect() as conn:
            existing = conn.execute(
                "SELECT * FROM site_credentials WHERE site_key = ?", (site_key,)
            ).fetchone()
            if existing:
                conn.execute(
                    """
                    UPDATE site_credentials SET
                        auth_type = ?,
                        cookies_enc = COALESCE(?, cookies_enc),
                        cookies_format = CASE WHEN ? != '' THEN ? ELSE cookies_format END,
                        cookies_meta_json = COALESCE(?, cookies_meta_json),
                        credentials_enc = COALESCE(?, credentials_enc),
                        last_status = CASE WHEN ? != '' THEN ? ELSE last_status END,
                        updated_at = ?
                    WHERE site_key = ?
                    """,
                    (
                        auth_type,
                        cookies_enc,
                        cookies_format,
                        cookies_format,
                        meta_param,
                        creds_enc,
                        last_status,
                        last_status,
                        now,
                        site_key,
                    ),
                )
            else:
                conn.execute(
                    """
                    INSERT INTO site_credentials(
                        site_key, auth_type, cookies_enc, cookies_format,
                        cookies_meta_json, credentials_enc, last_status, updated_at
                    ) VALUES (?, ?, ?, ?, ?, ?, ?, ?)
                    """,
                    (
                        site_key,
                        auth_type,
                        cookies_enc or "",
                        cookies_format,
                        meta_json,
                        creds_enc or "",
                        last_status,
                        now,
                    ),
                )

    def get_site_credentials(self, site_key: str) -> dict[str, Any] | None:
        if not self.crypto:
            raise RuntimeError("CryptoManager is required to decrypt site credentials.")
        with self.connect() as conn:
            row = conn.execute(
                "SELECT * FROM site_credentials WHERE site_key = ?", (site_key,)
            ).fetchone()
            if not row:
                return None
            return {
                "site_key": row["site_key"],
                "auth_type": row["auth_type"],
                "cookies_raw": self.crypto.decrypt_str(row["cookies_enc"]) if row["cookies_enc"] else "",
                "cookies_format": row["cookies_format"],
                "cookies_meta": json.loads(row["cookies_meta_json"] or "{}"),
                "credentials": self.crypto.decrypt_json(row["credentials_enc"]) if row["credentials_enc"] else {},
                "last_verified_at": row["last_verified_at"],
                "last_status": row["last_status"],
                "updated_at": row["updated_at"],
            }

    # ---------- Batches & Volumes ----------

    def get_or_create_batch(
        self,
        conn: sqlite3.Connection,
        batch_num: int | None,
        batch_code: str,
        *,
        source_site: str = "telegram",
        source_channel_id: int | None = None,
        destination: str = "telegram",
        created_at: str | None = None,
    ) -> int:
        if batch_num is not None:
            row = conn.execute(
                "SELECT id FROM batches WHERE batch_num = ?", (batch_num,)
            ).fetchone()
            if row:
                return int(row["id"])
        else:
            row = conn.execute(
                "SELECT id FROM batches WHERE batch_code = ?", (batch_code,)
            ).fetchone()
            if row:
                return int(row["id"])

        cur = conn.execute(
            """
            INSERT INTO batches(
                batch_num, batch_code, source_site, source_channel_id,
                destination, status, total_files, created_at
            ) VALUES (?, ?, ?, ?, ?, 'archived', 0, ?)
            """,
            (
                batch_num,
                batch_code,
                source_site,
                source_channel_id,
                destination,
                created_at or utc_now_iso(),
            ),
        )
        return int(cur.lastrowid)

    def ensure_volume(
        self,
        conn: sqlite3.Connection,
        batch_id: int,
        volume_name: str,
        *,
        backup_channel_id: int | None = None,
    ) -> int:
        vol_norm = volume_name.strip().lower()
        row = conn.execute(
            "SELECT id FROM archive_volumes WHERE volume_name = ?", (vol_norm,)
        ).fetchone()
        if row:
            return int(row["id"])

        cur = conn.execute(
            """
            INSERT INTO archive_volumes(
                batch_id, volume_name, volume_index, backup_channel_id
            ) VALUES (?, ?, ?, ?)
            """,
            (batch_id, vol_norm, parse_volume_index(vol_norm), backup_channel_id),
        )
        return int(cur.lastrowid)

    def update_volume_telegram_link(
        self,
        volume_name: str,
        backup_channel_id: int,
        telegram_msg_id: int,
        *,
        size_bytes: int | None = None,
        uploaded_at: str | None = None,
    ) -> bool:
        vol_norm = volume_name.strip().lower()
        web_link, tg_link = build_telegram_links(backup_channel_id, telegram_msg_id)
        with self.connect() as conn:
            cur = conn.execute(
                """
                UPDATE archive_volumes
                SET backup_channel_id = ?,
                    telegram_msg_id = ?,
                    web_link = ?,
                    tg_link = ?,
                    size_bytes = COALESCE(?, size_bytes),
                    uploaded_at = COALESCE(?, uploaded_at)
                WHERE volume_name = ?
                """,
                (
                    backup_channel_id,
                    telegram_msg_id,
                    web_link,
                    tg_link,
                    size_bytes,
                    uploaded_at,
                    vol_norm,
                ),
            )
            return cur.rowcount > 0

    def get_all_volumes_map(self) -> dict[str, dict[str, Any]]:
        with self.connect() as conn:
            rows = conn.execute(
                """
                SELECT v.*, b.batch_num, b.batch_code
                FROM archive_volumes v
                JOIN batches b ON b.id = v.batch_id
                ORDER BY b.batch_num ASC, v.volume_index ASC
                """
            ).fetchall()
            return {r["volume_name"]: dict(r) for r in rows}

    def get_volume_record(
        self, *, volume_id: int | None = None, volume_name: str | None = None
    ) -> dict[str, Any] | None:
        with self.connect() as conn:
            if volume_id is not None:
                row = conn.execute(
                    "SELECT * FROM archive_volumes WHERE id = ?", (int(volume_id),)
                ).fetchone()
            elif volume_name:
                row = conn.execute(
                    "SELECT * FROM archive_volumes WHERE volume_name = ?",
                    (volume_name.strip().lower(),),
                ).fetchone()
            else:
                return None
            return dict(row) if row else None

    def list_batch_volumes(self, batch_id: int) -> list[dict[str, Any]]:
        with self.connect() as conn:
            rows = conn.execute(
                "SELECT * FROM archive_volumes WHERE batch_id = ? ORDER BY volume_index ASC, id ASC",
                (int(batch_id),),
            ).fetchall()
            return [dict(r) for r in rows]

    @staticmethod
    def _parse_int_channel(raw: str | int | None) -> int | None:
        if raw is None:
            return None
        s = str(raw).strip()
        if not s:
            return None
        if re.fullmatch(r"-?\d+", s):
            return int(s)
        return None

    def get_mirror_settings(self, settings: Any = None) -> dict[str, Any]:
        raw_enabled = self.get_setting("mirror_backup_enabled")
        if raw_enabled is not None:
            enabled = str(raw_enabled).strip().lower() in {"1", "true", "yes", "on"}
        else:
            enabled = bool(getattr(settings, "mirror_backup_enabled", False)) if settings else False

        raw_ch = self.get_setting("mirror_backup_channel_id")
        if raw_ch is None:
            channel_id = str(getattr(settings, "mirror_backup_channel", "") or "").strip() if settings else ""
        else:
            channel_id = str(raw_ch).strip()

        resolved = self._parse_int_channel(channel_id)
        if resolved is None and channel_id:
            cached_res = self.get_setting("mirror_backup_resolved_id")
            resolved = self._parse_int_channel(cached_res)
        title = str(self.get_setting("mirror_backup_channel_title") or "").strip()
        return {
            "enabled": enabled,
            "channel_id": channel_id,
            "resolved_channel_id": resolved,
            "channel_title": title,
        }

    def save_mirror_settings(
        self,
        *,
        enabled: bool,
        channel_id: str,
        resolved_channel_id: int | None = None,
        channel_title: str | None = None,
    ) -> dict[str, Any]:
        ch_clean = str(channel_id or "").strip()
        old_ch = str(self.get_setting("mirror_backup_channel_id") or "").strip()
        self.set_setting("mirror_backup_enabled", "1" if enabled else "0")
        self.set_setting("mirror_backup_channel_id", ch_clean)
        direct_int = self._parse_int_channel(ch_clean)
        if resolved_channel_id is not None:
            self.set_setting("mirror_backup_resolved_id", str(int(resolved_channel_id)))
        elif direct_int is not None:
            self.set_setting("mirror_backup_resolved_id", str(direct_int))
        elif ch_clean != old_ch:
            self.set_setting("mirror_backup_resolved_id", "")

        if channel_title is not None:
            self.set_setting("mirror_backup_channel_title", channel_title.strip())
        elif ch_clean != old_ch:
            self.set_setting("mirror_backup_channel_title", "")
        return self.get_mirror_settings()

    def update_volume_mirror_link(
        self,
        volume_name: str,
        mirror_channel_id: int,
        mirror_msg_id: int,
        *,
        mirror_username: str = "",
        mirrored_at: str | None = None,
    ) -> bool:
        vol_norm = volume_name.strip().lower()
        uname = (mirror_username or "").strip().lstrip("@")
        if uname:
            m_web = f"https://t.me/{uname}/{int(mirror_msg_id)}"
            m_tg = f"tg://resolve?domain={uname}&post={int(mirror_msg_id)}"
        else:
            m_web, m_tg = build_telegram_links(mirror_channel_id, int(mirror_msg_id))
        ts = mirrored_at or utc_now_iso()
        with self.connect() as conn:
            cur = conn.execute(
                """
                UPDATE archive_volumes
                SET mirror_channel_id = ?,
                    mirror_msg_id = ?,
                    mirror_web_link = ?,
                    mirror_tg_link = ?,
                    mirrored_at = ?
                WHERE volume_name = ?
                """,
                (
                    int(mirror_channel_id),
                    int(mirror_msg_id),
                    m_web,
                    m_tg,
                    ts,
                    vol_norm,
                ),
            )
            return cur.rowcount > 0

    def list_volumes_needing_mirror(
        self,
        *,
        target_mirror_channel_id: int | None = None,
        remirror_on_channel_change: bool = True,
    ) -> list[dict[str, Any]]:
        with self.connect() as conn:
            if target_mirror_channel_id is not None and remirror_on_channel_change:
                rows = conn.execute(
                    """
                    SELECT v.*, b.batch_num, b.batch_code
                    FROM archive_volumes v
                    JOIN batches b ON b.id = v.batch_id
                    WHERE v.telegram_msg_id IS NOT NULL
                      AND v.backup_channel_id IS NOT NULL
                      AND v.backup_channel_id != ?
                      AND (v.mirror_msg_id IS NULL OR COALESCE(v.mirror_channel_id, 0) != ?)
                    ORDER BY b.batch_num ASC, v.volume_index ASC, v.id ASC
                    """,
                    (int(target_mirror_channel_id), int(target_mirror_channel_id)),
                ).fetchall()
            else:
                rows = conn.execute(
                    """
                    SELECT v.*, b.batch_num, b.batch_code
                    FROM archive_volumes v
                    JOIN batches b ON b.id = v.batch_id
                    WHERE v.telegram_msg_id IS NOT NULL
                      AND v.backup_channel_id IS NOT NULL
                      AND v.mirror_msg_id IS NULL
                    ORDER BY b.batch_num ASC, v.volume_index ASC, v.id ASC
                    """
                ).fetchall()
            return [dict(r) for r in rows]

    # ---------- Search & Grouped Sets ----------

    @staticmethod
    def _selection_manifest(conn, matched_sql, params, grouped):
        """Expand matching cards like the gallery, without fetching slides or captions."""
        key = "s.set_group_key" if grouped else "s.id"
        cards = {}
        batches = {}
        conn.execute("BEGIN")
        for row in conn.execute(f"""
            SELECT {key} AS identity, s.set_group_key, s.batch_id,
                   COUNT(*) AS parts, SUM(s.file_count) AS files
            FROM {_BROWSER_SETS_SQL} s
            WHERE {key} IN ({matched_sql})
            GROUP BY {key}, s.batch_id
        """, params):
            card_key = row["identity"] if grouped else f"set:{row['identity']}"
            card = cards.setdefault(card_key, {
                "card_key": card_key, "set_group_key": row["set_group_key"],
                "total_files": 0, "part_count": 0, "batch_ids": [],
            })
            card["total_files"] += row["files"] or 0
            card["part_count"] += row["parts"]
            bid = row["batch_id"]
            if bid is not None:
                card["batch_ids"].append(bid)
                batches.setdefault(bid, [])

        # Return shared volumes only once, even for batches with thousands of cards.
        ids = list(batches)
        for start in range(0, len(ids), 500):
            chunk = ids[start:start + 500]
            marks = ",".join("?" for _ in chunk)
            for volume in conn.execute(f"""
                SELECT id, batch_id, size_bytes, web_link FROM archive_volumes
                WHERE batch_id IN ({marks}) ORDER BY batch_id, volume_index
            """, chunk):
                batches[volume["batch_id"]].append(dict(volume))
        return {"grouped": grouped, "total": len(cards), "items": list(cards.values()), "batches": batches}

    def search_sets(
        self,
        *,
        query: str = "",
        creator: str = "",
        tag: str = "",
        source_site: str = "",
        source_channel_id: int | None = None,
        batch_num: int | None = None,
        date_from: str = "",
        date_to: str = "",
        favorites_only: bool = False,
        uncategorized_only: bool = False,
        grouped: bool = True,
        media_type: str = "",
        sort: str = "",
        seed: str | int | None = None,
        limit: int = 50,
        offset: int = 0,
        selection: bool = False,
    ) -> dict[str, Any]:
        """Search archive sets using FTS5 + metadata filters, returning grouped sets & volumes."""
        sort_key = (sort or "").strip().lower() or ("recently_favorited" if favorites_only else "recently_added")
        sort_sql_map = {
            "recently_added": "latest_created_at DESC, COALESCE(max_batch_id, 0) DESC, max_id DESC",
            "post_date_desc": "latest_date DESC, lead_id DESC",
            "post_date_asc": "earliest_date ASC, lead_id ASC",
            "batch_desc": "COALESCE(max_batch_num, 0) DESC, max_id DESC",
            "most_files": "total_files DESC, max_id DESC",
            "file_count_desc": "total_files DESC, max_id DESC",
        }
        order_expr = sort_sql_map.get(sort_key, sort_sql_map["recently_added"])
        if sort_key in {"favorited", "recently_favorited"}:
            # SQLite DESC places NULLs last. The flag separates legacy stars from unstarred sets.
            order_expr = "is_favorite DESC, favorited_at DESC, " + sort_sql_map["recently_added"]
        active_seed: str | None = None
        if sort_key in {"random", "shuffle"}:
            raw_seed = "" if seed is None else str(seed).strip()
            active_seed = raw_seed or secrets.token_hex(6)

        where_clauses = ["1=1"]
        params: list[Any] = []
        joins = ["LEFT JOIN batches b ON b.id = s.batch_id"]

        fts_expr = build_fts_match_query(query)
        if query.strip() and fts_expr:
            joins.append("JOIN archive_sets_fts fts ON fts.rowid = s.id")
            where_clauses.append("archive_sets_fts MATCH ?")
            params.append(fts_expr)

        if creator.strip():
            c_raw = creator.strip()
            if c_raw.lower() in {"__uncategorized__", "uncategorized"}:
                where_clauses.append(_GROUP_UNCATEGORIZED_SQL if grouped else _ROW_UNCATEGORIZED_SQL)
            else:
                c_norm = c_raw.lstrip("#")
                where_clauses.append("(s.creator_name LIKE ? OR s.all_tags LIKE ?)")
                params.extend([f"%{c_norm}%", f"%#{c_norm}%"])

        if tag.strip():
            t_norm = tag.strip().lstrip("#")
            where_clauses.append("(s.all_tags LIKE ? OR s.caption LIKE ?)")
            params.extend([f"%#{t_norm}%", f"%#{t_norm}%"])

        if source_site.strip():
            where_clauses.append("s.source_site = ?")
            params.append(source_site.strip())

        if source_channel_id is not None:
            where_clauses.append("s.source_channel_id = ?")
            params.append(int(source_channel_id))

        if batch_num is not None:
            where_clauses.append("b.batch_num = ?")
            params.append(batch_num)

        if date_from.strip():
            where_clauses.append("s.post_date >= ?")
            params.append(date_from.strip())

        if date_to.strip():
            dt_to = date_to.strip()
            if len(dt_to) == 10:
                dt_to = f"{dt_to} 23:59:59"
            where_clauses.append("s.post_date <= ?")
            params.append(dt_to)

        if grouped and (favorites_only or len(where_clauses) > 1):
            # Search may match just one newly archived part of an already starred group.
            # An unfiltered listing can aggregate directly without the extra join.
            joins.append(f"""
                LEFT JOIN (
                    SELECT set_group_key, MAX(favorited_at) AS favorited_at
                    FROM {_BROWSER_SETS_SQL} WHERE is_favorite = 1 GROUP BY set_group_key
                ) stars ON stars.set_group_key = s.set_group_key
            """)
            favorite_flag = "stars.set_group_key IS NOT NULL"
            favorite_time = "stars.favorited_at"
        else:
            favorite_flag = "s.is_favorite = 1"
            favorite_time = "CASE WHEN s.is_favorite = 1 THEN s.favorited_at END"
        if favorites_only:
            where_clauses.append(favorite_flag)

        if uncategorized_only:
            where_clauses.append(_GROUP_UNCATEGORIZED_SQL if grouped else _ROW_UNCATEGORIZED_SQL)

        mt_raw = (media_type or "").strip().lower()
        mt_norm = {"photo": "image", "photos": "image", "img": "image", "vid": "video", "videos": "video"}.get(
            mt_raw, mt_raw
        )
        if mt_norm in {"image", "video"}:
            if grouped:
                where_clauses.append(
                    f"""
                    s.set_group_key IN (
                        SELECT DISTINCT s2.set_group_key
                        FROM {_BROWSER_SETS_SQL} s2
                        JOIN archive_set_thumbs t2 ON t2.set_id = s2.id
                        WHERE t2.media_type = ?
                    )
                    """
                )
            else:
                where_clauses.append(
                    """
                    EXISTS (
                        SELECT 1 FROM archive_set_thumbs t2
                        WHERE t2.set_id = s.id AND t2.media_type = ?
                    )
                    """
                )
            params.append(mt_norm)

        join_sql = "\n".join(joins)
        where_sql = " AND ".join(where_clauses)
        group_by_expr = "s.set_group_key" if grouped else "s.id"

        with self.connect() as conn:
            if selection:
                matched = f"SELECT {group_by_expr} FROM {_BROWSER_SETS_SQL} s {join_sql} WHERE {where_sql}"
                return self._selection_manifest(conn, matched, params, grouped)

            # Fetch matching grouped sets OR individual per-batch rows ordered cleanly
            group_sql = f"""
                SELECT s.set_group_key,
                       MIN(s.id) AS lead_id,
                       MAX(s.id) AS max_id,
                       MAX(s.batch_id) AS max_batch_id,
                       MAX(b.batch_num) AS max_batch_num,
                       MAX(REPLACE(s.created_at, 'T', ' ')) AS latest_created_at,
                       MAX(s.post_date) AS latest_date,
                       MIN(s.post_date) AS earliest_date,
                       SUM(s.file_count) AS total_files,
                       MAX({favorite_flag}) AS is_favorite,
                       MAX({favorite_time}) AS favorited_at
                FROM {_BROWSER_SETS_SQL} s
                {join_sql}
                WHERE {where_sql}
                GROUP BY {group_by_expr}
                ORDER BY {order_expr}
            """
            all_groups = conn.execute(group_sql, params).fetchall()
            if sort_key in {"largest_size", "size_desc"} and all_groups:
                batch_sz_rows = conn.execute(
                    "SELECT batch_id, COALESCE(SUM(size_bytes), 0) AS sz FROM archive_volumes GROUP BY batch_id"
                ).fetchall()
                vol_sz_by_batch = {int(r["batch_id"]): int(r["sz"] or 0) for r in batch_sz_rows}
                if grouped:
                    pair_rows = conn.execute(
                        f"SELECT DISTINCT set_group_key, batch_id FROM {_BROWSER_SETS_SQL} WHERE batch_id IS NOT NULL"
                    ).fetchall()
                    group_bytes: dict[str, int] = {}
                    for pr in pair_rows:
                        gk_p = pr["set_group_key"]
                        group_bytes[gk_p] = group_bytes.get(gk_p, 0) + vol_sz_by_batch.get(int(pr["batch_id"]), 0)
                    all_groups = sorted(
                        all_groups,
                        key=lambda g: (group_bytes.get(g["set_group_key"], 0), int(g["max_id"] or 0)),
                        reverse=True,
                    )
                else:
                    all_groups = sorted(
                        all_groups,
                        key=lambda g: (
                            vol_sz_by_batch.get(int(g["max_batch_id"]), 0) if g["max_batch_id"] is not None else 0,
                            int(g["max_id"] or 0),
                        ),
                        reverse=True,
                    )
            elif active_seed is not None and all_groups:
                def _shuffle_key(g: Any) -> tuple[str, str]:
                    k = g["set_group_key"] if grouped else f"set:{g['lead_id']}"
                    return (
                        hashlib.sha256(f"{active_seed}:{k}".encode("utf-8")).hexdigest(),
                        str(k),
                    )
                all_groups = sorted(all_groups, key=_shuffle_key)

            total_groups = len(all_groups)
            page_groups = all_groups[offset : offset + limit]
            if not page_groups:
                empty_res: dict[str, Any] = {"total": total_groups, "grouped": bool(grouped), "items": []}
                if active_seed is not None:
                    empty_res["seed"] = active_seed
                return empty_res

            if grouped:
                group_keys = [g["set_group_key"] for g in page_groups]
                placeholders = ",".join("?" for _ in group_keys)
                filter_sql = f"s.set_group_key IN ({placeholders})"
                filter_params: list[Any] = group_keys
            else:
                lead_ids = [int(g["lead_id"]) for g in page_groups]
                placeholders = ",".join("?" for _ in lead_ids)
                filter_sql = f"s.id IN ({placeholders})"
                filter_params = lead_ids

            sets_rows = conn.execute(
                f"""
                SELECT s.*, b.batch_num, b.batch_code,
                       LTRIM(COALESCE(
                           NULLIF(s.source_channel_username, ''),
                           NULLIF(td.username, ''),
                           NULLIF(tc.username, ''),
                           ''
                       ), '@') AS resolved_channel_username,
                       COALESCE(
                           NULLIF(tc.title, ''),
                           NULLIF(td.title, ''),
                           ''
                       ) AS resolved_channel_title
                FROM {_BROWSER_SETS_SQL} s
                LEFT JOIN batches b ON b.id = s.batch_id
                LEFT JOIN telegram_dialogs td ON td.channel_id = s.source_channel_id
                LEFT JOIN telegram_channels tc ON tc.channel_id = s.source_channel_id
                WHERE {filter_sql}
                ORDER BY s.post_date ASC, s.first_msg_id ASC, s.id ASC
                """,
                filter_params,
            ).fetchall()

            batch_ids = sorted({r["batch_id"] for r in sets_rows if r["batch_id"] is not None})
            volumes_by_batch: dict[int, list[dict[str, Any]]] = {}
            if batch_ids:
                b_placeholders = ",".join("?" for _ in batch_ids)
                vol_rows = conn.execute(
                    f"""
                    SELECT * FROM archive_volumes
                    WHERE batch_id IN ({b_placeholders})
                    ORDER BY batch_id ASC, volume_index ASC
                    """,
                    batch_ids,
                ).fetchall()
                for vr in vol_rows:
                    volumes_by_batch.setdefault(vr["batch_id"], []).append(dict(vr))

            set_ids = sorted({int(sr["id"]) for sr in sets_rows})
            thumbs_by_set: dict[int, list[dict[str, Any]]] = {}
            if set_ids:
                for off in range(0, len(set_ids), 500):
                    chunk_ids = set_ids[off : off + 500]
                    t_ph = ",".join("?" for _ in chunk_ids)
                    t_rows = conn.execute(
                        f"""
                        SELECT id, set_id, seq_index, relpath, media_type,
                               source_msg_id, filename, size_bytes, created_at
                        FROM archive_set_thumbs
                        WHERE set_id IN ({t_ph})
                        ORDER BY set_id ASC, seq_index ASC, id ASC
                        """,
                        chunk_ids,
                    ).fetchall()
                    for tr in t_rows:
                        thumbs_by_set.setdefault(int(tr["set_id"]), []).append(dict(tr))

            sets_by_group: dict[str, list[dict[str, Any]]] = {}
            for sr in sets_rows:
                part = dict(sr)
                part["is_favorite"] = bool(part.get("is_favorite", 0))
                eff_uname = str(part.pop("resolved_channel_username", "") or "").strip().lstrip("@")
                eff_title = str(part.pop("resolved_channel_title", "") or "").strip()
                if eff_uname and not part.get("source_channel_username"):
                    part["source_channel_username"] = eff_uname
                if not eff_title:
                    if eff_uname:
                        eff_title = f"@{eff_uname}"
                    elif int(part.get("source_channel_id") or 0) != 0:
                        eff_title = f"Channel {part['source_channel_id']}"
                part["source_channel_title"] = eff_title
                p_msg_id = int(part.get("first_msg_id") or part.get("last_msg_id") or 0)
                p_web, p_app = build_source_post_links(
                    part.get("source_site"),
                    part.get("source_channel_id"),
                    p_msg_id,
                    part.get("source_channel_username"),
                )
                if part.get("is_comment") and part.get("parent_msg_id") and "?comment=" in (part.get("source_url") or ""):
                    parent_web, parent_app = build_source_post_links(
                        "telegram", part["source_channel_id"], part["parent_msg_id"], part["source_channel_username"]
                    )
                    if parent_web and parent_app:
                        p_web = f"{parent_web}?comment={p_msg_id}"
                        p_app = f"{parent_app}&comment={p_msg_id}"
                part["source_post_url"] = p_web
                part["source_post_app_url"] = p_app

                child_rows = thumbs_by_set.get(int(part["id"]), [])
                part_slides: list[dict[str, Any]] = []
                if child_rows:
                    for t in child_rows:
                        s_msg = t.get("source_msg_id")
                        fname = str(t.get("filename") or "").strip()
                        mtype = str(t.get("media_type") or "image").strip().lower()
                        if mtype not in {"image", "video"}:
                            mtype = "image"
                        if part.get("source_site") == "telegram" and s_msg:
                            lbl = f"msg {int(s_msg)}"
                            if fname:
                                lbl = f"{lbl} · {fname}"
                            if not part.get("is_comment"):
                                s_post_url = (
                                    build_source_post_links(
                                        "telegram",
                                        part.get("source_channel_id"),
                                        int(s_msg),
                                        part.get("source_channel_username"),
                                    )[0]
                                    or p_web
                                )
                            else:
                                s_post_url = p_web
                        else:
                            lbl = fname or (part.get("folder_name") or f"item {t['seq_index']}")
                            s_post_url = p_web

                        p_bnum = int(part["batch_num"]) if part.get("batch_num") is not None else None
                        p_bid = int(part["batch_id"]) if part.get("batch_id") is not None else None
                        part_slides.append(
                            {
                                "thumb_id": int(t["id"]),
                                "set_id": int(part["id"]),
                                "batch_id": p_bid,
                                "batch_num": p_bnum,
                                "batch_label": f"Batch #{p_bnum:04d}" if p_bnum is not None else "",
                                "seq_index": int(t["seq_index"]),
                                "url": f"/api/thumbs/{t['id']}",
                                "media_type": mtype,
                                "source_msg_id": int(s_msg) if s_msg is not None else None,
                                "filename": fname,
                                "label": lbl,
                                "source_post_url": s_post_url,
                            }
                        )
                    part["thumbs"] = part_slides
                    part["thumb_url"] = part_slides[0]["url"]
                else:
                    part["thumbs"] = []
                    part["thumb_url"] = (
                        f"/api/sets/{part['id']}/thumb"
                        if str(part.get("thumb_relpath") or "").strip()
                        else None
                    )
                bucket_key = part["set_group_key"] if grouped else f"set:{int(part['id'])}"
                sets_by_group.setdefault(bucket_key, []).append(part)

            items: list[dict[str, Any]] = []
            for grp in page_groups:
                gk = grp["set_group_key"]
                bucket_key = gk if grouped else f"set:{int(grp['lead_id'])}"
                parts = sets_by_group.get(bucket_key, [])
                if not parts:
                    continue

                creator_name = next((p["creator_name"] for p in parts if p["creator_name"]), "")
                refcode_code = next((p["refcode_code"] for p in parts if p["refcode_code"]), "")
                catalog_caption = next((p["catalog_caption"] for p in parts if p["catalog_caption"]), "")
                all_tags = next((p["all_tags"] for p in parts if p["all_tags"]), "")
                caption = next((p["caption"] for p in parts if p["caption"]), "")

                seen_vols: set[str] = set()
                volumes: list[dict[str, Any]] = []
                batch_nums: list[int] = []
                seen_batches: set[int] = set()
                for p in parts:
                    bid = p["batch_id"]
                    bnum = p["batch_num"]
                    if bnum is not None and bnum not in seen_batches:
                        seen_batches.add(bnum)
                        batch_nums.append(bnum)
                    if bid is not None:
                        for v in volumes_by_batch.get(bid, []):
                            if v["volume_name"] not in seen_vols:
                                seen_vols.add(v["volume_name"])
                                volumes.append(v)

                primary_part = next(
                    (p for p in parts if not p.get("is_comment") and p.get("source_post_url")),
                    None,
                ) or next((p for p in parts if p.get("source_post_url")), None)
                source_url = next((p["source_url"] for p in parts if p.get("source_url")), "") or None
                part_thumbs: list[dict[str, Any]] = []
                for i, p in enumerate(parts):
                    if p.get("thumbs"):
                        part_thumbs.extend(p["thumbs"])
                    elif p.get("thumb_url"):
                        p_bnum = int(p["batch_num"]) if p.get("batch_num") is not None else None
                        p_bid = int(p["batch_id"]) if p.get("batch_id") is not None else None
                        part_thumbs.append(
                            {
                                "set_id": p["id"],
                                "batch_id": p_bid,
                                "batch_num": p_bnum,
                                "batch_label": f"Batch #{p_bnum:04d}" if p_bnum is not None else "",
                                "url": p["thumb_url"],
                                "media_type": None,
                                "label": (
                                    f"msg {p['first_msg_id']}"
                                    if (p.get("source_site") == "telegram" and (p.get("first_msg_id") or 0) > 0)
                                    else (p.get("folder_name") or f"part {i + 1}")
                                ),
                                "source_post_url": p.get("source_post_url"),
                            }
                        )

                total_size_bytes = sum(int(v.get("size_bytes") or 0) for v in volumes)
                media_types = sorted(
                    {
                        str(t["media_type"])
                        for t in part_thumbs
                        if t.get("media_type") in {"image", "video"}
                    }
                )

                items.append(
                    {
                        "set_group_key": gk,
                        "card_key": bucket_key,
                        "creator_name": creator_name,
                        "all_tags": all_tags,
                        "refcode_code": refcode_code,
                        "caption": caption,
                        "catalog_caption": catalog_caption,
                        "source_site": parts[0]["source_site"],
                        "source_channel_id": primary_part["source_channel_id"] if primary_part else (parts[0]["source_channel_id"] if parts else 0),
                        "source_channel_username": primary_part.get("source_channel_username", "") if primary_part else "",
                        "source_channel_title": (primary_part or parts[0]).get("source_channel_title", "") if parts else "",
                        "source_url": source_url,
                        "source_post_url": primary_part["source_post_url"] if primary_part else None,
                        "source_post_app_url": primary_part["source_post_app_url"] if primary_part else None,
                        "thumb_url": part_thumbs[0]["url"] if part_thumbs else None,
                        "thumbs": part_thumbs,
                        "earliest_date": grp["earliest_date"],
                        "latest_date": grp["latest_date"],
                        "total_files": sum(p["file_count"] for p in parts),
                        "total_size_bytes": total_size_bytes,
                        "media_types": media_types,
                        "is_favorite": bool(grp["is_favorite"]),
                        "favorited_at": grp["favorited_at"],
                        "part_count": len(parts),
                        "batch_nums": sorted(batch_nums),
                        "volumes": volumes,
                        "parts": parts,
                    }
                )

            res: dict[str, Any] = {"total": total_groups, "grouped": bool(grouped), "items": items}
            if active_seed is not None:
                res["seed"] = active_seed
            return res

    @staticmethod
    def _normalize_creator_input(value: str | None) -> str | None:
        if value is None:
            return None
        clean = str(value).strip()
        if not clean:
            return ""
        return clean if clean.startswith("#") else f"#{clean}"

    @staticmethod
    def _normalize_tags_input(value: str | None) -> str | None:
        if value is None:
            return None
        tokens: list[str] = []
        seen: set[str] = set()
        for raw in re.split(r"[\s,]+", str(value).strip()):
            clean = raw.strip()
            if not clean:
                continue
            tag = clean if clean.startswith("#") else f"#{clean}"
            if tag == "#":
                continue
            low = tag.lower()
            if low not in seen:
                seen.add(low)
                tokens.append(tag)
        return " ".join(tokens)

    @classmethod
    def _merge_tags_str(cls, existing: str, additions: str) -> str:
        norm_base = cls._normalize_tags_input(existing) or ""
        norm_add = cls._normalize_tags_input(additions) or ""
        return cls._normalize_tags_input(f"{norm_base} {norm_add}".strip()) or ""

    @staticmethod
    def _resolve_set_group_key_conn(conn: sqlite3.Connection, identifier: int | str) -> str | None:
        if isinstance(identifier, int):
            row = conn.execute(
                "SELECT set_group_key FROM archive_sets WHERE id = ?", (identifier,)
            ).fetchone()
            return str(row["set_group_key"]) if row else None
        raw = str(identifier or "").strip()
        if not raw:
            return None
        row_gk = conn.execute(
            "SELECT set_group_key FROM archive_sets WHERE set_group_key = ? LIMIT 1",
            (raw,),
        ).fetchone()
        if row_gk:
            return str(row_gk["set_group_key"])
        if raw.isdigit():
            row_id = conn.execute(
                "SELECT set_group_key FROM archive_sets WHERE id = ?",
                (int(raw),),
            ).fetchone()
            if row_id:
                return str(row_id["set_group_key"])
        return None

    def resolve_set_group_key(self, identifier: int | str) -> str | None:
        """Resolve either a `set_group_key` string or numeric `archive_sets.id` to `set_group_key`."""
        with self.connect() as conn:
            return self._resolve_set_group_key_conn(conn, identifier)

    @staticmethod
    def _apply_group_updates_conn(
        conn: sqlite3.Connection,
        group_key: str,
        *,
        is_favorite: bool | None = None,
        creator_name: str | None = None,
        caption: str | None = None,
        all_tags: str | None = None,
        add_tags: str | None = None,
        now: str | None = None,
    ) -> dict[str, Any] | None:
        rows = conn.execute(
            """
            SELECT id, source_site, folder_name, caption, creator_name,
                   all_tags, catalog_caption, refcode_code, is_favorite, favorited_at
            FROM archive_sets
            WHERE set_group_key = ?
            ORDER BY id ASC
            """,
            (group_key,),
        ).fetchall()
        if not rows:
            return None

        ts = now or utc_now_iso()
        alias_map = Database._load_creator_alias_map_conn(conn)
        norm_creator_tag = Database._normalize_creator_input(creator_name)
        if norm_creator_tag:
            norm_creator_tag = resolve_alias_in_map(norm_creator_tag, alias_map)
        norm_tags = Database._normalize_tags_input(all_tags)
        if norm_tags and alias_map:
            norm_tags = rewrite_tags_with_aliases(norm_tags, alias_map)
        norm_add = Database._normalize_tags_input(add_tags)
        if norm_add and alias_map:
            norm_add = rewrite_tags_with_aliases(norm_add, alias_map)

        updated_rows = 0
        final_creator_tag = ""
        final_caption = ""
        final_tags = ""
        was_favorite = any(r["is_favorite"] for r in rows)
        final_fav = was_favorite if is_favorite is None else bool(is_favorite)
        # Preserve undated legacy stars and make repeated requests idempotent.
        favorite_time = None
        if final_fav:
            favorite_time = ts
            if was_favorite:
                favorite_time = max((r["favorited_at"] for r in rows if r["favorited_at"]), default=None)

        for r in rows:
            new_fav = int(final_fav) if is_favorite is not None else r["is_favorite"]
            new_fav_time = favorite_time if is_favorite is not None else r["favorited_at"]
            new_creator_tag = norm_creator_tag if norm_creator_tag is not None else str(r["creator_name"] or "")
            new_caption = str(caption) if caption is not None else str(r["caption"] or "")
            if norm_tags is not None:
                new_tags = norm_tags
            else:
                new_tags = str(r["all_tags"] or "")
            if norm_add:
                new_tags = Database._merge_tags_str(new_tags, norm_add)

            tokens = tokenize_for_fts(
                new_creator_tag,
                new_tags,
                r["folder_name"] or "",
                new_caption,
                r["catalog_caption"] or "",
                r["refcode_code"] or "",
                r["source_site"] or "",
            )
            conn.execute(
                """
                UPDATE archive_sets
                SET is_favorite = ?, favorited_at = ?,
                    creator_name = ?,
                    caption = ?,
                    all_tags = ?,
                    search_tokens = ?,
                    updated_at = ?
                WHERE id = ?
                """,
                (new_fav, new_fav_time, new_creator_tag, new_caption, new_tags, tokens, ts, int(r["id"])),
            )
            updated_rows += 1
            if not final_creator_tag and new_creator_tag:
                final_creator_tag = new_creator_tag
            if not final_caption and new_caption:
                final_caption = new_caption
            if not final_tags and new_tags:
                final_tags = new_tags

        return {
            "set_group_key": group_key,
            "is_favorite": final_fav,
            "favorited_at": favorite_time,
            "creator_name": final_creator_tag if (norm_creator_tag is None or norm_creator_tag != "") else "",
            "caption": final_caption if caption is None else str(caption),
            "all_tags": final_tags if (norm_tags is None or norm_tags != "") else "",
            "updated_rows": updated_rows,
            "updated_at": ts,
        }

    def get_group_summary(self, group_key_or_id: int | str) -> dict[str, Any] | None:
        """Return lightweight grouped metadata summary for `set_group_key` or `set_id`."""
        with self.connect() as conn:
            gk = self._resolve_set_group_key_conn(conn, group_key_or_id)
            if not gk:
                return None
            rows = conn.execute(
                f"""
                SELECT id, creator_name, caption, all_tags, is_favorite, favorited_at, updated_at
                FROM {_BROWSER_SETS_SQL}
                WHERE set_group_key = ?
                ORDER BY id ASC
                """,
                (gk,),
            ).fetchall()
            if not rows:
                return None
            return {
                "set_group_key": gk,
                "is_favorite": any(bool(r["is_favorite"]) for r in rows),
                "favorited_at": max((r["favorited_at"] for r in rows if r["favorited_at"]), default=None),
                "creator_name": next((r["creator_name"] for r in rows if r["creator_name"]), ""),
                "caption": next((r["caption"] for r in rows if r["caption"]), ""),
                "all_tags": next((r["all_tags"] for r in rows if r["all_tags"]), ""),
                "part_count": len(rows),
                "updated_at": max((str(r["updated_at"] or "") for r in rows), default=""),
            }

    def set_group_favorite(
        self, group_key_or_id: int | str, is_favorite: bool
    ) -> dict[str, Any] | None:
        """Toggle favorite status atomically across all rows belonging to a grouped set."""
        with self.connect() as conn:
            conn.execute("BEGIN IMMEDIATE")
            gk = self._resolve_set_group_key_conn(conn, group_key_or_id)
            if not gk:
                return None
            return self._apply_group_updates_conn(conn, gk, is_favorite=bool(is_favorite))

    def update_group_metadata(
        self,
        group_key_or_id: int | str,
        *,
        creator_name: str | None = None,
        caption: str | None = None,
        all_tags: str | None = None,
    ) -> dict[str, Any] | None:
        """Update creator/caption/tags across an entire grouped set and refresh FTS5 tokens."""
        with self.connect() as conn:
            conn.execute("BEGIN IMMEDIATE")
            gk = self._resolve_set_group_key_conn(conn, group_key_or_id)
            if not gk:
                return None
            return self._apply_group_updates_conn(
                conn,
                gk,
                creator_name=creator_name,
                caption=caption,
                all_tags=all_tags,
            )

    def bulk_update_groups(
        self,
        identifiers: list[int | str],
        *,
        is_favorite: bool | None = None,
        creator_name: str | None = None,
        caption: str | None = None,
        all_tags: str | None = None,
        add_tags: str | None = None,
    ) -> dict[str, Any]:
        """Transactionally apply favorite/metadata updates across multiple grouped sets."""
        updated: list[dict[str, Any]] = []
        not_found: list[str] = []
        seen_keys: set[str] = set()
        total_rows = 0

        with self.connect() as conn:
            conn.execute("BEGIN IMMEDIATE")
            now = utc_now_iso()
            for ident in identifiers:
                gk = self._resolve_set_group_key_conn(conn, ident)
                if not gk:
                    not_found.append(str(ident))
                    continue
                if gk in seen_keys:
                    continue
                seen_keys.add(gk)
                res = self._apply_group_updates_conn(
                    conn,
                    gk,
                    is_favorite=is_favorite,
                    creator_name=creator_name,
                    caption=caption,
                    all_tags=all_tags,
                    add_tags=add_tags,
                    now=now,
                )
                if res:
                    updated.append(res)
                    total_rows += int(res["updated_rows"])

        return {
            "updated_groups": len(updated),
            "updated_rows": total_rows,
            "not_found": not_found,
            "items": updated,
        }

    def optimize_db(self) -> dict[str, Any]:
        """Run SQLite query-planner statistics optimization."""
        with self.connect() as conn:
            conn.execute("PRAGMA optimize;")
        return {"optimized": True}

    # ---------- Creator Aliases & AI Cleanup Batches ----------

    @staticmethod
    def _load_creator_alias_map_conn(conn: sqlite3.Connection) -> dict[str, str]:
        rows = conn.execute(
            "SELECT alias_norm, canonical_name FROM creator_aliases"
        ).fetchall()
        out: dict[str, str] = {}
        for r in rows:
            k = str(r["alias_norm"] or "").strip().lower()
            v = format_creator_canonical(r["canonical_name"])
            if k and v:
                out[k] = v
        return out

    def load_creator_alias_map(self) -> dict[str, str]:
        """Return `{normalized_alias_key: '#CanonicalName'}` mapping."""
        with self.connect() as conn:
            return self._load_creator_alias_map_conn(conn)

    def resolve_creator_name(self, raw_name: str | None) -> str:
        """Normalize and map a raw creator string through `creator_aliases`."""
        with self.connect() as conn:
            alias_map = self._load_creator_alias_map_conn(conn)
            return resolve_alias_in_map(raw_name, alias_map)

    @staticmethod
    def resolve_creator_name_conn(
        conn: sqlite3.Connection,
        raw_name: str | None,
        alias_map: dict[str, str] | None = None,
    ) -> str:
        amap = alias_map if alias_map is not None else Database._load_creator_alias_map_conn(conn)
        return resolve_alias_in_map(raw_name, amap)

    def list_creator_aliases(self) -> list[dict[str, Any]]:
        with self.connect() as conn:
            rows = conn.execute(
                """
                SELECT id, alias, alias_norm, canonical_name, created_at, updated_at
                FROM creator_aliases
                ORDER BY canonical_name COLLATE NOCASE ASC, alias_norm ASC
                """
            ).fetchall()
            return [dict(r) for r in rows]

    def upsert_creator_alias(self, alias: str, canonical_name: str) -> dict[str, Any]:
        """Insert or update a normalized `alias -> canonical_name` mapping."""
        alias_key = normalize_creator_key(alias)
        canon_fmt = format_creator_canonical(canonical_name)
        canon_key = normalize_creator_key(canon_fmt)
        if not alias_key:
            raise ValueError("Alias cannot be empty or generic 'Uncategorized'.")
        if not canon_key or not canon_fmt:
            raise ValueError("Canonical creator name cannot be empty.")
        if alias_key == canon_key:
            raise ValueError("Alias and canonical creator name normalize to the same key.")

        alias_disp = format_creator_canonical(alias) or alias.strip()
        now = utc_now_iso()
        with self.connect() as conn:
            conn.execute(
                """
                INSERT INTO creator_aliases(alias, alias_norm, canonical_name, created_at, updated_at)
                VALUES (?, ?, ?, ?, ?)
                ON CONFLICT(alias_norm) DO UPDATE SET
                    alias = excluded.alias,
                    canonical_name = excluded.canonical_name,
                    updated_at = excluded.updated_at
                """,
                (alias_disp, alias_key, canon_fmt, now, now),
            )
            row = conn.execute(
                "SELECT * FROM creator_aliases WHERE alias_norm = ?", (alias_key,)
            ).fetchone()
            return dict(row) if row else {}

    def delete_creator_alias(self, identifier: int | str) -> bool:
        with self.connect() as conn:
            if isinstance(identifier, int) or str(identifier).strip().isdigit():
                cur = conn.execute(
                    "DELETE FROM creator_aliases WHERE id = ?", (int(identifier),)
                )
            else:
                norm = normalize_creator_key(str(identifier))
                cur = conn.execute(
                    "DELETE FROM creator_aliases WHERE alias_norm = ?", (norm,)
                )
            return cur.rowcount > 0

    def apply_aliases_to_existing_archive(self, *, dry_run: bool = False) -> dict[str, Any]:
        """Grouping-safe sweep normalizing `creator_name` and `#tags` via `creator_aliases`."""
        now = utc_now_iso()
        with self.connect() as conn:
            alias_map = self._load_creator_alias_map_conn(conn)
            if not alias_map:
                return {
                    "dry_run": bool(dry_run),
                    "total_aliases": 0,
                    "scanned_groups": 0,
                    "updated_groups": 0,
                    "updated_rows": 0,
                    "samples": [],
                }
            if not dry_run:
                conn.execute("BEGIN IMMEDIATE")
            rows = conn.execute(
                """
                SELECT id, source_site, folder_name, caption, creator_name,
                       all_tags, catalog_caption, refcode_code, set_group_key
                FROM archive_sets
                ORDER BY set_group_key ASC, id ASC
                """
            ).fetchall()

            groups: dict[str, list[sqlite3.Row]] = {}
            for r in rows:
                gk = str(r["set_group_key"] or f"row:{r['id']}")
                groups.setdefault(gk, []).append(r)

            updated_groups = 0
            updated_rows = 0
            samples: list[dict[str, Any]] = []

            for gk, g_rows in groups.items():
                # Resolve group-wide canonical creator cleanly across all parts
                resolved_creator_tag_candidates = [
                    resolve_alias_in_map(r["creator_name"], alias_map)
                    for r in g_rows
                    if str(r["creator_name"] or "").strip()
                ]
                target_group_creator_tag = next((c for c in resolved_creator_tag_candidates if c), "")

                row_updates: list[tuple[int, str, str, str, str]] = []
                any_change = False
                for r in g_rows:
                    old_creator_tag = str(r["creator_name"] or "")
                    old_tags = str(r["all_tags"] or "")
                    new_creator_tag = (
                        target_group_creator_tag
                        if target_group_creator_tag
                        else resolve_alias_in_map(old_creator_tag, alias_map)
                    )
                    had_alias_in_creator_tag = (
                        normalize_creator_key(old_creator_tag) in alias_map
                        or (bool(target_group_creator_tag) and new_creator_tag != old_creator_tag)
                    )
                    new_tags = rewrite_tags_with_aliases(
                        old_tags,
                        alias_map,
                        canonical_creator=new_creator_tag if had_alias_in_creator_tag else "",
                    )
                    if new_creator_tag != old_creator_tag or new_tags != old_tags:
                        any_change = True
                    row_updates.append((int(r["id"]), old_creator_tag, new_creator_tag, old_tags, new_tags))

                if not any_change:
                    continue

                updated_groups += 1
                if len(samples) < 30:
                    first = row_updates[0]
                    samples.append(
                        {
                            "set_group_key": gk,
                            "old_creator": first[1] or "Uncategorized",
                            "new_creator": first[2] or "Uncategorized",
                            "old_tags": first[3],
                            "new_tags": first[4],
                            "part_count": len(g_rows),
                        }
                    )

                for sid, _oc, nc, _ot, nt in row_updates:
                    r_match = next(x for x in g_rows if int(x["id"]) == sid)
                    if nc == str(r_match["creator_name"] or "") and nt == str(r_match["all_tags"] or ""):
                        continue
                    updated_rows += 1
                    if not dry_run:
                        tokens = tokenize_for_fts(
                            nc,
                            nt,
                            r_match["folder_name"] or "",
                            r_match["caption"] or "",
                            r_match["catalog_caption"] or "",
                            r_match["refcode_code"] or "",
                            r_match["source_site"] or "",
                        )
                        conn.execute(
                            """
                            UPDATE archive_sets
                            SET creator_name = ?,
                                all_tags = ?,
                                search_tokens = ?,
                                updated_at = ?
                            WHERE id = ?
                            """,
                            (nc, nt, tokens, now, sid),
                        )

            return {
                "dry_run": bool(dry_run),
                "total_aliases": len(alias_map),
                "scanned_groups": len(groups),
                "updated_groups": updated_groups,
                "updated_rows": updated_rows,
                "samples": samples,
            }

    def list_canonical_creators_for_ai(self, *, limit: int = 120) -> list[str]:
        """Return clean canonical creator names for prompt consistency (excluding generic noise)."""
        with self.connect() as conn:
            alias_map = self._load_creator_alias_map_conn(conn)
            rows = conn.execute(
                """
                SELECT creator_name, COUNT(DISTINCT set_group_key) AS cnt
                FROM archive_sets
                WHERE TRIM(COALESCE(creator_name, '')) != ''
                GROUP BY creator_name
                ORDER BY cnt DESC, creator_name ASC
                LIMIT ?
                """,
                (max(40, limit * 2),),
            ).fetchall()
            seen: set[str] = set()
            names: list[str] = []
            # Prioritize explicit alias canonical targets first, then highest-count archive names
            for c_target in alias_map.values():
                fmt = format_creator_canonical(c_target)
                key = normalize_creator_key(fmt)
                if fmt and key and key not in GENERIC_CATEGORY_TAGS_LOWER and key not in seen:
                    seen.add(key)
                    names.append(fmt)
            for r in rows:
                fmt = resolve_alias_in_map(r["creator_name"], alias_map)
                key = normalize_creator_key(fmt)
                if (
                    fmt
                    and key
                    and key not in GENERIC_CATEGORY_TAGS_LOWER
                    and key not in {x.lower() for x in IGNORED_CREATOR_TAGS}
                    and not key.isdigit()
                    and key not in seen
                ):
                    seen.add(key)
                    names.append(fmt)
                if len(names) >= limit:
                    break
            return names[:limit]

    def list_uncategorized_groups(
        self,
        *,
        source_site: str = "",
        source_channel_id: int | None = None,
        set_group_keys: list[str] | None = None,
        uncategorized_only: bool = True,
        limit: int | None = None,
    ) -> list[dict[str, Any]]:
        """Fetch compact text-only metadata for Uncategorized (or selected) grouped sets."""
        where_parts = ["1=1"]
        params: list[Any] = []
        if source_site.strip():
            where_parts.append("s.source_site = ?")
            params.append(source_site.strip())
        if source_channel_id is not None:
            where_parts.append("s.source_channel_id = ?")
            params.append(int(source_channel_id))
        clean_keys = [str(k).strip() for k in (set_group_keys or []) if str(k).strip()]
        if clean_keys:
            ph = ",".join("?" for _ in clean_keys)
            where_parts.append(f"s.set_group_key IN ({ph})")
            params.extend(clean_keys)

        having_sql = ""
        if uncategorized_only:
            having_sql = """
                HAVING MAX(
                    CASE WHEN TRIM(COALESCE(s.creator_name, '')) != ''
                          AND LOWER(TRIM(LTRIM(s.creator_name, '#'))) != 'uncategorized'
                         THEN 1 ELSE 0 END
                ) = 0
            """

        with self.connect() as conn:
            grp_rows = conn.execute(
                f"""
                SELECT s.set_group_key,
                       MIN(s.id) AS lead_id,
                       MAX(s.id) AS max_id,
                       COUNT(*) AS part_count,
                       SUM(s.file_count) AS total_files,
                       MAX(s.source_site) AS source_site,
                       MAX(s.source_channel_id) AS source_channel_id,
                       MAX(REPLACE(s.created_at, 'T', ' ')) AS latest_created_at
                FROM {_BROWSER_SETS_SQL} s
                WHERE {' AND '.join(where_parts)}
                GROUP BY s.set_group_key
                {having_sql}
                ORDER BY latest_created_at DESC, max_id DESC
                """,
                params,
            ).fetchall()
            if limit and limit > 0:
                grp_rows = grp_rows[:limit]
            if not grp_rows:
                return []

            gkeys = [str(r["set_group_key"]) for r in grp_rows]
            part_rows: list[sqlite3.Row] = []
            for off in range(0, len(gkeys), 400):
                chunk = gkeys[off : off + 400]
                ph = ",".join("?" for _ in chunk)
                part_rows.extend(
                    conn.execute(
                        f"""
                        SELECT s.id, s.set_group_key, s.source_site, s.source_channel_id,
                               s.folder_name, s.caption, s.catalog_caption, s.all_tags,
                               s.creator_name, s.refcode_code, s.is_comment, s.parent_msg_id,
                               COALESCE(NULLIF(tc.title, ''), NULLIF(td.title, ''), '') AS channel_title
                        FROM {_BROWSER_SETS_SQL} s
                        LEFT JOIN telegram_channels tc ON tc.channel_id = s.source_channel_id
                        LEFT JOIN telegram_dialogs td ON td.channel_id = s.source_channel_id
                        WHERE s.set_group_key IN ({ph})
                        ORDER BY s.id ASC
                        """,
                        chunk,
                    ).fetchall()
                )

            all_sids = sorted({int(pr["id"]) for pr in part_rows})
            sample_files_by_set: dict[int, list[str]] = {}
            for off in range(0, len(all_sids), 400):
                chunk_ids = all_sids[off : off + 400]
                ph = ",".join("?" for _ in chunk_ids)
                t_rows = conn.execute(
                    f"""
                    SELECT set_id, filename
                    FROM archive_set_thumbs
                    WHERE set_id IN ({ph}) AND filename != ''
                    ORDER BY set_id ASC, seq_index ASC
                    """,
                    chunk_ids,
                ).fetchall()
                for tr in t_rows:
                    lst = sample_files_by_set.setdefault(int(tr["set_id"]), [])
                    if len(lst) < 4 and tr["filename"] not in lst:
                        lst.append(str(tr["filename"]))

            parts_by_gk: dict[str, list[sqlite3.Row]] = {}
            for pr in part_rows:
                parts_by_gk.setdefault(str(pr["set_group_key"]), []).append(pr)

            out: list[dict[str, Any]] = []
            for gr in grp_rows:
                gk = str(gr["set_group_key"])
                plist = parts_by_gk.get(gk, [])
                captions: list[str] = []
                seen_caps: set[str] = set()
                tags_set: list[str] = []
                seen_tags: set[str] = set()
                sample_files: list[str] = []
                seen_files: set[str] = set()
                folder_name = ""
                ch_title = ""
                for pr in plist:
                    if not folder_name and pr["folder_name"]:
                        folder_name = str(pr["folder_name"])
                    if not ch_title and pr["channel_title"]:
                        ch_title = str(pr["channel_title"])
                    for raw_c in (pr["catalog_caption"], pr["caption"]):
                        txt = str(raw_c or "").strip()
                        if txt and txt not in seen_caps and len(captions) < 3:
                            seen_caps.add(txt)
                            captions.append(txt[:280])
                    for tg in str(pr["all_tags"] or "").split():
                        tl = tg.lower()
                        if tl not in seen_tags:
                            seen_tags.add(tl)
                            tags_set.append(tg)
                    for fn in sample_files_by_set.get(int(pr["id"]), []):
                        if fn not in seen_files and len(sample_files) < 4:
                            seen_files.add(fn)
                            sample_files.append(fn[:100])

                combined_cap = " | ".join(captions)[:500]
                out.append(
                    {
                        "set_group_key": gk,
                        "lead_id": int(gr["lead_id"]),
                        "part_count": int(gr["part_count"] or 1),
                        "total_files": int(gr["total_files"] or 0),
                        "source_site": str(gr["source_site"] or ""),
                        "source_channel_id": int(gr["source_channel_id"] or 0),
                        "channel_title": ch_title,
                        "folder_name": folder_name,
                        "caption": combined_cap,
                        "all_tags": " ".join(tags_set),
                        "creator_name": next((str(p["creator_name"] or "") for p in plist if p["creator_name"]), ""),
                        "sample_filenames": sample_files,
                    }
                )
            return out

    def get_archived_captions_for_channel(self, channel_id: int, *, limit: int = 30) -> list[dict[str, Any]]:
        """Sample recent non-empty captions + reply context from `archive_sets` for a Telegram channel."""
        with self.connect() as conn:
            rows = conn.execute(
                """
                SELECT id, first_msg_id, last_msg_id, is_comment, parent_msg_id,
                       caption, catalog_caption, creator_name, all_tags
                FROM archive_sets
                WHERE source_site = 'telegram'
                  AND source_channel_id = ?
                  AND (TRIM(caption) != '' OR TRIM(catalog_caption) != '')
                ORDER BY first_msg_id DESC, id DESC
                LIMIT ?
                """,
                (int(channel_id), max(1, min(100, int(limit)))),
            ).fetchall()
            out: list[dict[str, Any]] = []
            for r in rows:
                txt = str(r["caption"] or r["catalog_caption"] or "").strip()
                if not txt:
                    continue
                out.append(
                    {
                        "msg_id": int(r["first_msg_id"] or r["id"]),
                        "is_comment": bool(r["is_comment"]),
                        "parent_msg_id": r["parent_msg_id"],
                        "text": txt[:600],
                        "existing_creator": str(r["creator_name"] or ""),
                        "existing_tags": str(r["all_tags"] or ""),
                    }
                )
            return out

    def commit_ai_cleanup_batch(
        self,
        approved_items: list[dict[str, Any]],
        *,
        provider: str = "",
        model: str = "",
        input_tokens: int = 0,
        output_tokens: int = 0,
        estimated_cost_usd: float = 0.0,
    ) -> dict[str, Any]:
        """Transactionally commit approved AI organizer edits per grouped set and record an undo snapshot."""
        now = utc_now_iso()
        updated_groups = 0
        updated_rows = 0
        snapshots: list[dict[str, Any]] = []

        with self.connect() as conn:
            conn.execute("BEGIN IMMEDIATE")
            alias_map = self._load_creator_alias_map_conn(conn)
            for item in approved_items:
                gk = self._resolve_set_group_key_conn(conn, item.get("set_group_key", ""))
                if not gk:
                    continue
                rows = conn.execute(
                    """
                    SELECT id, source_site, folder_name, caption, creator_name,
                           all_tags, catalog_caption, refcode_code, updated_at
                    FROM archive_sets
                    WHERE set_group_key = ?
                    ORDER BY id ASC
                    """,
                    (gk,),
                ).fetchall()
                if not rows:
                    continue

                raw_creator_tag = item.get("creator")
                raw_char = str(item.get("character") or "").strip().lstrip("#")
                raw_tags = item.get("tags")
                add_tags = item.get("add_tags")
                if isinstance(raw_tags, list):
                    raw_tags_str = " ".join(str(x).strip() for x in raw_tags if str(x).strip())
                else:
                    raw_tags_str = str(raw_tags or "")
                if raw_char:
                    raw_tags_str = f"{raw_tags_str} #{raw_char}".strip()
                if isinstance(add_tags, list):
                    add_tags_str = " ".join(str(x).strip() for x in add_tags if str(x).strip())
                else:
                    add_tags_str = str(add_tags or "")

                target_creator_tag = (
                    resolve_alias_in_map(str(raw_creator_tag), alias_map)
                    if raw_creator_tag is not None and str(raw_creator_tag).strip()
                    else ("" if raw_creator_tag == "" else None)
                )

                group_changed = False
                for r in rows:
                    old_creator_tag = str(r["creator_name"] or "")
                    old_tags = str(r["all_tags"] or "")
                    old_cap = str(r["caption"] or "")
                    new_creator_tag = target_creator_tag if target_creator_tag is not None else old_creator_tag

                    base_tags = old_tags
                    if raw_tags_str:
                        base_tags = self._merge_tags_str(base_tags, raw_tags_str)
                    if add_tags_str:
                        base_tags = self._merge_tags_str(base_tags, add_tags_str)
                    if new_creator_tag and " " not in new_creator_tag:
                        base_tags = self._merge_tags_str(base_tags, new_creator_tag)
                    if alias_map and base_tags:
                        base_tags = rewrite_tags_with_aliases(base_tags, alias_map)

                    if new_creator_tag == old_creator_tag and base_tags == old_tags:
                        continue

                    snapshots.append(
                        {
                            "id": int(r["id"]),
                            "set_group_key": gk,
                            "creator_name": old_creator_tag,
                            "all_tags": old_tags,
                            "caption": old_cap,
                            "updated_at": str(r["updated_at"] or ""),
                        }
                    )
                    tokens = tokenize_for_fts(
                        new_creator_tag,
                        base_tags,
                        r["folder_name"] or "",
                        old_cap,
                        r["catalog_caption"] or "",
                        r["refcode_code"] or "",
                        r["source_site"] or "",
                    )
                    conn.execute(
                        """
                        UPDATE archive_sets
                        SET creator_name = ?,
                            all_tags = ?,
                            search_tokens = ?,
                            updated_at = ?
                        WHERE id = ?
                        """,
                        (new_creator_tag, base_tags, tokens, now, int(r["id"])),
                    )
                    updated_rows += 1
                    group_changed = True
                if group_changed:
                    updated_groups += 1

            batch_id = None
            if snapshots:
                cur = conn.execute(
                    """
                    INSERT INTO ai_cleanup_batches(
                        provider, model, approved_count, updated_rows,
                        input_tokens, output_tokens, estimated_cost_usd,
                        snapshot_json, reverted_at, created_at
                    ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, NULL, ?)
                    """,
                    (
                        provider,
                        model,
                        updated_groups,
                        updated_rows,
                        int(input_tokens),
                        int(output_tokens),
                        float(estimated_cost_usd),
                        json.dumps(snapshots, ensure_ascii=False),
                        now,
                    ),
                )
                batch_id = int(cur.lastrowid)

        return {
            "batch_id": batch_id,
            "updated_groups": updated_groups,
            "updated_rows": updated_rows,
            "created_at": now,
        }

    def list_ai_cleanup_batches(self, *, limit: int = 10) -> list[dict[str, Any]]:
        with self.connect() as conn:
            rows = conn.execute(
                """
                SELECT id, provider, model, approved_count, updated_rows,
                       input_tokens, output_tokens, estimated_cost_usd,
                       reverted_at, created_at
                FROM ai_cleanup_batches
                ORDER BY id DESC
                LIMIT ?
                """,
                (max(1, min(50, int(limit))),),
            ).fetchall()
            return [dict(r) for r in rows]

    def revert_ai_cleanup_batch(self, batch_id: int | None = None) -> dict[str, Any] | None:
        """Roll back an AI cleanup batch (or the latest un-reverted batch) cleanly."""
        now = utc_now_iso()
        with self.connect() as conn:
            conn.execute("BEGIN IMMEDIATE")
            if batch_id is not None:
                row = conn.execute(
                    "SELECT * FROM ai_cleanup_batches WHERE id = ?", (int(batch_id),)
                ).fetchone()
            else:
                row = conn.execute(
                    "SELECT * FROM ai_cleanup_batches WHERE reverted_at IS NULL ORDER BY id DESC LIMIT 1"
                ).fetchone()
            if not row:
                return None
            if row["reverted_at"]:
                raise ValueError(f"AI cleanup batch #{row['id']} was already reverted.")
            snapshot = json.loads(row["snapshot_json"] or "[]")
            restored = 0
            for entry in snapshot:
                sid = int(entry["id"])
                cur_row = conn.execute(
                    """
                    SELECT source_site, folder_name, catalog_caption, refcode_code
                    FROM archive_sets WHERE id = ?
                    """,
                    (sid,),
                ).fetchone()
                if not cur_row:
                    continue
                old_creator_tag = str(entry.get("creator_name") or "")
                old_tags = str(entry.get("all_tags") or "")
                old_cap = str(entry.get("caption") or "")
                old_upd = str(entry.get("updated_at") or "")
                tokens = tokenize_for_fts(
                    old_creator_tag,
                    old_tags,
                    cur_row["folder_name"] or "",
                    old_cap,
                    cur_row["catalog_caption"] or "",
                    cur_row["refcode_code"] or "",
                    cur_row["source_site"] or "",
                )
                conn.execute(
                    """
                    UPDATE archive_sets
                    SET creator_name = ?,
                        all_tags = ?,
                        caption = ?,
                        search_tokens = ?,
                        updated_at = ?
                    WHERE id = ?
                    """,
                    (old_creator_tag, old_tags, old_cap, tokens, old_upd, sid),
                )
                restored += 1
            conn.execute(
                "UPDATE ai_cleanup_batches SET reverted_at = ? WHERE id = ?",
                (now, int(row["id"])),
            )
            return {
                "reverted_batch_id": int(row["id"]),
                "restored_rows": restored,
                "reverted_at": now,
            }

    def get_archive_set(self, set_id: int) -> dict[str, Any] | None:
        with self.connect() as conn:
            row = conn.execute("SELECT * FROM archive_sets WHERE id = ?", (set_id,)).fetchone()
            return dict(row) if row else None

    def get_thumb_by_id(self, thumb_id: int) -> dict[str, Any] | None:
        with self.connect() as conn:
            row = conn.execute("SELECT * FROM archive_set_thumbs WHERE id = ?", (thumb_id,)).fetchone()
            return dict(row) if row else None

    def list_set_thumbs(self, set_id: int) -> list[dict[str, Any]]:
        with self.connect() as conn:
            rows = conn.execute(
                "SELECT * FROM archive_set_thumbs WHERE set_id = ? ORDER BY seq_index ASC, id ASC",
                (set_id,),
            ).fetchall()
            return [dict(r) for r in rows]

    def get_set_thumb_resume_state(self, set_id: int) -> tuple[set[int], int, str]:
        with self.connect() as conn:
            rows = conn.execute(
                "SELECT seq_index, source_msg_id, relpath FROM archive_set_thumbs WHERE set_id = ? ORDER BY seq_index ASC, id ASC",
                (set_id,),
            ).fetchall()
            saved_msg_ids = {
                int(r["source_msg_id"]) for r in rows if r["source_msg_id"] is not None
            }
            max_seq = max((int(r["seq_index"] or 0) for r in rows), default=0)
            first_rel = str(rows[0]["relpath"] or "") if rows else ""
            return saved_msg_ids, max_seq, first_rel

    def add_set_thumb(
        self,
        *,
        set_id: int,
        seq_index: int,
        relpath: str,
        media_type: str = "image",
        source_msg_id: int | None = None,
        filename: str = "",
        size_bytes: int = 0,
        created_at: str | None = None,
        set_legacy_thumb_if_needed: bool = True,
    ) -> int:
        now = created_at or utc_now_iso()
        with self.connect() as conn:
            if source_msg_id is not None:
                cur = conn.execute(
                    """
                    INSERT INTO archive_set_thumbs(
                        set_id, seq_index, relpath, media_type, source_msg_id,
                        filename, size_bytes, created_at
                    ) VALUES (?, ?, ?, ?, ?, ?, ?, ?)
                    ON CONFLICT(set_id, source_msg_id) WHERE source_msg_id IS NOT NULL DO UPDATE SET
                        relpath = excluded.relpath,
                        media_type = excluded.media_type,
                        filename = excluded.filename,
                        size_bytes = excluded.size_bytes
                    """,
                    (set_id, seq_index, relpath, media_type, source_msg_id, filename, size_bytes, now),
                )
            else:
                cur = conn.execute(
                    """
                    INSERT INTO archive_set_thumbs(
                        set_id, seq_index, relpath, media_type, source_msg_id,
                        filename, size_bytes, created_at
                    ) VALUES (?, ?, ?, ?, NULL, ?, ?, ?)
                    """,
                    (set_id, seq_index, relpath, media_type, filename, size_bytes, now),
                )
            thumb_id = int(cur.lastrowid)
            if thumb_id == 0 and source_msg_id is not None:
                row = conn.execute(
                    "SELECT id FROM archive_set_thumbs WHERE set_id = ? AND source_msg_id = ?",
                    (set_id, source_msg_id),
                ).fetchone()
                thumb_id = int(row["id"]) if row else 0
            if set_legacy_thumb_if_needed and relpath:
                conn.execute(
                    """
                    UPDATE archive_sets
                    SET thumb_relpath = ?
                    WHERE id = ?
                      AND (COALESCE(thumb_relpath, '') = '' OR thumb_relpath NOT LIKE 'set_%/%')
                    """,
                    (relpath, set_id),
                )
            return thumb_id

    def replace_set_thumbs_conn(
        self,
        conn: sqlite3.Connection,
        set_id: int,
        thumbs: list[dict[str, Any]],
        *,
        thumb_status: str | None = None,
        created_at: str | None = None,
    ) -> None:
        now = created_at or utc_now_iso()
        conn.execute("DELETE FROM archive_set_thumbs WHERE set_id = ?", (set_id,))
        for t in thumbs:
            conn.execute(
                """
                INSERT INTO archive_set_thumbs(
                    set_id, seq_index, relpath, media_type, source_msg_id,
                    filename, size_bytes, created_at
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    set_id,
                    int(t["seq_index"]),
                    str(t["relpath"]),
                    str(t.get("media_type") or "image"),
                    int(t["source_msg_id"]) if t.get("source_msg_id") is not None else None,
                    str(t.get("filename") or ""),
                    int(t.get("size_bytes") or 0),
                    str(t.get("created_at") or now),
                ),
            )
        first_rel = str(thumbs[0]["relpath"]) if thumbs else ""
        eff_status = thumb_status or ("complete_all" if thumbs else "skipped")
        conn.execute(
            "UPDATE archive_sets SET thumb_relpath = ?, thumb_status = ? WHERE id = ?",
            (first_rel, eff_status, set_id),
        )

    def update_archive_set_thumbnail(
        self,
        set_id: int,
        *,
        thumb_relpath: str,
        thumb_status: str,
    ) -> bool:
        with self.connect() as conn:
            cur = conn.execute(
                "UPDATE archive_sets SET thumb_relpath = ?, thumb_status = ? WHERE id = ?",
                (thumb_relpath, thumb_status, set_id),
            )
            return cur.rowcount > 0

    def list_telegram_sets_missing_thumbnails(
        self, *, force: bool = False
    ) -> list[dict[str, Any]]:
        status_clause = "" if force else "AND COALESCE(thumb_status, '') NOT IN ('complete_all', 'skipped')"
        with self.connect() as conn:
            rows = conn.execute(
                f"""
                SELECT id, source_channel_id, source_channel_username,
                       first_msg_id, last_msg_id, file_count,
                       parent_msg_id, is_comment, folder_name,
                       thumb_relpath, thumb_status
                FROM archive_sets
                WHERE source_site = 'telegram'
                  {status_clause}
                ORDER BY id DESC
                """
            ).fetchall()
            return [dict(r) for r in rows]

    def delete_archive_set(self, set_id: int) -> dict[str, Any] | None:
        with self.connect() as conn:
            row = conn.execute("SELECT * FROM archive_sets WHERE id = ?", (set_id,)).fetchone()
            if not row:
                return None
            item = dict(row)
            child_rows = conn.execute(
                "SELECT relpath FROM archive_set_thumbs WHERE set_id = ?", (set_id,)
            ).fetchall()
            item["thumb_relpaths"] = [str(r["relpath"]) for r in child_rows if r["relpath"]]
            conn.execute("DELETE FROM archive_sets WHERE id = ?", (set_id,))
            return item

    def get_storage_breakdown(self) -> dict[str, Any]:
        """Calculate deduplicated Telegram backup volume bytes & per-source/channel breakdown."""
        with self.connect() as conn:
            return self._get_storage_breakdown_conn(conn)

    def _get_storage_breakdown_conn(self, conn: sqlite3.Connection) -> dict[str, Any]:
        overall = conn.execute(
            """
            SELECT COALESCE(SUM(COALESCE(v.size_bytes, 0)), 0) AS tg_stored_bytes,
                   COUNT(*) AS tg_volumes_count,
                   SUM(CASE WHEN v.size_bytes IS NULL OR v.size_bytes <= 0 THEN 1 ELSE 0 END) AS missing_size_count
            FROM archive_volumes v
            JOIN batches b ON b.id = v.batch_id
            WHERE b.destination = 'telegram' OR v.telegram_msg_id IS NOT NULL
            """
        ).fetchone()
        tg_stored_bytes = int(overall["tg_stored_bytes"] or 0) if overall else 0
        tg_volumes_count = int(overall["tg_volumes_count"] or 0) if overall else 0
        tg_missing_size = int(overall["missing_size_count"] or 0) if overall else 0

        local_sets_count = int(
            conn.execute(
                f"SELECT COUNT(*) FROM {_BROWSER_SETS_SQL} WHERE batch_id IS NULL OR COALESCE(local_path, '') != ''"
            ).fetchone()[0]
        )

        # Deduplicated volume bytes per (source_site, eff_channel_id) across batches
        vol_rows = conn.execute(
            """
            SELECT COALESCE(NULLIF(b.source_site, ''), 'telegram') AS source_site,
                   COALESCE(
                       NULLIF(b.source_channel_id, 0),
                       (SELECT MAX(s.source_channel_id) FROM archive_sets s
                        WHERE s.batch_id = b.id AND COALESCE(s.source_channel_id, 0) != 0),
                       0
                   ) AS channel_id,
                   COUNT(DISTINCT b.id) AS batch_count,
                   COUNT(v.id) AS volume_count,
                   COALESCE(SUM(COALESCE(v.size_bytes, 0)), 0) AS total_bytes,
                   SUM(CASE WHEN v.id IS NOT NULL AND (v.size_bytes IS NULL OR v.size_bytes <= 0) THEN 1 ELSE 0 END) AS missing_size_count
            FROM batches b
            LEFT JOIN archive_volumes v ON v.batch_id = b.id
            WHERE b.destination = 'telegram'
            GROUP BY source_site, channel_id
            """
        ).fetchall()

        set_rows = conn.execute(
            f"""
            SELECT source_site,
                   COALESCE(source_channel_id, 0) AS channel_id,
                   MAX(LTRIM(COALESCE(source_channel_username, ''), '@')) AS set_username,
                   COUNT(*) AS row_count,
                   COUNT(DISTINCT set_group_key) AS grouped_count
            FROM {_BROWSER_SETS_SQL}
            GROUP BY source_site, COALESCE(source_channel_id, 0)
            """
        ).fetchall()

        meta_rows = conn.execute(
            """
            SELECT tc.channel_id,
                   COALESCE(NULLIF(tc.title, ''), NULLIF(td.title, ''), '') AS title,
                   LTRIM(COALESCE(NULLIF(tc.username, ''), NULLIF(td.username, ''), ''), '@') AS username
            FROM telegram_channels tc
            LEFT JOIN telegram_dialogs td ON td.channel_id = tc.channel_id
            UNION
            SELECT td.channel_id,
                   COALESCE(NULLIF(td.title, ''), '') AS title,
                   LTRIM(COALESCE(td.username, ''), '@') AS username
            FROM telegram_dialogs td
            WHERE NOT EXISTS (SELECT 1 FROM telegram_channels tc WHERE tc.channel_id = td.channel_id)
            """
        ).fetchall()
        meta_by_ch = {int(r["channel_id"]): {"title": r["title"], "username": r["username"]} for r in meta_rows}

        vol_by_key: dict[tuple[str, int], dict[str, Any]] = {}
        for vr in vol_rows:
            k = (str(vr["source_site"]), int(vr["channel_id"]))
            if k not in vol_by_key:
                vol_by_key[k] = {
                    "batch_count": 0,
                    "volume_count": 0,
                    "total_bytes": 0,
                    "missing_size_count": 0,
                }
            vol_by_key[k]["batch_count"] += int(vr["batch_count"] or 0)
            vol_by_key[k]["volume_count"] += int(vr["volume_count"] or 0)
            vol_by_key[k]["total_bytes"] += int(vr["total_bytes"] or 0)
            vol_by_key[k]["missing_size_count"] += int(vr["missing_size_count"] or 0)

        set_by_key = {
            (str(sr["source_site"]), int(sr["channel_id"])): {
                "row_count": int(sr["row_count"] or 0),
                "grouped_count": int(sr["grouped_count"] or 0),
                "username": str(sr["set_username"] or ""),
            }
            for sr in set_rows
        }

        all_keys = set(vol_by_key.keys()) | set(set_by_key.keys())
        by_channel: list[dict[str, Any]] = []
        by_source: list[dict[str, Any]] = []

        for site, ch_id in all_keys:
            vinfo = vol_by_key.get((site, ch_id), {})
            sinfo = set_by_key.get((site, ch_id), {})
            meta = meta_by_ch.get(ch_id, {})
            uname = meta.get("username") or sinfo.get("username") or ""
            if site == "telegram" and ch_id != 0:
                title = meta.get("title") or (f"@{uname}" if uname else f"Channel {ch_id}")
            else:
                title = site
            entry = {
                "source_site": site,
                "channel_id": ch_id,
                "title": title,
                "username": uname,
                "batch_count": vinfo.get("batch_count", 0),
                "volume_count": vinfo.get("volume_count", 0),
                "total_bytes": vinfo.get("total_bytes", 0),
                "missing_size_count": vinfo.get("missing_size_count", 0),
                "row_count": sinfo.get("row_count", 0),
                "grouped_count": sinfo.get("grouped_count", 0),
            }
            by_source.append(entry)
            if site == "telegram" and ch_id != 0:
                by_channel.append(entry)

        by_channel.sort(key=lambda x: (-x["total_bytes"], -x["grouped_count"], x["title"].lower()))
        by_source.sort(key=lambda x: (-x["total_bytes"], -x["grouped_count"], x["title"].lower()))
        return {
            "tg_stored_bytes": tg_stored_bytes,
            "tg_volumes_count": tg_volumes_count,
            "tg_volumes_missing_size": tg_missing_size,
            "local_sets_count": local_sets_count,
            "by_channel": by_channel,
            "by_source": by_source,
        }

    def stats(self) -> dict[str, Any]:
        with self.connect() as conn:
            sets_count = conn.execute(f"SELECT COUNT(*) FROM {_BROWSER_SETS_SQL}").fetchone()[0]
            groups_count = conn.execute(
                f"SELECT COUNT(DISTINCT set_group_key) FROM {_BROWSER_SETS_SQL}"
            ).fetchone()[0]
            batches_count = conn.execute("SELECT COUNT(*) FROM batches").fetchone()[0]
            vols_total = conn.execute("SELECT COUNT(*) FROM archive_volumes").fetchone()[0]
            vols_linked = conn.execute(
                "SELECT COUNT(*) FROM archive_volumes WHERE telegram_msg_id IS NOT NULL"
            ).fetchone()[0]
            vols_mirrored = conn.execute(
                """
                SELECT COUNT(*) FROM archive_volumes
                WHERE telegram_msg_id IS NOT NULL AND mirror_msg_id IS NOT NULL
                """
            ).fetchone()[0]
            parent_count = conn.execute("SELECT COUNT(*) FROM parent_cache").fetchone()[0]
            storage = self._get_storage_breakdown_conn(conn)
            t_stats = conn.execute(
                """
                SELECT COUNT(*) AS cnt,
                       COALESCE(SUM(COALESCE(size_bytes, 0)), 0) AS bytes,
                       SUM(CASE WHEN media_type = 'video' THEN 1 ELSE 0 END) AS video_cnt,
                       SUM(CASE WHEN media_type != 'video' THEN 1 ELSE 0 END) AS image_cnt
                FROM archive_set_thumbs
                """
            ).fetchone()
            legacy_cnt = int(
                conn.execute(
                    """
                    SELECT COUNT(*) FROM archive_sets
                    WHERE COALESCE(thumb_relpath, '') != ''
                      AND NOT EXISTS (SELECT 1 FROM archive_set_thumbs t WHERE t.set_id = archive_sets.id)
                    """
                ).fetchone()[0]
            )
            child_cnt = int(t_stats["cnt"] or 0) if t_stats else 0
            thumb_bytes = int(t_stats["bytes"] or 0) if t_stats else 0
            return {
                "archive_sets": sets_count,
                "grouped_sets": groups_count,
                "batches": batches_count,
                "volumes_total": vols_total,
                "volumes_linked": vols_linked,
                "volumes_mirrored": vols_mirrored,
                "parent_cache": parent_count,
                "tg_stored_bytes": storage["tg_stored_bytes"],
                "tg_volumes_count": storage["tg_volumes_count"],
                "tg_volumes_missing_size": storage["tg_volumes_missing_size"],
                "local_sets_count": storage["local_sets_count"],
                "channel_storage": storage["by_source"],
                "archive_channels": storage["by_channel"],
                "thumb_count": child_cnt + legacy_cnt,
                "thumb_child_count": child_cnt,
                "thumb_legacy_count": legacy_cnt,
                "thumb_image_count": int(t_stats["image_cnt"] or 0) if t_stats else 0,
                "thumb_video_count": int(t_stats["video_cnt"] or 0) if t_stats else 0,
                "thumb_bytes": thumb_bytes,
                "thumb_mb": round(thumb_bytes / (1024 * 1024), 2),
            }

    def facets(self, top_n: int = 24) -> dict[str, Any]:
        """Return aggregated creators, hashtags, source sites, source channels, batch bounds, and date bounds."""
        with self.connect() as conn:
            creator_tag_rows = conn.execute(
                f"""
                SELECT creator_name AS name, COUNT(DISTINCT set_group_key) AS count
                FROM {_BROWSER_SETS_SQL}
                WHERE creator_name != ''
                GROUP BY creator_name
                ORDER BY count DESC, name ASC
                LIMIT ?
                """,
                (top_n,),
            ).fetchall()

            tag_counts: dict[str, int] = {}
            tag_rows = conn.execute(
                f"""
                SELECT set_group_key, MAX(all_tags) AS tags
                FROM {_BROWSER_SETS_SQL}
                WHERE all_tags != ''
                GROUP BY set_group_key
                """
            ).fetchall()
            for tr in tag_rows:
                for tok in (tr["tags"] or "").split():
                    if tok.startswith("#") and len(tok) > 1:
                        tag_counts[tok] = tag_counts.get(tok, 0) + 1

            top_tags = [
                {"tag": k, "count": v}
                for k, v in sorted(tag_counts.items(), key=lambda kv: (-kv[1], kv[0]))[:top_n]
            ]

            site_rows = conn.execute(
                f"""
                SELECT source_site AS site, COUNT(DISTINCT set_group_key) AS count
                FROM {_BROWSER_SETS_SQL}
                GROUP BY source_site
                ORDER BY count DESC
                """
            ).fetchall()

            batch_bounds = conn.execute(
                "SELECT MIN(batch_num) AS min_batch, MAX(batch_num) AS max_batch FROM batches"
            ).fetchone()
            date_bounds = conn.execute(
                f"""
                SELECT MIN(NULLIF(post_date, '')) AS min_date,
                       MAX(NULLIF(post_date, '')) AS max_date
                FROM {_BROWSER_SETS_SQL}
                """
            ).fetchone()
            media_rows = conn.execute(
                f"""
                SELECT t.media_type AS media_type, COUNT(DISTINCT s.set_group_key) AS count
                FROM archive_set_thumbs t
                JOIN {_BROWSER_SETS_SQL} s ON s.id = t.set_id
                WHERE t.media_type IN ('image', 'video')
                GROUP BY t.media_type
                ORDER BY count DESC, media_type ASC
                """
            ).fetchall()
            favorites_count = int(
                conn.execute(
                    f"SELECT COUNT(DISTINCT set_group_key) FROM {_BROWSER_SETS_SQL} WHERE is_favorite = 1"
                ).fetchone()[0]
            )
            favorites_rows_count = int(
                conn.execute(
                    f"SELECT COUNT(*) FROM {_BROWSER_SETS_SQL} WHERE is_favorite = 1"
                ).fetchone()[0]
            )
            total_grouped_sets = int(
                conn.execute(
                    f"SELECT COUNT(DISTINCT set_group_key) FROM {_BROWSER_SETS_SQL}"
                ).fetchone()[0]
            )
            total_sets = int(
                conn.execute(
                    f"SELECT COUNT(*) FROM {_BROWSER_SETS_SQL}"
                ).fetchone()[0]
            )
            uncategorized_count = int(
                conn.execute(
                    f"""
                    SELECT COUNT(*) FROM (
                        SELECT set_group_key FROM {_BROWSER_SETS_SQL}
                        GROUP BY set_group_key
                        HAVING MAX(CASE WHEN TRIM(COALESCE(creator_name, '')) != ''
                                         AND LOWER(TRIM(LTRIM(creator_name, '#'))) != 'uncategorized'
                                        THEN 1 ELSE 0 END) = 0
                    )
                    """
                ).fetchone()[0]
            )
            uncategorized_rows_count = int(
                conn.execute(
                    f"SELECT COUNT(*) FROM {_BROWSER_SETS_SQL} s WHERE {_ROW_UNCATEGORIZED_SQL}"
                ).fetchone()[0]
            )
            aliases_count = int(
                conn.execute("SELECT COUNT(*) FROM creator_aliases").fetchone()[0]
            )
            storage = self._get_storage_breakdown_conn(conn)

            return {
                "top_creators": [dict(r) for r in creator_tag_rows],
                "top_tags": top_tags,
                "source_sites": [dict(r) for r in site_rows],
                "source_channels": storage["by_channel"],
                "media_types": [dict(r) for r in media_rows],
                "favorites_count": favorites_count,
                "favorites_rows_count": favorites_rows_count,
                "total_grouped_sets": total_grouped_sets,
                "total_sets": total_sets,
                "uncategorized_count": uncategorized_count,
                "uncategorized_rows_count": uncategorized_rows_count,
                "aliases_count": aliases_count,
                "min_batch": batch_bounds["min_batch"] if batch_bounds else None,
                "max_batch": batch_bounds["max_batch"] if batch_bounds else None,
                "min_date": date_bounds["min_date"] if date_bounds else None,
                "max_date": date_bounds["max_date"] if date_bounds else None,
            }

    def list_telegram_channels(self, role: str | None = None) -> list[dict[str, Any]]:
        with self.connect() as conn:
            if role:
                rows = conn.execute(
                    "SELECT * FROM telegram_channels WHERE role = ? ORDER BY id ASC", (role,)
                ).fetchall()
            else:
                rows = conn.execute(
                    "SELECT * FROM telegram_channels ORDER BY role ASC, id ASC"
                ).fetchall()
            storage = self._get_storage_breakdown_conn(conn)
            by_ch = {int(c["channel_id"]): c for c in storage["by_channel"]}
            out: list[dict[str, Any]] = []
            for r in rows:
                d = dict(r)
                d["ai_profile"] = self._decode_channel_profile(d.get("ai_profile_json"))
                d["rule_profile"] = self._decode_channel_rule_profile(d.get("rule_profile_json"))
                st = by_ch.get(int(d["channel_id"]), {})
                d["archived_bytes"] = int(st.get("total_bytes") or 0)
                d["archived_batches"] = int(st.get("batch_count") or 0)
                d["archived_volumes"] = int(st.get("volume_count") or 0)
                d["archived_rows"] = int(st.get("row_count") or 0)
                d["archived_grouped_sets"] = int(st.get("grouped_count") or 0)
                out.append(d)
            return out

    def delete_telegram_channel(self, channel_id: int) -> bool:
        with self.connect() as conn:
            cur = conn.execute(
                "DELETE FROM telegram_channels WHERE channel_id = ?", (channel_id,)
            )
            return cur.rowcount > 0

    def get_parent_cache_map(self, channel_id: int) -> dict[str, str]:
        with self.connect() as conn:
            rows = conn.execute(
                "SELECT msg_id, text FROM parent_cache WHERE channel_id = ?",
                (channel_id,),
            ).fetchall()
            return {str(r["msg_id"]): r["text"] for r in rows}

    def save_parent_cache_entries(self, channel_id: int, entries: dict[str, str]) -> None:
        if not entries:
            return
        rows = [(channel_id, int(k), str(v)) for k, v in entries.items() if str(k).isdigit()]
        with self.connect() as conn:
            conn.executemany(
                """
                INSERT INTO parent_cache(channel_id, msg_id, text)
                VALUES (?, ?, ?)
                ON CONFLICT(channel_id, msg_id) DO UPDATE SET text = excluded.text
                """,
                rows,
            )

    def apply_catalog_enrichment(self, refcode_map: dict[str, dict[str, str]]) -> int:
        """Apply parsed catalog metadata to matching archive_sets rows and refresh FTS5."""
        if not refcode_map:
            return 0
        updated = 0
        with self.connect() as conn:
            rows = conn.execute(
                """
                SELECT id, source_site, folder_name, caption, creator_name,
                       all_tags, catalog_caption, refcode_code
                FROM archive_sets
                WHERE refcode_code != '' OR caption LIKE '%refcode%' OR folder_name LIKE '%refcode%'
                """
            ).fetchall()
            for r in rows:
                code = r["refcode_code"] or extract_refcode(
                    f"{r['caption']} {r['folder_name']}"
                )
                if not code:
                    continue
                info = refcode_map.get(code.lower())
                if not info:
                    continue
                creator_tag = info["creator_name"] or r["creator_name"]
                tags = info["all_tags"] or r["all_tags"]
                cat_cap = info["catalog_caption"] or r["catalog_caption"]
                tokens = tokenize_for_fts(
                    creator_tag,
                    tags,
                    r["folder_name"],
                    r["caption"],
                    cat_cap,
                    code,
                    r["source_site"],
                )
                conn.execute(
                    """
                    UPDATE archive_sets
                    SET creator_name = ?,
                        all_tags = ?,
                        catalog_caption = ?,
                        refcode_code = ?,
                        search_tokens = ?
                    WHERE id = ?
                    """,
                    (creator_tag, tags, cat_cap, code, tokens, r["id"]),
                )
                updated += 1
        return updated

    # ---------- Custom Sources ----------

    def list_sources(self, provider_type: str | None = None) -> list[dict[str, Any]]:
        with self.connect() as conn:
            if provider_type:
                rows = conn.execute(
                    "SELECT * FROM sources WHERE provider_type = ? ORDER BY id ASC",
                    (provider_type,),
                ).fetchall()
            else:
                rows = conn.execute("SELECT * FROM sources ORDER BY id ASC").fetchall()
            return [dict(r) for r in rows]

    def upsert_source(
        self,
        *,
        site_key: str,
        display_name: str,
        provider_type: str = "custom",
        base_url: str = "",
        is_builtin: bool = False,
        enabled: bool = True,
        config: dict[str, Any] | None = None,
    ) -> dict[str, Any]:
        now = utc_now_iso()
        cfg_json = json.dumps(config or {}, ensure_ascii=False)
        with self.connect() as conn:
            conn.execute(
                """
                INSERT INTO sources(
                    site_key, display_name, provider_type, base_url,
                    is_builtin, enabled, config_json, created_at, updated_at
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
                ON CONFLICT(site_key) DO UPDATE SET
                    display_name = excluded.display_name,
                    provider_type = excluded.provider_type,
                    base_url = excluded.base_url,
                    enabled = excluded.enabled,
                    config_json = excluded.config_json,
                    updated_at = excluded.updated_at
                """,
                (
                    site_key,
                    display_name,
                    provider_type,
                    base_url,
                    1 if is_builtin else 0,
                    1 if enabled else 0,
                    cfg_json,
                    now,
                    now,
                ),
            )
            row = conn.execute(
                "SELECT * FROM sources WHERE site_key = ?", (site_key,)
            ).fetchone()
            return dict(row)

    def delete_custom_source(self, site_key: str) -> bool:
        with self.connect() as conn:
            cur = conn.execute(
                "DELETE FROM sources WHERE site_key = ? AND provider_type = 'custom'",
                (site_key,),
            )
            return cur.rowcount > 0

    # ---------- Jobs ----------

    def create_job(
        self,
        *,
        site_key: str,
        job_type: str = "standard",
        destination: str = "telegram",
        params: dict[str, Any] | None = None,
    ) -> dict[str, Any]:
        now = utc_now_iso()
        with self.connect() as conn:
            cur = conn.execute(
                """
                INSERT INTO jobs(
                    site_key, job_type, destination, status,
                    params_json, progress_json, checkpoint_json, auto_resume,
                    error_text, created_at
                ) VALUES (?, ?, ?, 'queued', ?, '{}', '{}', 0, '', ?)
                """,
                (
                    site_key,
                    job_type,
                    destination,
                    json.dumps(params or {}, ensure_ascii=False),
                    now,
                ),
            )
            row = conn.execute("SELECT * FROM jobs WHERE id = ?", (cur.lastrowid,)).fetchone()
            decoded = self._decode_job_row(row)
            return self._attach_display_names_conn(conn, [decoded])[0]

    def update_job(
        self,
        job_id: int,
        *,
        status: str | None = None,
        progress: dict[str, Any] | None = None,
        checkpoint: dict[str, Any] | None = None,
        auto_resume: bool | None = None,
        error_text: str | None = None,
        started_at: str | None = None,
        finished_at: str | None = None,
        clear_finished_at: bool = False,
        expected_status: str | None = None,
    ) -> dict[str, Any] | None:
        with self.connect() as conn:
            if expected_status == "queued" and status == "running":
                # Only the dispatcher retries claims. Avoid holding the event
                # loop for the normal 30 s SQLite writer timeout on this connection.
                conn.execute("PRAGMA busy_timeout = 0")
            auto_val = None if auto_resume is None else (1 if auto_resume else 0)
            fin_sql = "NULL" if clear_finished_at else "COALESCE(?, finished_at)"
            params_list: list[Any] = [
                status,
                json.dumps(progress, ensure_ascii=False) if progress is not None else None,
                json.dumps(checkpoint, ensure_ascii=False) if checkpoint is not None else None,
                auto_val,
                error_text,
                started_at,
            ]
            if not clear_finished_at:
                params_list.append(finished_at)
            params_list.extend((job_id, expected_status, expected_status))
            changed = conn.execute(
                f"""
                UPDATE jobs SET
                    status = COALESCE(?, status),
                    progress_json = COALESCE(?, progress_json),
                    checkpoint_json = COALESCE(?, checkpoint_json),
                    auto_resume = COALESCE(?, auto_resume),
                    error_text = COALESCE(?, error_text),
                    started_at = COALESCE(?, started_at),
                    finished_at = {fin_sql}
                WHERE id = ? AND (? IS NULL OR status = ?)
                """,
                tuple(params_list),
            )
            if changed.rowcount != 1:
                return None
            updated = conn.execute("SELECT * FROM jobs WHERE id = ?", (job_id,)).fetchone()
            decoded = self._decode_job_row(updated)
            return self._attach_display_names_conn(conn, [decoded])[0]

    def get_job_checkpoint(self, job_id: int) -> dict[str, Any]:
        """Return the decoded checkpoint dict for `job_id`."""
        with self.connect() as conn:
            row = conn.execute("SELECT checkpoint_json FROM jobs WHERE id = ?", (job_id,)).fetchone()
            if not row:
                return {}
            return json.loads(row["checkpoint_json"] or "{}")

    def update_job_checkpoint(
        self,
        job_id: int,
        updates: dict[str, Any],
        *,
        replace: bool = False,
    ) -> dict[str, Any]:
        """Atomically merge (or replace) `updates` into `jobs.checkpoint_json` and return updated checkpoint."""
        with self.connect() as conn:
            conn.execute("BEGIN IMMEDIATE")
            row = conn.execute("SELECT checkpoint_json FROM jobs WHERE id = ?", (job_id,)).fetchone()
            if not row:
                return {}
            cur_ckpt = {} if replace else json.loads(row["checkpoint_json"] or "{}")
            cur_ckpt.update(updates or {})
            conn.execute(
                "UPDATE jobs SET checkpoint_json = ? WHERE id = ?",
                (json.dumps(cur_ckpt, ensure_ascii=False), job_id),
            )
            return cur_ckpt

    def update_job_params(
        self,
        job_id: int,
        updates: dict[str, Any],
    ) -> dict[str, Any] | None:
        """Atomically merge `updates` into a job's params_json and return the updated decoded job."""
        if not updates:
            return self.get_job(job_id)
        with self.connect() as conn:
            conn.execute("BEGIN IMMEDIATE")
            row = conn.execute("SELECT * FROM jobs WHERE id = ?", (job_id,)).fetchone()
            if not row:
                return None
            cur_params = json.loads(row["params_json"] or "{}")
            cur_params.update(updates)
            conn.execute(
                "UPDATE jobs SET params_json = ? WHERE id = ?",
                (json.dumps(cur_params, ensure_ascii=False), job_id),
            )
            updated = conn.execute("SELECT * FROM jobs WHERE id = ?", (job_id,)).fetchone()
            decoded = self._decode_job_row(updated)
            return self._attach_display_names_conn(conn, [decoded])[0]

    def retry_job(
        self,
        job_id: int,
        *,
        reset_checkpoint: bool = False,
    ) -> dict[str, Any] | None:
        """Re-queue a failed or cancelled job, preserving `checkpoint_json` unless `reset_checkpoint=True`."""
        with self.connect() as conn:
            conn.execute("BEGIN IMMEDIATE")
            row = conn.execute("SELECT * FROM jobs WHERE id = ?", (job_id,)).fetchone()
            if not row:
                return None
            cur_status = str(row["status"] or "")
            if cur_status not in {"failed", "cancelled"}:
                raise ValueError(
                    f"Only failed or cancelled jobs can be retried (current status: {cur_status})."
                )
            ckpt_sql = "'{}'" if reset_checkpoint else "checkpoint_json"
            conn.execute(
                f"""
                UPDATE jobs
                SET status = 'queued',
                    auto_resume = 0,
                    error_text = '',
                    started_at = NULL,
                    finished_at = NULL,
                    checkpoint_json = {ckpt_sql},
                    progress_json = ?
                WHERE id = ?
                """,
                (json.dumps({"stage": "queued"}, ensure_ascii=False), job_id),
            )
            updated = conn.execute("SELECT * FROM jobs WHERE id = ?", (job_id,)).fetchone()
            decoded = self._decode_job_row(updated)
            return self._attach_display_names_conn(conn, [decoded])[0]

    def get_job(self, job_id: int) -> dict[str, Any] | None:
        with self.connect() as conn:
            row = conn.execute("SELECT * FROM jobs WHERE id = ?", (job_id,)).fetchone()
            if not row:
                return None
            decoded = self._decode_job_row(row)
            return self._attach_display_names_conn(conn, [decoded])[0]

    def get_next_queued_job(self) -> dict[str, Any] | None:
        """Return next queued job, prioritizing auto_resume=1 recovered jobs ahead of regular FIFO order."""
        with self.connect() as conn:
            row = conn.execute(
                "SELECT * FROM jobs WHERE status = 'queued' ORDER BY auto_resume DESC, id ASC LIMIT 1"
            ).fetchone()
            if not row:
                return None
            decoded = self._decode_job_row(row)
            return self._attach_display_names_conn(conn, [decoded])[0]

    def get_next_queued_job_for_lane(self, lane: str) -> dict[str, Any] | None:
        """Return next queued job for `'telegram'` or `'external'` lane, prioritizing `auto_resume=1` first."""
        op = "=" if lane == "telegram" else "!="
        with self.connect() as conn:
            row = conn.execute(
                f"SELECT * FROM jobs WHERE status = 'queued' AND site_key {op} 'telegram' ORDER BY auto_resume DESC, id ASC LIMIT 1"
            ).fetchone()
            if not row:
                return None
            decoded = self._decode_job_row(row)
            return self._attach_display_names_conn(conn, [decoded])[0]

    def get_live_job_ids(self) -> set[int]:
        """Return IDs of jobs that are running, paused, paused_for_restart, or queued so temp dirs stay protected."""
        with self.connect() as conn:
            rows = conn.execute(
                "SELECT id FROM jobs WHERE status IN ('running', 'paused', 'paused_for_restart', 'queued')"
            ).fetchall()
            return {int(r["id"]) for r in rows}

    def allocate_next_batch_num(self) -> int:
        """Atomically reserve and increment `next_batch_num` across concurrent lanes."""
        now = utc_now_iso()
        with self.connect() as conn:
            conn.execute("BEGIN IMMEDIATE")
            row = conn.execute(
                "SELECT value FROM app_settings WHERE key = 'next_batch_num'"
            ).fetchone()
            cur = int((row["value"] if row else None) or 1)
            max_row = conn.execute(
                "SELECT COALESCE(MAX(batch_num), 0) AS m FROM batches"
            ).fetchone()
            batch_num = max(cur, int(max_row["m"] or 0) + 1)
            conn.execute(
                """
                INSERT INTO app_settings(key, value, updated_at)
                VALUES ('next_batch_num', ?, ?)
                ON CONFLICT(key) DO UPDATE SET value = excluded.value, updated_at = excluded.updated_at
                """,
                (str(batch_num + 1), now),
            )
            return batch_num

    def get_parallel_external_lane(self, default: bool = True) -> bool:
        raw = self.get_setting("parallel_external_lane")
        if raw is None or raw == "":
            return bool(default)
        return str(raw).strip().lower() in {"1", "true", "yes", "on"}

    def set_parallel_external_lane(self, enabled: bool) -> bool:
        self.set_setting("parallel_external_lane", "true" if enabled else "false")
        return bool(enabled)

    def list_jobs(self, limit: int = 50) -> list[dict[str, Any]]:
        with self.connect() as conn:
            rows = conn.execute(
                "SELECT * FROM jobs ORDER BY id DESC LIMIT ?", (limit,)
            ).fetchall()
            decoded = [self._decode_job_row(r) for r in rows]
            return self._attach_display_names_conn(conn, decoded)

    def pause_queued_jobs_for_disk_guard(
        self, reason: str, *, job_id: int | None = None
    ) -> int:
        with self.connect() as conn:
            if job_id is not None:
                cur = conn.execute(
                    """
                    UPDATE jobs
                    SET status = 'paused', auto_resume = 0, error_text = ?
                    WHERE (id = ? AND status = 'running') OR status = 'queued'
                    """,
                    (reason, int(job_id)),
                )
            else:
                cur = conn.execute(
                    """
                    UPDATE jobs
                    SET status = 'paused', auto_resume = 0, error_text = ?
                    WHERE status IN ('queued', 'running')
                    """,
                    (reason,),
                )
            return cur.rowcount

    def mark_jobs_paused_for_restart(
        self,
        job_ids: list[int] | None = None,
    ) -> list[dict[str, Any]]:
        """Mark running jobs as `paused_for_restart` with `auto_resume=1` (never touching manually paused jobs)."""
        with self.connect() as conn:
            conn.execute("BEGIN IMMEDIATE")
            if job_ids is not None:
                clean_ids = [int(j) for j in job_ids]
                if not clean_ids:
                    return []
                ph = ",".join("?" for _ in clean_ids)
                rows = conn.execute(
                    f"SELECT * FROM jobs WHERE id IN ({ph}) AND status = 'running' ORDER BY id ASC",
                    clean_ids,
                ).fetchall()
            else:
                rows = conn.execute(
                    "SELECT * FROM jobs WHERE status = 'running' ORDER BY id ASC"
                ).fetchall()
            if not rows:
                return []
            updated_rows: list[dict[str, Any]] = []
            for row in rows:
                jid = int(row["id"])
                prog = json.loads(row["progress_json"] or "{}")
                prog["stage"] = "restarting"
                conn.execute(
                    """
                    UPDATE jobs
                    SET status = 'paused_for_restart',
                        auto_resume = 1,
                        error_text = '',
                        finished_at = NULL,
                        progress_json = ?
                    WHERE id = ? AND status = 'running'
                    """,
                    (json.dumps(prog, ensure_ascii=False), jid),
                )
                r2 = conn.execute("SELECT * FROM jobs WHERE id = ?", (jid,)).fetchone()
                if r2:
                    updated_rows.append(self._decode_job_row(r2))
            return self._attach_display_names_conn(conn, updated_rows)

    def recover_restart_interrupted_jobs(self) -> list[dict[str, Any]]:
        """Fail crash leftovers and requeue only explicitly checkpointed restarts."""
        with self.connect() as conn:
            conn.execute("BEGIN IMMEDIATE")
            self._fail_stale_running_jobs_conn(conn, "Interrupted by server restart")
            rows = conn.execute(
                """
                SELECT * FROM jobs
                WHERE status = 'paused_for_restart' AND auto_resume = 1
                ORDER BY id ASC
                """
            ).fetchall()
            if not rows:
                return []
            recovered: list[dict[str, Any]] = []
            for row in rows:
                jid = int(row["id"])
                prog = json.loads(row["progress_json"] or "{}")
                prog["stage"] = "queued_resume"
                conn.execute(
                    """
                    UPDATE jobs
                    SET status = 'queued',
                        auto_resume = 1,
                        error_text = '',
                        finished_at = NULL,
                        progress_json = ?
                    WHERE id = ?
                    """,
                    (json.dumps(prog, ensure_ascii=False), jid),
                )
                r2 = conn.execute("SELECT * FROM jobs WHERE id = ?", (jid,)).fetchone()
                if r2:
                    recovered.append(self._decode_job_row(r2))
            return self._attach_display_names_conn(conn, recovered)

    def fail_stale_running_jobs(
        self, reason: str = "Interrupted by server restart"
    ) -> list[int]:
        with self.connect() as conn:
            conn.execute("BEGIN IMMEDIATE")
            return self._fail_stale_running_jobs_conn(conn, reason)

    @staticmethod
    def _fail_stale_running_jobs_conn(conn: sqlite3.Connection, reason: str) -> list[int]:
        stale_ids = [int(r["id"]) for r in conn.execute("SELECT id FROM jobs WHERE status = 'running'")]
        if stale_ids:
            conn.execute(
                """
                UPDATE jobs
                SET status = 'failed', auto_resume = 0, error_text = ?,
                    finished_at = COALESCE(finished_at, ?),
                    progress_json = ?
                WHERE status = 'running'
                """,
                (reason, utc_now_iso(), json.dumps({"stage": "failed"})),
            )
        return stale_ids

    def _attach_display_names_conn(
        self,
        conn: sqlite3.Connection,
        jobs: list[dict[str, Any]],
    ) -> list[dict[str, Any]]:
        if not jobs:
            return jobs
        tg_ids: set[int] = set()
        for j in jobs:
            if j.get("site_key") == "telegram":
                try:
                    cid = int((j.get("params") or {}).get("channel_id") or 0)
                    if cid != 0:
                        tg_ids.add(cid)
                except (TypeError, ValueError):
                    pass

        channel_meta: dict[int, tuple[str, str]] = {}
        if tg_ids:
            ph = ",".join("?" for _ in tg_ids)
            id_list = list(tg_ids)
            for row in conn.execute(
                f"SELECT channel_id, title, username FROM telegram_channels WHERE channel_id IN ({ph})",
                id_list,
            ).fetchall():
                channel_meta[int(row["channel_id"])] = (
                    str(row["title"] or "").strip(),
                    str(row["username"] or "").strip().lstrip("@"),
                )
            for row in conn.execute(
                f"SELECT channel_id, title, username FROM telegram_dialogs WHERE channel_id IN ({ph})",
                id_list,
            ).fetchall():
                cid = int(row["channel_id"])
                cur_t, cur_u = channel_meta.get(cid, ("", ""))
                new_t = cur_t or str(row["title"] or "").strip()
                new_u = cur_u or str(row["username"] or "").strip().lstrip("@")
                if new_t or new_u:
                    channel_meta[cid] = (new_t, new_u)
            missing_ids = [cid for cid in tg_ids if not channel_meta.get(cid, ("", ""))[0]]
            if missing_ids:
                for row in conn.execute(
                    "SELECT params_json FROM jobs WHERE site_key = 'telegram' ORDER BY id DESC LIMIT 200"
                ).fetchall():
                    try:
                        p = json.loads(row["params_json"] or "{}")
                        cid = int(p.get("channel_id") or 0)
                    except (TypeError, ValueError):
                        continue
                    if cid in missing_ids:
                        pt = str(p.get("channel_title") or "").strip()
                        pu = str(p.get("channel_username") or "").strip().lstrip("@")
                        if pt or pu:
                            cur_t, cur_u = channel_meta.get(cid, ("", ""))
                            channel_meta[cid] = (cur_t or pt, cur_u or pu)
                            if cur_t or pt:
                                missing_ids.remove(cid)
                                if not missing_ids:
                                    break

        for j in jobs:
            dname = derive_job_display_name(j, channel_meta)
            j["display_name"] = dname
            j["display_tooltip"] = derive_job_display_tooltip(j, dname)
        return jobs

    @staticmethod
    def _decode_job_row(row: sqlite3.Row) -> dict[str, Any]:
        d = dict(row)
        d["params"] = json.loads(d.pop("params_json") or "{}")
        d["progress"] = json.loads(d.pop("progress_json") or "{}")
        d["checkpoint"] = json.loads(d.pop("checkpoint_json", None) or "{}")
        d["auto_resume"] = bool(d.get("auto_resume", 0))
        return d

    # ---------- Hosted Media Vault ----------

    def create_hosted_media(
        self,
        *,
        short_id: str,
        original_filename: str,
        storage_relpath: str,
        is_bundle: bool = False,
        file_count: int = 1,
        mime_type: str = "application/octet-stream",
        size_bytes: int = 0,
        width: int | None = None,
        height: int | None = None,
        is_public: bool = False,
        expires_at: str | None = None,
        embed_relpath: str = "",
        embed_size_bytes: int = 0,
        embed_status: str = "",
    ) -> dict[str, Any]:
        now = utc_now_iso()
        with self.connect() as conn:
            conn.execute(
                """
                INSERT INTO hosted_media(
                    short_id, original_filename, storage_relpath, is_bundle,
                    file_count, mime_type, size_bytes, width, height,
                    is_public, created_at, expires_at,
                    embed_relpath, embed_size_bytes, embed_status
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    short_id,
                    original_filename,
                    storage_relpath,
                    1 if is_bundle else 0,
                    file_count,
                    mime_type,
                    size_bytes,
                    width,
                    height,
                    1 if is_public else 0,
                    now,
                    expires_at,
                    embed_relpath,
                    embed_size_bytes,
                    embed_status,
                ),
            )
            row = conn.execute(
                "SELECT * FROM hosted_media WHERE short_id = ?", (short_id,)
            ).fetchone()
            return dict(row)

    def get_hosted_media(self, short_id: str) -> dict[str, Any] | None:
        with self.connect() as conn:
            row = conn.execute(
                "SELECT * FROM hosted_media WHERE short_id = ?", (short_id,)
            ).fetchone()
            return dict(row) if row else None

    def list_hosted_media(self, query: str = "") -> list[dict[str, Any]]:
        q = (query or "").strip()
        with self.connect() as conn:
            if q:
                rows = conn.execute(
                    """
                    SELECT * FROM hosted_media
                    WHERE original_filename LIKE ? OR short_id LIKE ? OR mime_type LIKE ?
                    ORDER BY id DESC
                    """,
                    (f"%{q}%", f"%{q}%", f"%{q}%"),
                ).fetchall()
            else:
                rows = conn.execute(
                    "SELECT * FROM hosted_media ORDER BY id DESC"
                ).fetchall()
            return [dict(r) for r in rows]

    def update_hosted_media(
        self,
        short_id: str,
        *,
        is_public: bool | None = None,
        expires_at: str | None = ...,  # type: ignore[assignment]
        archived_batch_num: int | None = None,
        telegram_web_link: str | None = None,
        embed_relpath: str | None = None,
        embed_size_bytes: int | None = None,
        embed_status: str | None = None,
    ) -> dict[str, Any] | None:
        with self.connect() as conn:
            row = conn.execute(
                "SELECT * FROM hosted_media WHERE short_id = ?", (short_id,)
            ).fetchone()
            if not row:
                return None
            new_public = (1 if is_public else 0) if is_public is not None else row["is_public"]
            new_expires = row["expires_at"] if expires_at is ... else expires_at
            new_batch = (
                archived_batch_num
                if archived_batch_num is not None
                else row["archived_batch_num"]
            )
            new_link = (
                telegram_web_link
                if telegram_web_link is not None
                else row["telegram_web_link"]
            )
            new_embed_rel = (
                embed_relpath if embed_relpath is not None else row["embed_relpath"]
            )
            new_embed_size = (
                embed_size_bytes
                if embed_size_bytes is not None
                else row["embed_size_bytes"]
            )
            new_embed_status = (
                embed_status if embed_status is not None else row["embed_status"]
            )
            conn.execute(
                """
                UPDATE hosted_media
                SET is_public = ?,
                    expires_at = ?,
                    archived_batch_num = ?,
                    telegram_web_link = ?,
                    embed_relpath = ?,
                    embed_size_bytes = ?,
                    embed_status = ?
                WHERE short_id = ?
                """,
                (
                    new_public,
                    new_expires,
                    new_batch,
                    new_link,
                    new_embed_rel,
                    new_embed_size,
                    new_embed_status,
                    short_id,
                ),
            )
            updated = conn.execute(
                "SELECT * FROM hosted_media WHERE short_id = ?", (short_id,)
            ).fetchone()
            return dict(updated)

    def delete_hosted_media(self, short_id: str) -> dict[str, Any] | None:
        with self.connect() as conn:
            row = conn.execute(
                "SELECT * FROM hosted_media WHERE short_id = ?", (short_id,)
            ).fetchone()
            if not row:
                return None
            conn.execute("DELETE FROM hosted_media WHERE short_id = ?", (short_id,))
            return dict(row)

    def get_hosted_media_usage_bytes(self) -> int:
        with self.connect() as conn:
            total = conn.execute(
                "SELECT COALESCE(SUM(size_bytes + embed_size_bytes), 0) FROM hosted_media"
            ).fetchone()[0]
            return int(total or 0)

    def list_expired_hosted_media(self, now_iso: str) -> list[dict[str, Any]]:
        with self.connect() as conn:
            rows = conn.execute(
                """
                SELECT * FROM hosted_media
                WHERE expires_at IS NOT NULL AND expires_at != '' AND expires_at <= ?
                """,
                (now_iso,),
            ).fetchall()
            return [dict(r) for r in rows]

    # ---------- Domain Recipes (Phase 4) ----------

    def save_domain_recipe(self, domain: str, recipe: dict[str, Any]) -> dict[str, Any]:
        norm_domain = domain.strip().lower().removeprefix("www.")
        now = utc_now_iso()
        recipe_json = json.dumps(recipe, ensure_ascii=False)
        with self.connect() as conn:
            conn.execute(
                """
                INSERT INTO domain_recipes(domain, recipe_json, created_at, updated_at)
                VALUES (?, ?, ?, ?)
                ON CONFLICT(domain) DO UPDATE SET
                    recipe_json = excluded.recipe_json,
                    updated_at = excluded.updated_at
                """,
                (norm_domain, recipe_json, now, now),
            )
            row = conn.execute(
                "SELECT * FROM domain_recipes WHERE domain = ?", (norm_domain,)
            ).fetchone()
            return self._decode_recipe_row(row)

    def get_domain_recipe(self, domain: str) -> dict[str, Any] | None:
        norm_domain = domain.strip().lower().removeprefix("www.")
        with self.connect() as conn:
            row = conn.execute(
                "SELECT * FROM domain_recipes WHERE domain = ?", (norm_domain,)
            ).fetchone()
            return self._decode_recipe_row(row) if row else None

    def list_domain_recipes(self) -> list[dict[str, Any]]:
        with self.connect() as conn:
            rows = conn.execute(
                "SELECT * FROM domain_recipes ORDER BY domain ASC"
            ).fetchall()
            return [self._decode_recipe_row(r) for r in rows]

    def delete_domain_recipe(self, domain: str) -> bool:
        norm_domain = domain.strip().lower().removeprefix("www.")
        with self.connect() as conn:
            cur = conn.execute(
                "DELETE FROM domain_recipes WHERE domain = ?", (norm_domain,)
            )
            return cur.rowcount > 0

    @staticmethod
    def _decode_recipe_row(row: sqlite3.Row) -> dict[str, Any]:
        d = dict(row)
        d["recipe"] = json.loads(d.pop("recipe_json") or "{}")
        return d

    # ---------- Shared Encrypted JSON Setting Helper ----------

    def _save_encrypted_json_setting(self, key: str, data: dict[str, Any], label: str) -> None:
        if not self.crypto:
            raise RuntimeError(f"CryptoManager is required to save encrypted {label}.")
        self.set_setting(key, self.crypto.encrypt_json(data))

    def _get_encrypted_json_setting(self, key: str) -> dict[str, Any]:
        token = self.get_setting(key)
        if not token or not self.crypto:
            return {}
        try:
            return dict(self.crypto.decrypt_json(token) or {})
        except Exception:
            return {}

    def save_telegram_api(self, api_id: int, api_hash: str) -> None:
        self._save_encrypted_json_setting("telegram_api_enc", {"api_id": api_id, "api_hash": api_hash}, "Telegram API")

    def telegram_api(self) -> dict[str, Any]:
        return self._get_encrypted_json_setting("telegram_api_enc")

    # ---------- Encrypted AI Settings ----------

    def save_ai_settings(self, data: dict[str, Any]) -> None:
        self._save_encrypted_json_setting("ai_settings_enc", data, "AI settings")

    def get_ai_settings(self) -> dict[str, Any]:
        return self._get_encrypted_json_setting("ai_settings_enc")

    def get_archived_reddit_ids(self) -> set[str]:
        """Return normalized archived Reddit post IDs (no `t3_` prefix) from tracking table + legacy archive rows."""
        ids: set[str] = set()
        with self.connect() as conn:
            for r in conn.execute("SELECT post_id FROM archived_reddit_posts").fetchall():
                pid = normalize_reddit_post_id(str(r["post_id"] or ""))
                if pid:
                    ids.add(pid)
            set_rows = conn.execute(
                """
                SELECT folder_name, caption, set_group_key
                FROM archive_sets
                WHERE source_site = 'reddit'
                """
            ).fetchall()
            for sr in set_rows:
                for field_val in (sr["caption"], sr["folder_name"], sr["set_group_key"]):
                    pid = extract_reddit_post_id_from_text(str(field_val or ""))
                    if pid:
                        ids.add(pid)
            thumb_rows = conn.execute(
                """
                SELECT t.filename
                FROM archive_set_thumbs t
                JOIN archive_sets s ON s.id = t.set_id
                WHERE s.source_site = 'reddit' AND TRIM(COALESCE(t.filename, '')) != ''
                """
            ).fetchall()
            for tr in thumb_rows:
                pid = extract_reddit_post_id_from_text(str(tr["filename"] or ""))
                if pid:
                    ids.add(pid)
        return ids

    def get_archived_reddit_media_keys(self) -> set[str]:
        """Return recoverable legacy media asset keys (`i.redd.it` filename) from committed Reddit thumbs."""
        keys: set[str] = set()
        with self.connect() as conn:
            thumb_rows = conn.execute(
                """
                SELECT t.filename
                FROM archive_set_thumbs t
                JOIN archive_sets s ON s.id = t.set_id
                WHERE s.source_site = 'reddit' AND TRIM(COALESCE(t.filename, '')) != ''
                """
            ).fetchall()
            for tr in thumb_rows:
                keys.update(extract_reddit_legacy_media_keys(str(tr["filename"] or "")))
        return keys

    def record_reddit_archived(
        self,
        post_ids: list[str] | set[str],
        *,
        target_key: str = "",
        author: str = "",
        subreddit: str = "",
        post_meta: dict[str, dict[str, str]] | None = None,
        batch_id: int | None = None,
        source_url: str = "",
        conn: Any = None,
        now: str | None = None,
    ) -> int:
        clean_ids = sorted({normalize_reddit_post_id(str(p or "")) for p in post_ids if normalize_reddit_post_id(str(p or ""))})
        if not clean_ids:
            return 0
        ts = now or utc_now_iso()
        meta_map = post_meta or {}
        rows = []
        for pid in clean_ids:
            pm = meta_map.get(pid) or meta_map.get(f"t3_{pid}") or {}
            rows.append(
                (
                    pid,
                    str(pm.get("target_key") or target_key),
                    str(pm.get("author") or author),
                    str(pm.get("subreddit") or subreddit),
                    batch_id,
                    str(pm.get("source_url") or source_url),
                    ts,
                )
            )
        sql = """
            INSERT OR IGNORE INTO archived_reddit_posts(
                post_id, target_key, author, subreddit, batch_id, source_url, archived_at
            )
            VALUES (?, ?, ?, ?, ?, ?, ?)
        """
        if conn is not None:
            conn.executemany(sql, rows)
            return len(rows)
        with self.connect() as local_conn:
            local_conn.executemany(sql, rows)
        return len(rows)


    # ---------- Telegram Discovered Dialogs Cache ----------

    def replace_telegram_dialogs(
        self, dialogs: list[dict[str, Any]], refreshed_at: str | None = None
    ) -> str:
        ts = refreshed_at or utc_now_iso()
        with self.connect() as conn:
            conn.execute("DELETE FROM telegram_dialogs")
            rows = [
                (
                    int(d["channel_id"]),
                    str(d.get("title") or ""),
                    str(d.get("username") or ""),
                    str(d.get("entity_type") or "channel"),
                    d.get("participants_count"),
                    ts,
                )
                for d in dialogs
            ]
            if rows:
                conn.executemany(
                    """
                    INSERT INTO telegram_dialogs(
                        channel_id, title, username, entity_type, participants_count, refreshed_at
                    ) VALUES (?, ?, ?, ?, ?, ?)
                    """,
                    rows,
                )
                for d in dialogs:
                    ch_id = int(d["channel_id"])
                    uname = str(d.get("username") or "").strip().lstrip("@")
                    if d.get("title"):
                        conn.execute(
                            "UPDATE telegram_channels SET title = ?, username = ?, updated_at = ? WHERE channel_id = ?",
                            (str(d["title"]), uname, ts, ch_id),
                        )
                    elif uname:
                        conn.execute(
                            "UPDATE telegram_channels SET username = ?, updated_at = ? WHERE channel_id = ?",
                            (uname, ts, ch_id),
                        )
                self._backfill_telegram_source_metadata_conn(conn)
            conn.execute(
                """
                INSERT INTO app_settings(key, value, updated_at)
                VALUES ('telegram_dialogs_refreshed_at', ?, ?)
                ON CONFLICT(key) DO UPDATE SET value = excluded.value, updated_at = excluded.updated_at
                """,
                (ts, ts),
            )
        return ts

    def list_telegram_dialogs(self) -> dict[str, Any]:
        with self.connect() as conn:
            rows = conn.execute(
                """
                SELECT d.*,
                       c.role AS registered_role,
                       c.last_msg_id AS registered_last_msg_id,
                       c.caption_at_end AS registered_caption_at_end,
                       c.fetch_comments AS registered_fetch_comments,
                       c.concurrent_downloads AS registered_concurrent_downloads,
                       c.catalog_channel_id AS registered_catalog_channel_id,
                       c.smart_ai_assist AS registered_smart_ai_assist,
                       c.skip_promo_chatter AS registered_skip_promo_chatter,
                       c.ai_profile_json AS registered_ai_profile_json,
                       c.ai_profile_updated_at AS registered_ai_profile_updated_at,
                       c.linked_chat_id AS registered_linked_chat_id
                FROM telegram_dialogs d
                LEFT JOIN telegram_channels c ON c.channel_id = d.channel_id
                ORDER BY d.title COLLATE NOCASE ASC, d.channel_id ASC
                """
            ).fetchall()
            ref_row = conn.execute(
                "SELECT value FROM app_settings WHERE key = 'telegram_dialogs_refreshed_at'"
            ).fetchone()
            storage = self._get_storage_breakdown_conn(conn)
            by_ch = {int(c["channel_id"]): c for c in storage["by_channel"]}
            dialogs_out: list[dict[str, Any]] = []
            for r in rows:
                d = dict(r)
                d["ai_profile"] = self._decode_channel_profile(d.get("registered_ai_profile_json"))
                st = by_ch.get(int(d["channel_id"]), {})
                d["archived_bytes"] = int(st.get("total_bytes") or 0)
                d["archived_batches"] = int(st.get("batch_count") or 0)
                d["archived_grouped_sets"] = int(st.get("grouped_count") or 0)
                d["archived_rows"] = int(st.get("row_count") or 0)
                dialogs_out.append(d)
            return {
                "dialogs": dialogs_out,
                "refreshed_at": ref_row["value"] if ref_row else None,
            }
