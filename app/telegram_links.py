"""Telegram channel ID normalization, deep-link builders, and caption parsers."""

from __future__ import annotations

import re

VOLUME_RE = re.compile(r"(backup_(\d+)\.7z(?:\.\d+)?)", re.IGNORECASE)
BATCH_PREFIX_RE = re.compile(r"Batch\s*#(\d+)", re.IGNORECASE)


def normalize_channel_short_id(channel_id: int | str) -> str:
    """Convert a Telegram supergroup/channel ID like -1001000000007 into '1000000007'."""
    raw = str(channel_id).strip()
    if raw.startswith("-100"):
        return raw[4:]
    if raw.startswith("-"):
        return raw[1:]
    if raw.startswith("100") and len(raw) > 10:
        return raw[3:]
    return raw


def build_telegram_links(channel_id: int | str, msg_id: int) -> tuple[str, str]:
    """Return (web_link, tg_native_link) for a private channel message."""
    if msg_id <= 0:
        raise ValueError(f"Invalid Telegram message ID: {msg_id}")
    short_id = normalize_channel_short_id(channel_id)
    web_link = f"https://t.me/c/{short_id}/{msg_id}"
    tg_link = f"tg://privatepost?channel={short_id}&post={msg_id}"
    return web_link, tg_link


def build_source_post_links(
    source_site: str | None,
    source_channel_id: int | str | None,
    msg_id: int | None,
    source_channel_username: str | None = None,
) -> tuple[str | None, str | None]:
    """Return (web_url, app_url) for a Telegram source post, or (None, None) when unavailable."""
    if (source_site or "").strip().lower() != "telegram":
        return None, None
    try:
        mid = int(msg_id or 0)
    except (TypeError, ValueError):
        mid = 0
    if mid <= 0:
        return None, None

    uname = (source_channel_username or "").strip().lstrip("@")
    if uname:
        return f"https://t.me/{uname}/{mid}", f"tg://resolve?domain={uname}&post={mid}"

    raw_ch = str(source_channel_id or "").strip()
    try:
        cid = int(raw_ch) if raw_ch else 0
    except ValueError:
        cid = 0
    if cid == 0:
        return None, None
    return build_telegram_links(cid, mid)


def parse_volume_caption(
    caption: str | None,
    filename: str | None = None,
) -> tuple[int | None, str | None]:
    """Extract (batch_num, volume_name) from a backup channel message caption or filename."""
    for candidate in (caption or "", filename or ""):
        match = VOLUME_RE.search(candidate)
        if match:
            vol_name = match.group(1).lower()
            batch_num = int(match.group(2))
            return batch_num, vol_name

    batch_match = BATCH_PREFIX_RE.search(caption or "")
    if batch_match:
        return int(batch_match.group(1)), None

    return None, None
