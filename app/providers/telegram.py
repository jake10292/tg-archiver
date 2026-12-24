"""Telegram Channels provider: multi-channel sync, catalog enrichment, and link backfill."""

from __future__ import annotations

import asyncio
import errno
import os
import re
import time
from contextlib import asynccontextmanager, nullcontext, suppress
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Callable
from urllib.parse import parse_qs, urlsplit

from telethon import functions, types, utils

from telethon.errors import FloodPremiumWaitError, FloodWaitError, MsgIdInvalidError, ServerError, TimedOutError

from app.transfer_log import record, rpc_context
from app.telegram_flood import DownloadBudget, DownloadLimits, FloodBudgetExceeded, current_budget

from app.archiver_core import (
    StagedBundle,
    check_disk_guard_or_raise,
    clean_dir,
    folder_size_bytes,
    pack_upload_and_record,
    run_with_retry,
    save_local_bundles,
)
from app.backfill_links import backfill_backup_links
from app.telegram_panel import remember_wave
from app.db import extract_refcode, resolve_alias_in_map, rewrite_tags_with_aliases
from app.disk_reservations import DiskReservation
from app.job_control import JobControlError
from app.migrate import export_master_index_csv
from app.mirror import run_mirror_backfill
from app.telegram_client import retire_exported_sender
from app.telegram_fast_dl import (
    FastTelegramDownloader,
    collect_wave_media_dcs,
    get_msg_media_dc_id,
    get_session_dc_id,
    is_cryptg_active,
)
from app.telegram_links import build_source_post_links
from app.telegram_smart import (
    EXTERNAL_LINK_RE,
    _build_deterministic_profile,
    classify_telegram_message,
    extract_smart_creator_metadata,
    get_msg_chat_id,
    merge_tag_strings,
    resolve_linked_chat_id,
)
from app.thumb_backfill import backfill_telegram_thumbnails
from app.providers.base import (
    AuthSchema,
    BaseSiteProvider,
    FieldSchema,
    JobContext,
    ProviderSchema,
    parse_lines,
)


@dataclass(frozen=True)
class TelegramPostLink:
    peer: str | int
    message_id: int
    topic_id: int | None = None
    comment_id: int | None = None
    single: bool = False


def parse_telegram_post_link(raw: str) -> TelegramPostLink:
    """Accept message permalinks only. Never hand an arbitrary URL to Telethon."""
    text = raw.strip()
    if not re.fullmatch(r"(?:https?://)?t[.]me/[^\s]+", text, re.I):
        raise ValueError("Expected a t.me post link")
    url = urlsplit("https://" + text if text.lower().startswith("t.me/") else text)
    parts = url.path.strip("/").split("/")
    if parts[0] == "c":
        if len(parts) not in (3, 4) or not re.fullmatch(r"[1-9][0-9]{0,9}", parts[1]):
            raise ValueError("Invalid private channel link")
        peer = utils.get_peer_id(types.PeerChannel(int(parts[1])))
        ids = parts[2:]
    else:
        if parts[0] == "s":
            parts = parts[1:]
        if len(parts) not in (2, 3) or not re.fullmatch(r"[a-zA-Z][a-zA-Z0-9_]{1,31}", parts[0]):
            raise ValueError("Invalid public channel link")
        peer = parts[0].lower()
        ids = parts[1:]

    def message_id(value: str) -> int:
        if not re.fullmatch(r"[1-9][0-9]{0,9}", value) or int(value) > 2**31 - 1:
            raise ValueError("Invalid Telegram message or topic ID")
        return int(value)

    query = parse_qs(url.query, keep_blank_values=True)
    comments = query.get("comment", [])
    if len(comments) > 1:
        raise ValueError("Ambiguous comment ID")
    return TelegramPostLink(
        peer, message_id(ids[-1]), message_id(ids[0]) if len(ids) == 2 else None,
        message_id(comments[0]) if comments else None, "single" in query,
    )


@dataclass(frozen=True)
class _ResolvedPost:
    channel_id: int
    username: str
    chat_id: int
    peer: Any
    message: Any
    parent_text: str = ""


async def _resolve_post_link(
    client: Any, link: TelegramPostLink, entities: dict[str | int, Any],
) -> _ResolvedPost:
    if link.peer not in entities:
        try:
            entities[link.peer] = await client.get_entity(link.peer)
        except ValueError:
            if not isinstance(link.peer, int):
                raise
            # A private ID may not have an access hash in the existing session yet.
            await client.get_dialogs()
            entities[link.peer] = await client.get_entity(link.peer)
    channel = entities[link.peer]
    if isinstance(channel, (types.User, types.UserEmpty, types.ChannelForbidden)):
        raise ValueError("Expected an accessible channel or group")
    username = getattr(channel, "username", None) or (link.peer if isinstance(link.peer, str) else "")
    channel_id = int(channel.id)
    if channel_id > 0:
        channel_id = utils.get_peer_id(types.PeerChannel(channel_id))
    post = await client.get_messages(channel, ids=link.message_id)
    if not post or post.id != link.message_id or isinstance(post, types.MessageEmpty):
        raise ValueError("Post deleted or inaccessible")
    if get_msg_chat_id(post, fallback_chat_id=channel_id) != channel_id:
        raise ValueError("Post belongs to another channel")
    if link.topic_id and _get_reply_root_id(post) not in (None, link.topic_id):
        raise ValueError("Post belongs to another topic")
    if not link.comment_id:
        return _ResolvedPost(channel_id, username, channel_id, channel, post)

    # A comment ID is scoped to the discussion group, not the broadcast channel.
    discussion = await client(functions.messages.GetDiscussionMessageRequest(
        peer=channel, msg_id=post.id,
    ))
    if not discussion.messages:
        raise ValueError("No accessible discussion for this post")
    root = min(discussion.messages, key=lambda m: m.id)
    chat_id = get_msg_chat_id(root)
    if not chat_id or chat_id == channel_id:
        raise ValueError("Could not identify the linked discussion")
    comment = await client.get_messages(chat_id, ids=link.comment_id)
    if not comment or comment.id != link.comment_id or isinstance(comment, types.MessageEmpty):
        raise ValueError("Comment deleted or inaccessible")
    if get_msg_chat_id(comment, fallback_chat_id=chat_id) != chat_id or _get_reply_root_id(comment) != root.id:
        raise ValueError("Comment does not belong to this post")
    return _ResolvedPost(channel_id, username, chat_id, chat_id, comment, getattr(post, "raw_text", "") or "")


async def _album_members(client: Any, post: _ResolvedPost) -> list[Any]:
    target = post.message
    # Fetch a bounded window on both sides, including space for interleaved posts.
    ids = [i for i in range(max(1, target.id - 20), min(2**31, target.id + 21)) if i != target.id]
    neighbors = await client.get_messages(post.peer, ids=ids)
    members = {target.id: target}
    for msg in neighbors:
        if (msg and getattr(msg, "grouped_id", None) == target.grouped_id
                and get_msg_chat_id(msg, fallback_chat_id=post.chat_id) == post.chat_id
                and _has_downloadable_media(msg)):
            members[msg.id] = msg
    return sorted(members.values(), key=lambda m: m.id)


def extract_refcode_codes(text: str) -> list[str]:
    if not text:
        return []
    return re.findall(r"(refcode[A-Za-z0-9]+)", text, re.IGNORECASE)


def parse_catalog_post(text: str) -> dict[str, str]:
    tags = re.findall(r"#([^\s#]+)", text or "")
    if len(tags) >= 2:
        creator_name = f"#{tags[1]}"
    elif len(tags) == 1:
        creator_name = f"#{tags[0]}"
    else:
        creator_name = ""
    all_tags = " ".join(f"#{t}" for t in tags)
    flat_caption = " | ".join(
        line.strip() for line in (text or "").splitlines() if line.strip()
    )
    return {
        "creator_name": creator_name,
        "all_tags": all_tags,
        "catalog_caption": flat_caption,
    }


def _sanitize_tg_label(text: str, max_len: int = 45) -> str:
    if not text:
        return "no_caption"
    first_line = next((line.strip() for line in text.splitlines() if line.strip()), "")
    label = extract_refcode(text) or first_line
    label = re.sub(r'[<>:"/\\|?*\r\n\t]+', "_", label).strip(" ._")
    return label[:max_len] or "no_caption"


def _has_downloadable_media(msg: Any) -> bool:
    return bool(getattr(msg, "photo", None) or getattr(msg, "document", None))


def _comment_targets(text: str) -> set[str]:
    """Compare explicit reply links and codes before inheriting parent metadata."""
    targets = set()
    for match in EXTERNAL_LINK_RE.finditer(text):
        token = match.group()
        if token.lower().startswith("refcode"):
            targets.add(token.lower())
            continue
        # The classifier also matches bare provider domains. Include their full path.
        url = text[match.start():].split(maxsplit=1)[0].rstrip(".,!?\u3002\uff0c\uff01)\uff09]")
        host, _, path = url.split("://", 1)[-1].partition("/")
        if path or "://" in url:
            targets.add(host.lower() + "/" + path)
    return targets


def _document_size(msg: Any) -> int:
    return int(getattr(getattr(msg, "document", None), "size", 0) or 0)


def _estimate_msg_bytes(msg: Any) -> int:
    if size := _document_size(msg):
        return size
    if getattr(msg, "photo", None):
        return 300_000
    return 0


_DOWNLOAD_RETRY_DELAYS = (2, 20)
_CROSS_DC_COOLDOWN = 90


def _transport_failure(exc: BaseException | None) -> bool:
    # The parallel chunk wrapper chains the last Telethon exception.
    while exc is not None:
        if isinstance(exc, (TimeoutError, ConnectionError, ServerError, TimedOutError)) or (
            isinstance(exc, ValueError) and str(exc).startswith("Request was unsuccessful")
        ):
            return True
        exc = exc.__cause__
    return False


async def _wait_download_retry(ctx: JobContext, seconds: int) -> None:
    for _ in range(seconds):
        await ctx.check_control()
        await asyncio.sleep(1)


def _remove_download_parts(target: Path) -> None:
    # The target is a generated, extensionless message prefix. Never match id1234 for id123.
    target.unlink(missing_ok=True)
    for part in target.parent.glob(f"{target.name}.*"):
        part.unlink(missing_ok=True)


def _get_reply_root_id(msg: Any) -> int | None:
    reply = getattr(msg, "reply_to", None)
    if not reply:
        return None
    return getattr(reply, "reply_to_top_id", None) or getattr(reply, "reply_to_msg_id", None)


def should_merge_telegram_bundle(
    bundle: list[Any],
    msg: Any,
    *,
    max_bundle_mb: int,
    max_bundle_msgs: int,
    bundle_window_sec: int,
    caption_at_end: bool,
) -> bool:
    if not bundle:
        return True
    last = bundle[-1]

    bundle_bytes = sum(_estimate_msg_bytes(m) for m in bundle)
    if bundle_bytes + _estimate_msg_bytes(msg) >= max_bundle_mb * 1024 * 1024:
        return False

    if getattr(msg, "grouped_id", None) and getattr(last, "grouped_id", None) == msg.grouped_id:
        return True
    if len(bundle) >= max_bundle_msgs:
        return False

    if abs((msg.date - last.date).total_seconds()) > bundle_window_sec:
        return False

    msg_reply = _get_reply_root_id(msg)
    bundle_replies = [_get_reply_root_id(m) for m in bundle if _get_reply_root_id(m)]
    bundle_reply = bundle_replies[0] if bundle_replies else None
    bundle_ids = {m.id for m in bundle}

    if msg_reply and msg_reply in bundle_ids:
        return True
    if msg_reply or bundle_reply:
        return msg_reply == bundle_reply

    bundle_texts = [(m.raw_text or "").strip() for m in bundle if (m.raw_text or "").strip()]
    msg_text = (msg.raw_text or "").strip()
    if bundle_texts and msg_text:
        last_code = extract_refcode(bundle_texts[-1])
        msg_code = extract_refcode(msg_text)
        if last_code and msg_code and last_code.lower() == msg_code.lower():
            return True

    # A text-only caption header immediately preceding captionless media always belongs together
    bundle_has_media = any(_has_downloadable_media(m) for m in bundle)
    if bundle_texts and not bundle_has_media and _has_downloadable_media(msg) and not msg_text:
        return True

    if caption_at_end and not bundle_texts:
        return True
    if not caption_at_end and not msg_text:
        return True
    return False


@asynccontextmanager
async def _download_slot(sem, limits, dc):
    # A file queued behind a throttled DC must not occupy a global worker.
    # A gate may have been installed or shrunk during global admission.
    while True:
        gate = limits.serial_files.get(dc)
        async with (gate or nullcontext()):
            async with sem:
                if gate is not limits.serial_files.get(dc):
                    continue
                yield gate
                return


class TelegramProvider(BaseSiteProvider):
    """Built-in provider managing multi-channel Telegram syncing, enrichment, and backfills."""

    def get_schema(self) -> ProviderSchema:
        return ProviderSchema(
            site_key="telegram",
            display_name="Telegram Channels",
            icon="✈️",
            description="Download posts from Telegram channels, pull missing creator tags, and fix archive links.",
            provider_type="builtin",
            base_url="https://t.me",
            auth=AuthSchema(
                supports_cookies=False,
                cookies_primary=False,
                cookies_help="Use Connect Telegram to set up your shared session.",
                login_fields=[],
                supports_test_login=True,
            ),
            params=[
                FieldSchema(
                    key="action",
                    label="Operation",
                    type="select",
                    default="sync_channel",
                    help="Sync a channel, download individual post links, or run maintenance.",
                    options=[
                        {"value": "sync_channel", "label": "Sync New Messages from Source Channel"},
                        {"value": "download_links", "label": "Download Individual Post Links"},
                        {"value": "enrich_catalog", "label": "Enrich Metadata from Catalog Channel"},
                        {"value": "backfill_links", "label": "Fix Missing Backup Channel Links"},
                        {"value": "backfill_thumbs", "label": "Backfill Preview Thumbnails for Older Posts"},
                        {"value": "mirror_backfill", "label": "Mirror Existing Archives to Second Backup Channel"},
                    ],
                ),
                FieldSchema(
                    key="links", type="textarea", label="Telegram post links",
                    placeholder="https://t.me/channel/123\nhttps://t.me/c/1234567890/456",
                    help="One post or comment link per line. Already archived messages are skipped. Channel sync positions are unchanged.",
                ),
                FieldSchema(
                    key="include_album", type="boolean", label="Include full album", default=True,
                    help="Download all media in the linked album. Add ?single to a link to get only that message.",
                ),
                FieldSchema(
                    key="channel_id",
                    label="Source Channel ID",
                    type="number",
                    default="",
                    help="Which channel to download from. Pick a channel by name on the right instead of typing numbers.",
                ),
                FieldSchema(
                    key="smart_ai_assist",
                    label="Smart AI Assist",
                    type="boolean",
                    default=True,
                    advanced=False,
                    help="Automatically learns each channel's layout once using AI to keep creator names clean. Falls back cleanly if AI is off.",
                ),
                FieldSchema(
                    key="skip_promo_chatter",
                    label="Skip Promo & Chatter",
                    type="boolean",
                    default=True,
                    advanced=False,
                    help="Automatically skips join notices, stickers, short chatter replies, and promo ads while keeping real media.",
                ),
                FieldSchema(
                    key="catalog_channel_id",
                    label="Catalog Channel ID",
                    type="number",
                    default="",
                    advanced=True,
                    help="Optional. Only fill this in if this channel has a separate index channel with extra tags/names. Leave blank for normal channels.",
                ),
                FieldSchema(
                    key="caption_at_end",
                    label="Caption at End of Multi-Album Set",
                    type="boolean",
                    default=True,
                    advanced=True,
                    help="Turn on if the channel posts photos first and puts the title/description on the last message.",
                ),
                FieldSchema(
                    key="fetch_comments",
                    label="Fetch Linked Channel Comments",
                    type="boolean",
                    default=True,
                    advanced=True,
                    help="Also downloads extra photos or info posted in the channel's comment section.",
                ),
                FieldSchema(
                    key="concurrent_downloads",
                    label="Concurrent Download Workers",
                    type="number",
                    default=4,
                    advanced=True,
                    help="How many files to download at once. Higher is faster, but 4 is the safest default.",
                ),
            ],
            supports_ai_mode=False,
            default_destination="telegram",
        )

    def validate_params(self, params: dict[str, Any]) -> None:
        if params.get("action") == "download_links":
            raw = params.get("links")
            if not isinstance(raw, (str, list)) or (isinstance(raw, list) and not all(isinstance(x, str) for x in raw)):
                raise ValueError("Provide Telegram links as text or a list of strings.")
            if not parse_lines(raw):
                raise ValueError("Paste at least one Telegram post link.")
            if not isinstance(params.get("include_album", True), bool):
                raise ValueError("Include full album must be a boolean.")
        elif params.get("links"):
            raise ValueError("Choose Download Individual Post Links to download links.")

    def validate_auth(self, creds: dict[str, Any] | None) -> dict[str, Any]:
        return {
            "configured": None,
            "valid": None,
            "summary": "Shared session",
            "cookie_meta": {},
        }

    async def test_login(self, creds: dict[str, Any] | None, client: Any) -> dict[str, Any]:
        return {
            "ok": True,
            "message": "Telegram session is managed by TelegramSessionManager.",
        }

    async def run_job(
        self,
        ctx: JobContext,
        params: dict[str, Any],
        creds: dict[str, Any] | None,
    ) -> list[StagedBundle]:
        self.validate_params(params)
        action = str(params.get("action") or "sync_channel")
        if action == "download_links":
            return await self._run_post_links(ctx, params)
        if action == "backfill_links":
            return await self._run_backfill(ctx)
        if action == "backfill_thumbs":
            return await self._run_backfill_thumbs(ctx, force=bool(params.get("force", False)))
        if action == "mirror_backfill":
            return await self._run_mirror_backfill(ctx)
        if action == "enrich_catalog":
            catalog_id = int(params.get("catalog_channel_id") or ctx.settings.catalog_channel)
            return await self._run_enrich_catalog(ctx, catalog_id)
        return await self._run_sync_channel(ctx, params)

    async def _run_mirror_backfill(self, ctx: JobContext) -> list[StagedBundle]:
        await ctx.log("Starting resumable server-side mirror backfill (hide sender)...")
        async with ctx.tg_manager.acquire() as client:
            await run_mirror_backfill(
                client,
                ctx.settings,
                ctx.db,
                log_cb=ctx.log,
                progress_cb=ctx.emit_progress,
                check_control=ctx.check_control,
            )
        return []

    async def _run_backfill_thumbs(self, ctx: JobContext, *, force: bool = False) -> list[StagedBundle]:
        await ctx.log("Starting fast-path Telegram thumbnail backfill (thumbs only, no .7z downloads)...")
        async with ctx.tg_manager.acquire() as client:
            await backfill_telegram_thumbnails(
                client,
                ctx.settings,
                ctx.db,
                force=force,
                log_cb=ctx.log,
                progress_cb=ctx.emit_progress,
                check_control=ctx.check_control,
            )
        return []

    async def _run_backfill(self, ctx: JobContext) -> list[StagedBundle]:
        await ctx.log("Starting Telegram Backup Channel link backfill...")
        async with ctx.tg_manager.acquire() as client:
            rep = await backfill_backup_links(
                client, ctx.db, ctx.settings.backup_channel, dry_run=False
            )
        await ctx.log(
            f"Backfill complete: scanned {rep.messages_scanned} msgs, matched {rep.matched_volumes}, updated {rep.updated_volumes}."
        )
        await ctx.emit_progress(
            {
                "stage": "done",
                "messages_scanned": rep.messages_scanned,
                "matched_volumes": rep.matched_volumes,
                "updated_volumes": rep.updated_volumes,
            }
        )
        return []

    async def _run_enrich_catalog(self, ctx: JobContext, catalog_id: int) -> list[StagedBundle]:
        await ctx.log(f"Scanning catalog channel {catalog_id} for reference codes & hashtags...")
        refcode_map: dict[str, dict[str, str]] = {}
        msg_count = 0

        async with ctx.tg_manager.acquire() as client:
            try:
                entity = await client.get_input_entity(catalog_id)
            except ValueError:
                await client.get_dialogs()
                entity = await client.get_input_entity(catalog_id)

            async for msg in client.iter_messages(entity):
                await ctx.check_control()
                msg_count += 1
                text = (msg.raw_text or "").strip()
                if not text:
                    continue
                codes = extract_refcode_codes(text)
                if not codes:
                    continue
                parsed = parse_catalog_post(text)
                for code in codes:
                    key = code.lower()
                    if key not in refcode_map or len(parsed["catalog_caption"]) > len(
                        refcode_map[key]["catalog_caption"]
                    ):
                        refcode_map[key] = parsed
                if msg_count % 250 == 0:
                    await ctx.log(f"  Scanned {msg_count} catalog messages ({len(refcode_map)} codes)...")

        updated_rows = ctx.db.apply_catalog_enrichment(refcode_map)
        export_master_index_csv(ctx.db, ctx.settings.index_csv_path)
        await ctx.log(
            f"Catalog enrichment complete: {len(refcode_map)} reference codes mapped, {updated_rows} archive rows updated."
        )
        await ctx.emit_progress(
            {
                "stage": "done",
                "catalog_messages": msg_count,
                "codes_mapped": len(refcode_map),
                "rows_updated": updated_rows,
            }
        )
        return []

    @staticmethod
    def _has_ai_ready(ctx: JobContext) -> bool:
        if ctx.ai_client is not None:
            return True
        from app.ai_client import resolve_ai_config

        ai_cfg = resolve_ai_config(ctx.settings, ctx.db)
        return ai_cfg.provider == "ollama" or bool(ai_cfg.api_key)

    @staticmethod
    async def _archive_bundles(ctx: JobContext, client: Any, bundles: list[StagedBundle]) -> None:
        """Commit exact message refs without writing a channel or job cursor."""
        if ctx.destination == "telegram":
            await pack_upload_and_record(
                job_id=ctx.job_id,
                settings=ctx.settings,
                db=ctx.db,
                tg_manager=ctx.tg_manager,
                staging_dir=ctx.staging_dir,
                archive_dir=ctx.archive_dir,
                bundles=bundles,
                log_cb=ctx.log,
                progress_cb=ctx.emit_progress,
                check_control=ctx.check_control,
                client=client,
                upload_lock=ctx.upload_lock,
                activity_cb=getattr(ctx, "report_transfer", None),
            )
        else:
            await asyncio.to_thread(
                save_local_bundles,
                settings=ctx.settings,
                db=ctx.db,
                bundles=bundles,
            )

    async def _run_post_links(self, ctx: JobContext, params: dict[str, Any]) -> list[StagedBundle]:
        links = parse_lines(params["links"])
        include_album = params.get("include_album", True)
        workers = int(params.get("concurrent_downloads") or ctx.settings.concurrent_downloads)
        sem = asyncio.Semaphore(max(1, min(8, workers)))
        expanded: dict[tuple[int, int], set[int]] = {}
        entities: dict[str | int, Any] = {}
        aliases = ctx.db.load_creator_alias_map()
        errors = skipped = archived = 0
        fast_dl = FastTelegramDownloader(
            concurrent_files=max(1, min(8, workers)),
            connections_per_file=ctx.settings.tg_fast_download_connections,
            min_file_bytes=int(ctx.settings.tg_fast_download_min_mb * 1024 * 1024),
            log_cb=ctx.log,
        )
        try:
            async with ctx.tg_manager.acquire() as client:
                for index, raw in enumerate(links, 1):
                    await ctx.check_control()
                    check_disk_guard_or_raise(ctx.settings)
                    label = f"[Link {index}/{len(links)}]"
                    await ctx.emit_progress({"stage": "resolving", "link_index": index, "links_total": len(links)})
                    try:
                        link = parse_telegram_post_link(raw)
                        label += f" {link.peer}/{link.message_id}"
                        if link.comment_id:
                            label += f" comment {link.comment_id}"
                        post = await _resolve_post_link(client, link, entities)
                        if not _has_downloadable_media(post.message):
                            raise ValueError("No downloadable photo or document")
                        group = getattr(post.message, "grouped_id", None)
                        album = (post.chat_id, group) if group and include_album and not link.single else None
                        if album and post.message.id in expanded.get(album, set()):
                            skipped += 1
                            await ctx.log(f"{label} Skipped duplicate album.")
                            continue
                        media = await _album_members(client, post) if album else [post.message]
                    except JobControlError:
                        raise
                    except Exception as exc:
                        if isinstance(exc, OSError) and exc.errno == errno.ENOSPC:
                            raise
                        errors += 1
                        await ctx.log(f"{label} Cannot resolve link ({type(exc).__name__}): {exc}")
                        continue

                    # Only resolution errors are isolated. A transfer or commit failure must stop
                    # the wave so that partial staging never enters the next link's archive.
                    existing = ctx.db.archived_telegram_ids(post.chat_id, [m.id for m in media])
                    pending = [m for m in media if m.id not in existing]
                    if album:
                        expanded.setdefault(album, set()).update(m.id for m in media)
                    if not pending:
                        skipped += 1
                        await ctx.log(f"{label} Already archived; skipped.")
                        continue
                    await ctx.log(f"{label} Downloading {len(pending)} file(s), {len(existing)} already archived.")
                    await ctx.emit_progress({"stage": "downloading", "files_total": len(pending), "files_done": 0})
                    await self._archive_link_media(
                        ctx, client, sem, fast_dl, link, post, pending, aliases, media[0].id
                    )
                    archived += len(pending)
                    await ctx.log(f"{label} Archived {len(pending)} file(s).")
        finally:
            await fast_dl.close()

        await ctx.log(f"Telegram links: {archived} files archived, {skipped} links skipped, {errors} errors.")
        await ctx.emit_progress({"stage": "done", "links_failed": errors, "links_skipped": skipped,
                                 "media_archived": archived})
        if errors == len(links):
            raise RuntimeError("No Telegram links could be resolved. See per-link errors in the job log.")
        return []

    async def _archive_link_media(
        self, ctx: JobContext, client: Any, sem: asyncio.Semaphore, fast_dl: FastTelegramDownloader,
        link: TelegramPostLink, post: _ResolvedPost, media: list[Any], aliases: dict[str, str], album_start: int,
    ) -> None:
        config = ctx.db.get_telegram_channel(post.channel_id) or {}
        is_comment = link.comment_id is not None

        async def resolve_parent(_client: Any, parent_id: int):
            return "", ctx.db.get_thread_parent_meta(post.channel_id, parent_id)

        # Keep each link independent for cleanup, retries and exact source attribution.
        cap = ctx.settings.max_bundle_mb * 1024**2
        batch_target = ctx.settings.max_batch_mb * 1024**2
        chunks: list[list[Any]] = [[]]
        size = 0
        for msg in media:
            estimate = _estimate_msg_bytes(msg)
            if estimate > cap:
                raise RuntimeError(f"Telegram message {msg.id} exceeds the archive bundle limit.")
            if chunks[-1] and (
                size + estimate > cap or size >= batch_target
                or len(chunks[-1]) >= min(ctx.settings.max_bundle_msgs, ctx.settings.wave_max_files)
            ):
                chunks.append([])
                size = 0
            chunks[-1].append(msg)
            size += estimate

        for chunk in chunks:
            await ctx.check_control()
            check_disk_guard_or_raise(ctx.settings)
            item = dict(bundle=chunk, checkpoint_id=0, is_comment=is_comment,
                        parent_id=link.message_id if is_comment else None, parent_text=post.parent_text)
            bundles = await self._download_wave(
                ctx, client, sem, post.channel_id, [item], {}, {}, resolve_parent,
                channel_username=post.username, linked_chat_id=post.chat_id if is_comment else None,
                channel_profile=config.get("ai_profile"), channel_rule_profile=config.get("rule_profile"),
                alias_map=aliases, fast_dl=fast_dl,
            )
            for bundle in bundles:
                if is_comment:
                    parent_url, _ = build_source_post_links("telegram", post.channel_id, link.message_id, post.username)
                    bundle.source_url = f"{parent_url}?comment={bundle.first_msg_id}"
                elif bundle.set_group_key == f"tg:{post.channel_id}:{bundle.first_msg_id}":
                    # Keep split album parts together, including after a partial commit and retry.
                    bundle.set_group_key = f"tg:{post.channel_id}:{album_start}"
            await ctx.check_control()
            await self._archive_bundles(ctx, client, bundles)

    async def _run_sync_channel(self, ctx: JobContext, params: dict[str, Any]) -> list[StagedBundle]:
        channel_id = int(params.get("channel_id") or ctx.settings.source_channel)
        ch_cfg = ctx.db.get_telegram_channel(channel_id)
        channel_username = str((ch_cfg or {}).get("username") or "").strip().lstrip("@")
        if not channel_username:
            for dlg in ctx.db.list_telegram_dialogs().get("dialogs", []):
                if int(dlg.get("channel_id") or 0) == channel_id and dlg.get("username"):
                    channel_username = str(dlg["username"]).strip().lstrip("@")
                    break

        ckpt = dict(getattr(ctx, "checkpoint", None) or (ctx.db.get_job_checkpoint(ctx.job_id) if ctx.db else {}) or {})
        # The channel cursor is written only after archive commit. A stale job
        # checkpoint must never override a manual rewind or another channel.
        last_msg_id = int(ch_cfg["last_msg_id"]) if ch_cfg else 0
        caption_at_end = bool(
            params.get("caption_at_end")
            if "caption_at_end" in params
            else (ch_cfg["caption_at_end"] if ch_cfg else ctx.settings.caption_at_end)
        )
        fetch_comments = bool(
            params.get("fetch_comments")
            if "fetch_comments" in params
            else (ch_cfg["fetch_comments"] if ch_cfg else ctx.settings.fetch_channel_comments)
        )
        smart_ai_assist = bool(
            params.get("smart_ai_assist")
            if "smart_ai_assist" in params
            else (bool(ch_cfg["smart_ai_assist"]) if ch_cfg and "smart_ai_assist" in ch_cfg else True)
        )
        skip_promo_chatter = bool(
            params.get("skip_promo_chatter")
            if "skip_promo_chatter" in params
            else (bool(ch_cfg["skip_promo_chatter"]) if ch_cfg and "skip_promo_chatter" in ch_cfg else True)
        )
        concurrent_dl = max(
            1,
            min(
                8,
                int(
                    params.get("concurrent_downloads")
                    or (ch_cfg["concurrent_downloads"] if ch_cfg else ctx.settings.concurrent_downloads)
                ),
            ),
        )

        parent_cache = ctx.db.get_parent_cache_map(channel_id)
        clean_dir(ctx.staging_dir)
        sem = asyncio.Semaphore(concurrent_dl)

        max_batch_bytes = max(1, int(ctx.settings.max_batch_mb)) * 1024 * 1024
        wave_target_bytes = min(max_batch_bytes, max(1, int(ctx.settings.wave_target_mb)) * 1024 * 1024)

        await ctx.log(
            f"Syncing Telegram channel {channel_id} after msg ID {last_msg_id} "
            f"(workers={concurrent_dl}, caption_at_end={caption_at_end}, comments={fetch_comments}, "
            f"smart_ai={smart_ai_assist}, filter_noise={skip_promo_chatter})"
        )

        pending_bundles: list[StagedBundle] = []
        wave_items: list[dict[str, Any]] = []
        wave_est_bytes = 0
        wave_file_count = 0
        safe_checkpoint_id = last_msg_id
        feed_high_water = last_msg_id
        new_parent_entries: dict[str, str] = {}
        channel_profile: dict[str, Any] = dict((ch_cfg or {}).get("ai_profile") or {})
        channel_rule_profile: dict[str, Any] | None = (ch_cfg or {}).get("rule_profile")
        alias_map: dict[str, str] = ctx.db.load_creator_alias_map()
        linked_chat_id: int | None = (
            int(ch_cfg["linked_chat_id"]) if ch_cfg and ch_cfg.get("linked_chat_id") else None
        )
        staged_msg_keys: set[tuple[int, int]] = set()
        archived_msg_keys: set[tuple[int, int]] = ctx.db.get_archived_telegram_msg_keys(
            channel_id, linked_chat_id or 0
        )
        sync_stats = {
            "media_kept": 0,
            "chatter_skipped": 0,
            "promo_skipped": 0,
            "dups_skipped": 0,
            "batches_flushed": int(ckpt.get("batches_flushed") or 0) if ckpt.get("channel_id") == channel_id else 0,
        }
        fast_dl = FastTelegramDownloader(
            concurrent_files=concurrent_dl,
            connections_per_file=ctx.settings.tg_fast_download_connections,
            min_file_bytes=int(ctx.settings.tg_fast_download_min_mb * 1024 * 1024),
            log_cb=ctx.log,
        )
        session_home_dc: int | None = None
        seen_media_dcs: set[int] = set()

        async def _commit_pending_bundles(client: Any | None = None) -> None:
            nonlocal safe_checkpoint_id
            if not pending_bundles:
                return
            await self._archive_bundles(ctx, client, pending_bundles)

            for b in pending_bundles:
                for chat_id_r, mid_r, _pid_r, _ic_r in b.archived_msg_refs:
                    k = (int(chat_id_r), int(mid_r))
                    archived_msg_keys.add(k)
                    staged_msg_keys.discard(k)

            safe_checkpoint_id = max(safe_checkpoint_id, max(b.checkpoint_id for b in pending_bundles))
            ctx.db.upsert_telegram_channel(
                channel_id=channel_id,
                last_msg_id=safe_checkpoint_id,
                caption_at_end=caption_at_end,
                fetch_comments=fetch_comments,
                concurrent_downloads=concurrent_dl,
                username=channel_username,
                smart_ai_assist=smart_ai_assist,
                skip_promo_chatter=skip_promo_chatter,
                linked_chat_id=linked_chat_id,
            )
            ctx.db.save_parent_cache_entries(channel_id, new_parent_entries)
            new_parent_entries.clear()
            pending_bundles.clear()
            sync_stats["batches_flushed"] += 1
            tg_ckpt = {
                "provider": "telegram",
                "channel_id": channel_id,
                "last_msg_id": safe_checkpoint_id,
                "batches_flushed": sync_stats["batches_flushed"],
            }
            if ctx.save_checkpoint:
                await ctx.save_checkpoint(tg_ckpt)
            elif ctx.db:
                ctx.db.update_job_checkpoint(ctx.job_id, tg_ckpt)

        async def resolve_parent(client: Any, parent_id: int) -> tuple[str, dict[str, str] | None]:
            key = str(parent_id)
            db_meta = ctx.db.get_thread_parent_meta(channel_id, parent_id)
            if key in parent_cache and parent_cache[key]:
                return parent_cache[key], db_meta
            try:
                pmsg = await run_with_retry(client.get_messages, entity_or_id, ids=parent_id)
            except Exception:
                pmsg = None
            text = ""
            if pmsg:
                text = (pmsg.raw_text or "").strip()
                if not text and getattr(pmsg, "grouped_id", None):
                    neighbor_ids = list(range(max(1, parent_id - 9), parent_id + 10))
                    try:
                        neighbors = await run_with_retry(
                            client.get_messages, entity_or_id, ids=neighbor_ids
                        )
                        for n in neighbors or []:
                            if n and n.grouped_id == pmsg.grouped_id:
                                ntxt = (n.raw_text or "").strip()
                                if ntxt:
                                    text = ntxt
                                    break
                    except Exception:
                        pass
            if not text and db_meta:
                text = db_meta.get("caption") or db_meta.get("catalog_caption") or ""
            parent_cache[key] = text
            new_parent_entries[key] = text
            return text, db_meta

        async def flush_wave(client: Any) -> None:
            nonlocal wave_items, wave_est_bytes, wave_file_count
            if not wave_items:
                return
            check_disk_guard_or_raise(ctx.settings)
            await ctx.check_control()
            wave_dcs = collect_wave_media_dcs([m for item in wave_items for m in item["bundle"]])
            if wave_dcs and not set(wave_dcs).issubset(seen_media_dcs):
                seen_media_dcs.update(wave_dcs)
                remember_wave(ctx.db, session_home_dc, channel_id, seen_media_dcs)
                cross_dc = any(session_home_dc and d != session_home_dc for d in wave_dcs)
                await ctx.log(
                    f"[Perf] Channel Media DC(s)={sorted(seen_media_dcs)} vs Home DC={session_home_dc or '?'} "
                    f"(cross_dc={cross_dc})"
                )
            bundles = await self._download_wave(
                ctx,
                client,
                sem,
                channel_id,
                wave_items,
                parent_cache,
                new_parent_entries,
                resolve_parent,
                channel_username=channel_username,
                channel_profile=channel_profile,
                channel_rule_profile=channel_rule_profile,
                alias_map=alias_map,
                linked_chat_id=linked_chat_id,
                fast_dl=fast_dl,
            )
            pending_bundles.extend(bundles)
            sync_stats["media_kept"] += sum(b.file_count for b in bundles)
            wave_items = []
            wave_est_bytes = 0
            wave_file_count = 0

            staged_bytes = await asyncio.to_thread(folder_size_bytes, ctx.staging_dir)
            # Thread boundaries and wave estimates only schedule downloads.
            # All DCs share the staged batch until the threshold or feed drain.
            if staged_bytes >= max_batch_bytes:
                await _commit_pending_bundles(client=client)

        async def queue_item(
            client: Any,
            bundle: list[Any],
            checkpoint_id: int,
            is_comment: bool = False,
            parent_id: int | None = None,
            parent_text: str = "",
            parent_meta: dict[str, str] | None = None,
        ) -> None:
            nonlocal wave_est_bytes, wave_file_count
            bundle_est = sum(_estimate_msg_bytes(m) for m in bundle)
            if wave_items and (wave_est_bytes + bundle_est) >= ctx.settings.max_bundle_mb * 1024 * 1024:
                await flush_wave(client)
            wave_items.append(
                {
                    "bundle": bundle,
                    "checkpoint_id": checkpoint_id,
                    "is_comment": is_comment,
                    "parent_id": parent_id,
                    "parent_text": parent_text,
                    "parent_meta": parent_meta,
                }
            )
            wave_est_bytes += bundle_est
            wave_file_count += sum(1 for m in bundle if _has_downloadable_media(m))
            if wave_est_bytes >= wave_target_bytes or wave_file_count >= ctx.settings.wave_max_files:
                await flush_wave(client)

        entity_or_id: Any = channel_id
        try:
          async with ctx.tg_manager.acquire() as client:
            session_home_dc = get_session_dc_id(client)
            cryptg_state = "ACTIVE" if is_cryptg_active() else "MISSING (slow Python AES)"
            mode_desc = (
                f"up to {fast_dl.connections_per_file} senders/file (>{ctx.settings.tg_fast_download_min_mb:g} MB, 512 KB chunks, pool<={fast_dl.max_total_senders})"
                if fast_dl.connections_per_file > 1
                else "disabled (sequential download_media)"
            )
            ul_conns = max(1, min(8, int(getattr(ctx.settings, "tg_fast_upload_connections", 4))))
            ul_min_mb = float(getattr(ctx.settings, "tg_fast_upload_min_mb", 10.0))
            ul_desc = (
                f"{ul_conns} senders/vol (>{ul_min_mb:g} MB, 512 KB parts)"
                if ul_conns > 1
                else "disabled (sequential send_file)"
            )
            await ctx.log(
                f"[Perf] cryptg AES-IGE={cryptg_state} | Session Home DC={session_home_dc or '?'} | "
                f"Fast Parallel DL={mode_desc} | Fast Parallel UL={ul_desc}"
            )
            try:
                entity = await asyncio.wait_for(client.get_input_entity(channel_id), timeout=30.0)
            except ValueError:
                await asyncio.wait_for(client.get_dialogs(), timeout=30.0)
                entity = await asyncio.wait_for(client.get_input_entity(channel_id), timeout=30.0)
            entity_or_id = entity

            fetched_title = str((ch_cfg or {}).get("title") or "").strip()
            if hasattr(client, "get_entity"):
                try:
                    full_entity = await asyncio.wait_for(client.get_entity(channel_id), timeout=20.0)
                    fetched_uname = str(getattr(full_entity, "username", "") or "").strip().lstrip("@")
                    fetched_title = str(getattr(full_entity, "title", "") or fetched_title).strip()
                    if fetched_uname or fetched_title:
                        channel_username = fetched_uname
                        ctx.db.upsert_telegram_channel(
                            channel_id=channel_id,
                            title=fetched_title,
                            role=(ch_cfg["role"] if ch_cfg else "source"),
                            last_msg_id=None,
                            caption_at_end=caption_at_end,
                            fetch_comments=fetch_comments,
                            concurrent_downloads=concurrent_dl,
                            username=channel_username,
                            smart_ai_assist=smart_ai_assist,
                            skip_promo_chatter=skip_promo_chatter,
                        )
                except Exception:
                    pass

            if ctx.update_metadata and (fetched_title or channel_username):
                meta_upd: dict[str, Any] = {}
                if fetched_title:
                    meta_upd["channel_title"] = fetched_title
                if channel_username:
                    meta_upd["channel_username"] = channel_username
                await ctx.update_metadata(meta_upd)

            if linked_chat_id is None:
                linked_chat_id = await resolve_linked_chat_id(client, entity)
                if linked_chat_id:
                    archived_msg_keys |= ctx.db.get_archived_telegram_msg_keys(linked_chat_id)

            # Zero-AI live sync: use cached/local rules & deterministic heuristics only ($0/post).
            if channel_rule_profile and channel_rule_profile.get("enabled"):
                await ctx.log(
                    f"[Rules] Local channel rules enabled (reply_behavior={channel_rule_profile.get('reply_thread_behavior', 'default')}, "
                    f"strategy={channel_rule_profile.get('hashtag_strategy', 'first_non_generic')}, aliases={len(alias_map)})"
                )
            elif channel_profile:
                await ctx.log(
                    f"[Smart Profile] {channel_profile.get('channel_pattern', 'direct_media')} "
                    f"({channel_profile.get('source', 'cached')}): {channel_profile.get('summary', '')}"
                )
            else:
                channel_profile = _build_deterministic_profile(
                    [],
                    {},
                    title=fetched_title,
                    is_group=bool(getattr(entity, "megagroup", False)),
                    linked_chat_id=linked_chat_id,
                )

            current_bundle: list[Any] = []

            async def _flush_main_bundle() -> None:
                nonlocal current_bundle, safe_checkpoint_id
                if not current_bundle:
                    return
                processed_id = await self._process_main_bundle(
                    ctx,
                    client,
                    entity,
                    channel_id,
                    current_bundle,
                    safe_checkpoint_id,
                    fetch_comments,
                    parent_cache,
                    new_parent_entries,
                    queue_item,
                    flush_wave,
                    pending_bundles=pending_bundles,
                    channel_profile=channel_profile,
                    channel_rule_profile=channel_rule_profile,
                    alias_map=alias_map,
                    linked_chat_id=linked_chat_id,
                    skip_promo_chatter=skip_promo_chatter,
                    smart_ai_assist=smart_ai_assist,
                    archived_msg_keys=archived_msg_keys,
                    staged_msg_keys=staged_msg_keys,
                    sync_stats=sync_stats,
                )
                # A nested wave may already have committed while processing.
                safe_checkpoint_id = max(safe_checkpoint_id, processed_id)
                current_bundle = []

            async for msg in client.iter_messages(entity, min_id=last_msg_id, reverse=True):
                await ctx.check_control()
                feed_high_water = max(feed_high_water, int(msg.id))
                msg_chat_id = get_msg_chat_id(msg, fallback_chat_id=channel_id)
                key = (msg_chat_id, int(msg.id))

                if key in archived_msg_keys or key in staged_msg_keys:
                    sync_stats["dups_skipped"] += 1
                    has_replies = fetch_comments and int(getattr(getattr(msg, "replies", None), "replies", 0) or 0) > 0
                    if has_replies:
                        await _flush_main_bundle()
                        processed_id = await self._process_main_bundle(
                            ctx,
                            client,
                            entity,
                            channel_id,
                            [msg],
                            safe_checkpoint_id,
                            fetch_comments,
                            parent_cache,
                            new_parent_entries,
                            queue_item,
                            flush_wave,
                            pending_bundles=pending_bundles,
                            channel_profile=channel_profile,
                            channel_rule_profile=channel_rule_profile,
                            alias_map=alias_map,
                            linked_chat_id=linked_chat_id,
                            skip_promo_chatter=skip_promo_chatter,
                            smart_ai_assist=smart_ai_assist,
                            archived_msg_keys=archived_msg_keys,
                            staged_msg_keys=staged_msg_keys,
                            sync_stats=sync_stats,
                            main_already_archived=True,
                        )
                        safe_checkpoint_id = max(safe_checkpoint_id, processed_id)
                    continue

                cls, _reason = classify_telegram_message(
                    msg,
                    is_comment=False,
                    channel_id=channel_id,
                    linked_chat_id=linked_chat_id,
                    profile=channel_profile,
                    rule_profile=channel_rule_profile,
                    skip_promo_chatter=skip_promo_chatter,
                )
                if cls != "keep":
                    if cls == "promo_ad":
                        sync_stats["promo_skipped"] += 1
                        await _flush_main_bundle()
                    else:
                        sync_stats["chatter_skipped"] += 1
                    continue

                if should_merge_telegram_bundle(
                    current_bundle,
                    msg,
                    max_bundle_mb=ctx.settings.max_bundle_mb,
                    max_bundle_msgs=ctx.settings.max_bundle_msgs,
                    bundle_window_sec=ctx.settings.bundle_window_sec,
                    caption_at_end=caption_at_end,
                ):
                    current_bundle.append(msg)
                    continue

                await _flush_main_bundle()
                if key in archived_msg_keys or key in staged_msg_keys:
                    sync_stats["dups_skipped"] += 1
                    continue
                current_bundle = [msg]

            await _flush_main_bundle()
            await flush_wave(client)
        finally:
          await fast_dl.close()

        # Only a fully drained feed can advance past trailing filtered or
        # previously archived posts. Reply IDs belong to a separate sequence.
        safe_checkpoint_id = max(safe_checkpoint_id, feed_high_water)
        if pending_bundles:
            await _commit_pending_bundles(client=None)
        elif safe_checkpoint_id > last_msg_id:
            ctx.db.upsert_telegram_channel(
                channel_id=channel_id,
                last_msg_id=safe_checkpoint_id,
                caption_at_end=caption_at_end,
                fetch_comments=fetch_comments,
                concurrent_downloads=concurrent_dl,
                username=channel_username,
                smart_ai_assist=smart_ai_assist,
                skip_promo_chatter=skip_promo_chatter,
                linked_chat_id=linked_chat_id,
            )
            ctx.db.save_parent_cache_entries(channel_id, new_parent_entries)
            if ctx.save_checkpoint:
                await ctx.save_checkpoint({"provider": "telegram", "channel_id": channel_id,
                                           "last_msg_id": safe_checkpoint_id,
                                           "batches_flushed": sync_stats["batches_flushed"]})

        if (
            sync_stats["media_kept"]
            or sync_stats["chatter_skipped"]
            or sync_stats["promo_skipped"]
            or sync_stats["dups_skipped"]
        ):
            await ctx.log(
                f"Channel {channel_id} sync summary: {sync_stats['media_kept']} files archived, "
                f"{sync_stats['chatter_skipped']} chatter/service skipped, "
                f"{sync_stats['promo_skipped']} promo/ads skipped, "
                f"{sync_stats['dups_skipped']} duplicates skipped."
            )
        else:
            await ctx.log(f"Channel {channel_id} is up to date after msg ID {last_msg_id}.")

        return []

    async def _process_main_bundle(
        self,
        ctx: JobContext,
        client: Any,
        entity: Any,
        channel_id: int,
        bundle: list[Any],
        safe_checkpoint_id: int,
        fetch_comments: bool,
        parent_cache: dict[str, str],
        new_parent_entries: dict[str, str],
        queue_item: Any,
        flush_wave: Any,
        *,
        pending_bundles: list[StagedBundle],
        channel_profile: dict[str, Any] | None,
        channel_rule_profile: dict[str, Any] | None = None,
        alias_map: dict[str, str] | None = None,
        linked_chat_id: int | None = None,
        skip_promo_chatter: bool = True,
        smart_ai_assist: bool = True,
        archived_msg_keys: set[tuple[int, int]] | None = None,
        staged_msg_keys: set[tuple[int, int]] | None = None,
        sync_stats: dict[str, int] | None = None,
        main_already_archived: bool = False,
    ) -> int:
        archived_msg_keys = archived_msg_keys if archived_msg_keys is not None else set()
        staged_msg_keys = staged_msg_keys if staged_msg_keys is not None else set()
        sync_stats = sync_stats if sync_stats is not None else {
            "media_kept": 0, "chatter_skipped": 0, "promo_skipped": 0, "dups_skipped": 0, "batches_flushed": 0,
        }
        bundle_texts = []
        seen_txt: set[str] = set()
        for m in bundle:
            t = (getattr(m, "raw_text", None) or "").strip()
            if t and t not in seen_txt:
                seen_txt.add(t)
                bundle_texts.append(t)
        bundle_caption = "\n---\n".join(bundle_texts)

        db_parent = ctx.db.get_thread_parent_meta(channel_id, int(bundle[0].id))
        if main_already_archived and not bundle_caption and db_parent:
            bundle_caption = str(db_parent.get("caption") or db_parent.get("catalog_caption") or "").strip()
        if bundle_caption:
            for m in bundle:
                parent_cache[str(m.id)] = bundle_caption
                new_parent_entries[str(m.id)] = bundle_caption

        parsed_main = extract_smart_creator_metadata(
            bundle_caption,
            profile=channel_profile,
            rule_profile=channel_rule_profile,
            alias_map=alias_map,
        )
        if not main_already_archived and skip_promo_chatter and parsed_main["is_promo"]:
            sync_stats["promo_skipped"] += 1
            return max(safe_checkpoint_id, int(bundle[-1].id))

        comment_parents = []
        if fetch_comments:
            for m in bundle:
                if int(getattr(getattr(m, "replies", None), "replies", 0) or 0) > 0:
                    comment_parents.append(m)

        bundle_last_id = int(bundle[-1].id)

        if not comment_parents:
            if not main_already_archived:
                unarchived = [
                    m
                    for m in bundle
                    if (get_msg_chat_id(m, fallback_chat_id=channel_id), int(m.id))
                    not in (archived_msg_keys | staged_msg_keys)
                ]
                if unarchived:
                    for m in unarchived:
                        staged_msg_keys.add((get_msg_chat_id(m, fallback_chat_id=channel_id), int(m.id)))
                    await queue_item(client, unarchived, checkpoint_id=bundle_last_id)
            return max(safe_checkpoint_id, bundle_last_id) if main_already_archived else safe_checkpoint_id

        # Resolve canonical parent creator identity locally ($0 AI) BEFORE streaming replies so every thread batch inherits it
        raw_parent_creator_tag = (db_parent or {}).get("creator_name") or parsed_main["creator_name"]
        parent_creator_tag = resolve_alias_in_map(raw_parent_creator_tag, alias_map) if (alias_map and raw_parent_creator_tag) else raw_parent_creator_tag
        parent_tags = merge_tag_strings((db_parent or {}).get("all_tags") or "", parsed_main["all_tags"])
        if alias_map and parent_tags:
            parent_tags = rewrite_tags_with_aliases(parent_tags, alias_map)
        parent_refcode = (db_parent or {}).get("refcode_code") or extract_refcode(bundle_caption)
        parent_gk = (db_parent or {}).get("set_group_key") or (
            f"refcode:{parent_refcode.lower()}" if parent_refcode else f"tg:{channel_id}:{bundle[0].id}"
        )
        parent_ctx_src = (
            str((db_parent or {}).get("catalog_caption") or "").strip()
            or str(parsed_main.get("cleaned_caption") or "").strip()
            or bundle_caption
        )
        parent_context_title = " | ".join(
            ln.strip() for ln in parent_ctx_src.splitlines() if ln.strip()
        )[:240]

        thread_parent_meta = {
            "creator_name": parent_creator_tag,
            "all_tags": parent_tags,
            "refcode_code": parent_refcode,
            "set_group_key": parent_gk,
            "caption": bundle_caption,
            "catalog_caption": parent_context_title,
        }

        if not main_already_archived:
            unarchived_main = [
                m
                for m in bundle
                if (get_msg_chat_id(m, fallback_chat_id=channel_id), int(m.id)) not in archived_msg_keys
            ]
            if unarchived_main:
                for m in unarchived_main:
                    staged_msg_keys.add((get_msg_chat_id(m, fallback_chat_id=channel_id), int(m.id)))
                await queue_item(
                    client,
                    unarchived_main,
                    checkpoint_id=safe_checkpoint_id,
                    parent_meta=thread_parent_meta,
                )

        # Thread-first traversal: immediately download the full reply thread, flushing multi-GB threads across batches
        for pmsg in comment_parents:
            p_text = bundle_caption or (getattr(pmsg, "raw_text", None) or "").strip()
            cmt_bundle: list[Any] = []
            seen_targets = _comment_targets(f"{p_text} {parent_refcode}")
            scanned: list[tuple[int, int]] = []

            async def flush_scanned() -> None:
                if scanned:
                    await asyncio.to_thread(ctx.db.record_scanned_telegram_comments, channel_id, pmsg.id, scanned)
                    scanned.clear()

            expected_replies = int(getattr(getattr(pmsg, "replies", None), "replies", 0) or 0)
            t_scanned = 0
            t_kept = 0
            t_chatter = 0
            t_dups = 0
            t_label = parent_creator_tag or f"msg {pmsg.id}"
            last_log_t = time.monotonic()

            await ctx.log(
                f"Thread {t_label} (msg {pmsg.id}): scanning {expected_replies or 'all'} replies..."
            )
            try:
                async for cmsg in client.iter_messages(entity, reply_to=pmsg.id, reverse=True):
                    await ctx.check_control()
                    t_scanned += 1
                    c_chat_id = get_msg_chat_id(cmsg, fallback_chat_id=linked_chat_id or channel_id)
                    c_key = (c_chat_id, int(cmsg.id))

                    targets = _comment_targets(getattr(cmsg, "raw_text", None) or "")
                    if c_key in archived_msg_keys or c_key in staged_msg_keys:
                        seen_targets.update(targets)
                        t_dups += 1
                        sync_stats["dups_skipped"] += 1
                        continue

                    cls, _reason = classify_telegram_message(
                        cmsg,
                        is_comment=True,
                        channel_id=channel_id,
                        linked_chat_id=linked_chat_id,
                        profile=channel_profile,
                        rule_profile=channel_rule_profile,
                        skip_promo_chatter=skip_promo_chatter,
                    )
                    # Chatter filtering is optional. A kept caption alone must never
                    # create a standalone archive simply by inheriting the parent.
                    has_media = _has_downloadable_media(cmsg)
                    if not has_media and (cls != "keep" or not targets.difference(seen_targets)):
                        scanned.append(c_key)
                        archived_msg_keys.add(c_key)
                        if len(scanned) >= 256:
                            await flush_scanned()
                        if cls == "keep":
                            cls = "chatter"
                    if cls != "keep":
                        t_chatter += 1
                        if cls == "promo_ad":
                            sync_stats["promo_skipped"] += 1
                        else:
                            sync_stats["chatter_skipped"] += 1
                        if t_scanned % 50 == 0 or (time.monotonic() - last_log_t) >= 5.0:
                            last_log_t = time.monotonic()
                            tot_lbl = expected_replies or t_scanned
                            await ctx.log(
                                f"Thread {t_label} (msg {pmsg.id}): {t_scanned}/{tot_lbl} replies scanned, "
                                f"{t_kept} media kept, {t_chatter} chatter skipped"
                            )
                            await ctx.emit_progress(
                                {
                                    "stage": "sync_thread",
                                    "thread_label": t_label,
                                    "thread_msg_id": int(pmsg.id),
                                    "thread_replies_scanned": t_scanned,
                                    "thread_replies_total": tot_lbl,
                                    "thread_media_kept": t_kept,
                                    "thread_chatter_skipped": t_chatter,
                                }
                            )
                        continue

                    staged_msg_keys.add(c_key)
                    seen_targets.update(targets)
                    if has_media:
                        t_kept += 1

                    split_standalone_author = False
                    if (
                        cmt_bundle
                        and str((channel_rule_profile or {}).get("reply_thread_behavior") or "").lower() == "standalone"
                    ):
                        c_txt = (getattr(cmsg, "raw_text", None) or "").strip()
                        if c_txt:
                            c_creator_tag = extract_smart_creator_metadata(
                                c_txt,
                                profile=channel_profile,
                                rule_profile=channel_rule_profile,
                                alias_map=alias_map,
                            ).get("creator_name")
                            if c_creator_tag and c_creator_tag.lower() != (parent_creator_tag or "").lower():
                                split_standalone_author = True

                    if not split_standalone_author and should_merge_telegram_bundle(
                        cmt_bundle,
                        cmsg,
                        max_bundle_mb=ctx.settings.max_bundle_mb,
                        max_bundle_msgs=ctx.settings.max_bundle_msgs,
                        bundle_window_sec=ctx.settings.bundle_window_sec,
                        caption_at_end=ctx.settings.caption_at_end,
                    ):
                        cmt_bundle.append(cmsg)
                    else:
                        await queue_item(
                            client,
                            cmt_bundle,
                            checkpoint_id=safe_checkpoint_id,
                            is_comment=True,
                            parent_id=pmsg.id,
                            parent_text=p_text,
                            parent_meta=thread_parent_meta,
                        )
                        cmt_bundle = [cmsg]

                    if t_scanned % 50 == 0 or (time.monotonic() - last_log_t) >= 5.0:
                        last_log_t = time.monotonic()
                        tot_lbl = expected_replies or t_scanned
                        await ctx.log(
                            f"Thread {t_label} (msg {pmsg.id}): {t_scanned}/{tot_lbl} replies scanned, "
                            f"{t_kept} media kept, {t_chatter} chatter skipped"
                        )
                        await ctx.emit_progress(
                            {
                                "stage": "sync_thread",
                                "thread_label": t_label,
                                "thread_msg_id": int(pmsg.id),
                                "thread_replies_scanned": t_scanned,
                                "thread_replies_total": tot_lbl,
                                "thread_media_kept": t_kept,
                                "thread_chatter_skipped": t_chatter,
                            }
                        )

                await flush_scanned()
                if cmt_bundle:
                    await queue_item(
                        client,
                        cmt_bundle,
                        checkpoint_id=safe_checkpoint_id,
                        is_comment=True,
                        parent_id=pmsg.id,
                        parent_text=p_text,
                        parent_meta=thread_parent_meta,
                    )

                dup_note = f", {t_dups} already archived skipped" if t_dups else ""
                await ctx.log(
                    f"Thread {t_label} (msg {pmsg.id}): {t_scanned}/{expected_replies or t_scanned} replies scanned, "
                    f"{t_kept} media kept, {t_chatter} chatter skipped{dup_note}"
                )
            except MsgIdInvalidError:
                await flush_scanned()
            except (asyncio.CancelledError, JobControlError):
                raise
            except Exception as exc:
                if isinstance(exc, OSError) and exc.errno == errno.ENOSPC:
                    raise
                raise RuntimeError(f"Comment scan interrupted at parent {pmsg.id}") from exc

        await flush_wave(client)
        if pending_bundles:
            pending_bundles[-1].checkpoint_id = max(pending_bundles[-1].checkpoint_id, bundle_last_id)
            return safe_checkpoint_id
        return max(safe_checkpoint_id, bundle_last_id)

    async def _download_wave(
        self,
        ctx: JobContext,
        client: Any,
        sem: asyncio.Semaphore,
        channel_id: int,
        wave_items: list[dict[str, Any]],
        parent_cache: dict[str, str],
        new_parent_entries: dict[str, str],
        resolve_parent: Any,
        *,
        channel_username: str = "",
        channel_profile: dict[str, Any] | None = None,
        channel_rule_profile: dict[str, Any] | None = None,
        alias_map: dict[str, str] | None = None,
        linked_chat_id: int | None = None,
        fast_dl: FastTelegramDownloader | None = None,
    ) -> list[StagedBundle]:
        t0 = time.monotonic()
        progress_state: dict[str, Any] = {"done": 0, "bytes": {}}
        prepared: list[tuple[int, int, list[tuple[Any, int, int | None, bool]], StagedBundle]] = []
        all_tasks: list[tuple[int, Any, Path, int]] = []
        wave_parent_meta_by_id: dict[int, dict[str, str]] = {}
        reply_behavior = str(
            (channel_rule_profile or {}).get("reply_thread_behavior") or "default"
        ).strip().lower()

        for item in wave_items:
            bundle = item["bundle"]
            is_comment = bool(item["is_comment"])
            parent_id = item["parent_id"]
            parent_text = item["parent_text"]
            parent_meta = item.get("parent_meta") or None
            checkpoint_id = item["checkpoint_id"]

            if not any(_has_downloadable_media(m) or (getattr(m, "raw_text", None) or "").strip() for m in bundle):
                continue

            first_msg = bundle[0]
            last_msg = bundle[-1]
            post_dt = first_msg.date
            date_str = post_dt.strftime("%Y-%m-%d_%H-%M-%S")

            captions = []
            seen: set[str] = set()
            for m in bundle:
                txt = (getattr(m, "raw_text", None) or "").strip()
                if txt and txt not in seen:
                    seen.add(txt)
                    captions.append(txt)
            own_caption = "\n---\n".join(captions)

            if own_caption and not is_comment:
                for m in bundle:
                    parent_cache[str(m.id)] = own_caption
                    new_parent_entries[str(m.id)] = own_caption

            if not is_comment and parent_id is None:
                bundle_ids = {m.id for m in bundle}
                for m in bundle:
                    rid = _get_reply_root_id(m)
                    if rid and rid not in bundle_ids:
                        parent_id = rid
                        break

            resolved_db_meta = None
            if parent_id is not None and not parent_text:
                parent_text, resolved_db_meta = await resolve_parent(client, parent_id)
            elif parent_id is not None and not parent_meta:
                resolved_db_meta = ctx.db.get_thread_parent_meta(channel_id, parent_id)

            eff_parent_meta: dict[str, str] = {}
            if parent_id is not None:
                base_meta = parent_meta or wave_parent_meta_by_id.get(int(parent_id)) or resolved_db_meta or {}
                eff_parent_meta = {k: str(v or "") for k, v in base_meta.items()}
                if not parent_text:
                    parent_text = (
                        eff_parent_meta.get("catalog_caption")
                        or eff_parent_meta.get("caption")
                        or ""
                    )
                if parent_text and (not eff_parent_meta.get("creator_name") or not eff_parent_meta.get("all_tags")):
                    p_parsed = extract_smart_creator_metadata(
                        parent_text,
                        profile=channel_profile,
                        rule_profile=channel_rule_profile,
                        alias_map=alias_map,
                    )
                    if not eff_parent_meta.get("creator_name") and p_parsed["creator_name"]:
                        eff_parent_meta["creator_name"] = p_parsed["creator_name"]
                    eff_parent_meta["all_tags"] = merge_tag_strings(
                        eff_parent_meta.get("all_tags", ""),
                        p_parsed["all_tags"],
                    )
                    if not eff_parent_meta.get("refcode_code"):
                        eff_parent_meta["refcode_code"] = extract_refcode(parent_text)
                    if not eff_parent_meta.get("catalog_caption"):
                        eff_parent_meta["catalog_caption"] = " | ".join(
                            ln.strip()
                            for ln in (p_parsed.get("cleaned_caption") or parent_text).splitlines()
                            if ln.strip()
                        )[:240]

            parent_ctx_title = str((eff_parent_meta or {}).get("catalog_caption") or "").strip()
            if not parent_ctx_title and parent_text:
                parent_ctx_title = " | ".join(
                    ln.strip() for ln in parent_text.splitlines() if ln.strip()
                )[:240]

            label_source = own_caption or parent_ctx_title or parent_text
            clean_label = _sanitize_tg_label(label_source)
            if is_comment and parent_id is not None:
                folder_name = f"{date_str}_{clean_label}_cmt{parent_id}_id{first_msg.id}"
            elif parent_id is not None:
                folder_name = f"{date_str}_{clean_label}_re{parent_id}_id{first_msg.id}"
            else:
                folder_name = f"{date_str}_{clean_label}_id{first_msg.id}"

            bundle_dir = ctx.staging_dir / folder_name
            bundle_dir.mkdir(parents=True, exist_ok=True)

            info_lines = [
                f"Date (UTC): {post_dt.isoformat()}",
                f"Message IDs: {first_msg.id} to {last_msg.id}",
            ]
            if parent_id is not None:
                kind = "Channel Comment on Post" if is_comment else "Reply to Message"
                info_lines.append(f"{kind}: {parent_id}")
                if parent_text:
                    info_lines.append(f"Parent Text:\n{parent_text}")
            if own_caption:
                info_lines.append(f"\nCaption:\n{own_caption}")
            info_lines.append("")
            info_path = bundle_dir / "info.txt"
            info_path.write_text("\n".join(info_lines), encoding="utf-8")
            ts = post_dt.timestamp()
            os.utime(info_path, (ts, ts))

            csv_parts = []
            if parent_id is not None:
                tag = f"Comment#{parent_id}" if is_comment else f"Reply#{parent_id}"
                csv_parts.append(
                    f"[{tag}: {parent_text.replace(chr(10), ' ')}]" if parent_text else f"[{tag}]"
                )
            if own_caption:
                csv_parts.append(own_caption.replace("\n", " | "))
            csv_caption = " | ".join(csv_parts)
            own_parsed = extract_smart_creator_metadata(
                own_caption,
                profile=channel_profile,
                rule_profile=channel_rule_profile,
                alias_map=alias_map,
            )

            parent_creator_tag = str(eff_parent_meta.get("creator_name") or "").strip()
            if parent_creator_tag and alias_map:
                parent_creator_tag = resolve_alias_in_map(parent_creator_tag, alias_map)
            parent_tags = str(eff_parent_meta.get("all_tags") or "").strip()
            parent_refcode = str(eff_parent_meta.get("refcode_code") or "").strip()
            parent_gk = str(eff_parent_meta.get("set_group_key") or "").strip()

            own_creator_tag = own_parsed["creator_name"]
            own_tags = own_parsed["all_tags"]
            is_reply_item = is_comment or (parent_id is not None)
            separate_group = False

            if is_reply_item:
                if reply_behavior == "standalone":
                    creator_tag = own_creator_tag or parent_creator_tag
                    all_tags = merge_tag_strings(own_tags, parent_tags if not own_tags else "")
                    separate_group = bool(
                        own_creator_tag and parent_creator_tag and own_creator_tag.lower() != parent_creator_tag.lower()
                    )
                    eff_parent_gk = f"tg:{channel_id}:{first_msg.id}" if separate_group else parent_gk
                else:
                    creator_tag = (parent_creator_tag or own_creator_tag) if (not own_creator_tag or reply_behavior == "inherit_parent" or is_comment) else own_creator_tag
                    all_tags = merge_tag_strings(parent_tags, own_tags)
                    eff_parent_gk = parent_gk
                inherited_catalog_caption = "" if separate_group else parent_ctx_title
            else:
                creator_tag = own_creator_tag
                all_tags = own_tags
                eff_parent_gk = parent_gk
                inherited_catalog_caption = (
                    str(own_parsed.get("cleaned_caption") or "").strip()[:240]
                    if (channel_rule_profile and channel_rule_profile.get("enabled") and own_parsed.get("cleaned_caption") and own_parsed.get("cleaned_caption") != own_caption)
                    else ""
                )

            if alias_map and creator_tag:
                creator_tag = resolve_alias_in_map(creator_tag, alias_map)
            if alias_map and all_tags:
                all_tags = rewrite_tags_with_aliases(all_tags, alias_map)

            refcode = "" if separate_group else (parent_refcode or extract_refcode(f"{csv_caption} {folder_name}"))
            group_key = eff_parent_gk or (
                f"refcode:{refcode.lower()}"
                if refcode
                else f"tg:{channel_id}:{first_msg.id if separate_group else (parent_id or first_msg.id)}"
            )
            if not is_reply_item:
                meta_snap = {
                    "creator_name": creator_tag,
                    "all_tags": all_tags,
                    "refcode_code": refcode,
                    "set_group_key": group_key,
                    "caption": csv_caption,
                    "catalog_caption": inherited_catalog_caption or " | ".join(ln.strip() for ln in own_caption.splitlines() if ln.strip())[:240],
                }
                for m in bundle:
                    wave_parent_meta_by_id[int(m.id)] = meta_snap
            needs_ai = False

            start_idx = len(all_tasks)
            media_idx = 1
            media_msg_meta: list[tuple[Any, int, int | None, bool]] = []
            for m in bundle:
                if _has_downloadable_media(m):
                    chat_id = get_msg_chat_id(
                        m, fallback_chat_id=(linked_chat_id or channel_id) if is_comment else channel_id,
                    )
                    media_msg_meta.append((m, chat_id, parent_id, is_comment))
                    all_tasks.append((media_idx, m, bundle_dir, chat_id))
                    media_idx += 1
            end_idx = len(all_tasks)

            # Keep explicit link replies even when merged with media in the same bundle.
            text_only_refs = (
                [
                    (
                        get_msg_chat_id(
                            m,
                            fallback_chat_id=(linked_chat_id or channel_id) if is_comment else channel_id,
                        ),
                        int(m.id),
                        parent_id,
                        is_comment,
                    )
                    for m in bundle if not _has_downloadable_media(m)
                ]
                if is_comment or start_idx == end_idx
                else []
            )

            post_web_url, _post_app_url = build_source_post_links(
                "telegram", channel_id, first_msg.id, channel_username
            )
            sb = StagedBundle(
                folder_name=folder_name,
                staging_path=bundle_dir,
                source_site="telegram",
                source_channel_id=channel_id,
                source_channel_username=channel_username,
                source_url=post_web_url or "",
                post_date=post_dt.strftime("%Y-%m-%d %H:%M:%S"),
                first_msg_id=first_msg.id,
                last_msg_id=last_msg.id,
                file_count=0,
                caption=csv_caption,
                creator_name=creator_tag,
                all_tags=all_tags,
                catalog_caption=inherited_catalog_caption,
                refcode_code=refcode,
                set_group_key=group_key,
                parent_msg_id=parent_id,
                is_comment=is_comment,
                checkpoint_id=checkpoint_id,
                archived_msg_refs=text_only_refs,
                needs_ai_normalization=needs_ai,
            )
            prepared.append((start_idx, end_idx, media_msg_meta, sb))

        total_tasks = len(all_tasks)
        record("wave", job_id=getattr(ctx, "job_id", None), channel_id=channel_id, files=total_tasks,
               bundles=len(prepared), dc_ids=collect_wave_media_dcs([m for _, m, _, _ in all_tasks]))
        # Drain sibling writers before the worker releases the lease and cleans staging.
        reservation = DiskReservation(ctx.settings)
        reservation.resize(sum(_estimate_msg_bytes(m) for _, m, _, _ in all_tasks))
        progress_state["reservation"] = reservation
        # Start long transfers first. Match results by original album position,
        # independent of the order files were started or completed.
        tasks = {}
        try:
            for pos in sorted(range(total_tasks), key=lambda i: -_estimate_msg_bytes(all_tasks[i][1])):
                idx, msg, directory, chat_id = all_tasks[pos]
                tasks[pos] = asyncio.create_task(self._download_single(
                    ctx, client, sem, chat_id, idx, msg, directory, progress_state, fast_dl=fast_dl
                ))
            results = await asyncio.gather(*(tasks[i] for i in range(total_tasks)))
        except BaseException:
            for task in tasks.values():
                task.cancel()
            await asyncio.gather(*tasks.values(), return_exceptions=True)
            raise
        finally:
            reservation.close()

        bundles: list[StagedBundle] = []
        for s_idx, e_idx, meta_list, b in prepared:
            slice_res = results[s_idx:e_idx]
            missing = [str(meta[0].id) for ok, meta in zip(slice_res, meta_list) if not ok]
            if missing:
                raise RuntimeError(f"Telegram download incomplete for message(s) {', '.join(missing)}. Retry to resume.")
            b.file_count = len(slice_res)
            if meta_list:
                b.archived_msg_refs.extend(
                    (cid, int(m_obj.id), pid, is_c)
                    for ok, (m_obj, cid, pid, is_c) in zip(slice_res, meta_list)
                    if ok
                )
            bundles.append(b)

        elapsed = max(0.1, time.monotonic() - t0)
        mb = sum(progress_state["bytes"].values()) / (1024 * 1024)
        await ctx.emit_progress(
            {
                "stage": "wave_done",
                "files_done": progress_state["done"],
                "files_total": total_tasks,
                "mb": round(mb, 2),
                "mb_per_sec": round(mb / elapsed, 2),
            }
        )
        await ctx.log(f"[Wave] {progress_state['done']}/{total_tasks} files in {elapsed:.1f}s ({mb / elapsed:.2f} MB/s)")
        return bundles

    async def _download_single(
        self,
        ctx: JobContext,
        client: Any,
        sem: asyncio.Semaphore,
        channel_id: int,
        idx: int,
        msg: Any,
        bundle_dir: Path,
        progress_state: dict[str, Any],
        *,
        fast_dl: FastTelegramDownloader | None = None,
    ) -> bool:
        prefix = f"{idx:03d}_{msg.date.strftime('%Y-%m-%d_%H-%M-%S')}_id{msg.id}"
        target = bundle_dir / prefix
        peer = get_msg_chat_id(msg, fallback_chat_id=channel_id)
        # A feed post and a linked discussion reply can have the same numeric ID.
        key = (peer, msg.id)
        counts = progress_state["bytes"]
        counts[key] = 0
        reservation = progress_state.get("reservation")
        outstanding = estimate = _estimate_msg_bytes(msg)
        expected = _document_size(msg)
        activity = getattr(ctx, "report_transfer", None)
        label = str(getattr(getattr(msg, "file", None), "name", None) or prefix)

        def set_outstanding(amount: int) -> None:
            # Adjust only this writer's share of the wave, including after unlink.
            nonlocal outstanding
            if reservation:
                if amount > outstanding:
                    reservation.resize(reservation.remaining + amount - outstanding)
                elif amount < outstanding:
                    reservation.consume(outstanding - amount)
            outstanding = amount

        def trace(event, **extra):
            elapsed = time.monotonic() - started
            record(event, **fields, phase=phase, bytes_downloaded=counts[key],
                   expected_bytes=expected, elapsed_s=round(elapsed, 3),
                   bytes_per_s=int(counts[key] / max(0.001, elapsed)),
                   active_permits=getattr(fast_dl, "active_permits", 0),
                   active_senders=getattr(fast_dl, "active_senders", 0),
                   active_standard=progress_state.get("standard", 0), **extra)

        def on_progress(received: int, total: int | None) -> None:
            nonlocal estimate, expected
            expected = max(expected, int(total or 0))
            estimate = max(estimate, expected, received)
            set_outstanding(estimate - received)
            counts[key] = received
            if activity:
                activity(
                    cumulative_key=f"tg:{peer}:{msg.id}", cumulative_bytes=received,
                    phase="downloading", file_name=label,
                )

        limits = fast_dl.limits if fast_dl else progress_state.setdefault("limits", DownloadLimits())
        budget = DownloadBudget(limits, ctx, msg.id, trace)
        attempts = len(_DOWNLOAD_RETRY_DELAYS) + 1
        current_msg = msg
        used_parallel = False
        completed = False
        try:
            _remove_download_parts(target)
            for attempt in range(1, attempts + 2):
                await ctx.check_control()
                started = time.monotonic()
                phase = "reference refresh"
                fields = dict(job_id=getattr(ctx, "job_id", None), channel_id=peer, msg_id=msg.id,
                              dc_id=get_msg_media_dc_id(current_msg), home_dc=get_session_dc_id(client),
                              attempt=attempt, transfer_mode=None)
                token = rpc_context.set(fields)
                try:
                    if attempt > 1:
                        async with sem:
                            current_msg = await asyncio.wait_for(
                                client.get_messages(peer, ids=msg.id), timeout=ctx.settings.stall_timeout_sec
                            )
                        if not current_msg or current_msg.id != msg.id or not _has_downloadable_media(current_msg):
                            raise RuntimeError("Message or media unavailable after refresh")
                        # A refreshed reference must never lower the original size requirement.
                        expected = max(expected, _document_size(current_msg))
                        estimate = max(estimate, expected)
                        set_outstanding(estimate)
                        await ctx.check_control()

                    parallel = None
                    dc = fields["dc_id"] = get_msg_media_dc_id(current_msg)
                    async with _download_slot(sem, limits, dc) as gate:
                        if fast_dl and gate is None and attempt < attempts:
                            phase = "fast_dl eligibility"
                            if fast_dl.is_eligible(client, current_msg):
                                parallel = fast_dl
                                used_parallel = True
                        phase = "fast_dl" if parallel else "standard Telethon"
                        if used_parallel and not parallel:
                            await ctx.log(f"[Telegram] msg {msg.id}: falling back from fast_dl to standard Telethon.")
                            used_parallel = False
                        fields["transfer_mode"] = "fast_dl" if parallel else "standard"
                        if fast_dl:
                            await fast_dl.wait_for_download(ctx.check_control)
                        await ctx.check_control()
                        started = time.monotonic()
                        if not parallel:
                            progress_state["standard"] = progress_state.get("standard", 0) + 1
                        try:
                            trace("start", serialized=bool(gate and gate.limit == 1),
                                  dc_limit=gate.limit if gate else None)
                            with budget.activate():
                                saved_path = await self._download_with_stall(
                                    client, current_msg, target, ctx.settings.stall_timeout_sec, on_progress,
                                    fast_dl=parallel, check_control=ctx.check_control, heartbeat=trace,
                                )
                        finally:
                            if not parallel:
                                progress_state["standard"] -= 1
                    path = Path(saved_path) if saved_path else None
                    size = path.stat().st_size if path and path.is_file() else 0
                    counts[key] = size
                    if path is None or not size or size < expected:
                        raise RuntimeError(
                            f"Incomplete download: actual={size} bytes, expected={expected or 'unknown'} bytes"
                        )
                    ts = msg.date.timestamp()
                    os.utime(path, (ts, ts))
                    trace("complete")
                    progress_state["done"] += 1
                    completed = True
                    return True
                except JobControlError:
                    raise
                except Exception as exc:
                    trace("failure", exception=type(exc).__name__, message=str(exc))
                    if isinstance(exc, FloodBudgetExceeded):
                        raise
                    reason = f"{type(exc).__name__}: {exc}"
                    detail = f"[Telegram] msg {msg.id} attempt {attempt}/{max(attempt, attempts)} ({phase}): {reason}"
                    if isinstance(exc, OSError) and exc.errno == errno.ENOSPC:
                        # The log itself may need disk space. Preserve the original ENOSPC.
                        with suppress(Exception):
                            await ctx.log(f"{detail}. Disk full; aborting.")
                        raise
                    dc = get_msg_media_dc_id(current_msg)
                    home = get_session_dc_id(client)
                    recover = (
                        phase in {"fast_dl", "standard Telethon"}
                        and dc is not None and home is not None and dc != home and _transport_failure(exc)
                    )
                    if recover:
                        await ctx.check_control()
                        if fast_dl:
                            evicted = await fast_dl.reset_download_dc(client, dc)
                        else:
                            evicted = await retire_exported_sender(client, dc)
                        trace("reset", evicted=evicted)
                        if getattr(fast_dl, "dc_resets", {}).get(dc) == 2:
                            await ctx.log(f"[Telegram] DC {dc}: repeated resets, serializing new downloads with standard Telethon.")
                        status = "cleared" if evicted else "busy or unavailable"
                        await ctx.log(f"[Telegram] msg {msg.id}: DC {dc} reset, exported sender {status}.")

                    if attempt == attempts and recover:
                        delay = _CROSS_DC_COOLDOWN
                    elif attempt >= attempts:
                        await ctx.log(f"{detail}. Download failed; stopping wave.")
                        return False
                    else:
                        delay = _DOWNLOAD_RETRY_DELAYS[attempt - 1]
                    _remove_download_parts(target)
                    on_progress(0, None)
                    if isinstance(exc, (FloodWaitError, FloodPremiumWaitError)):
                        if fast_dl and phase == "standard Telethon":
                            await fast_dl.pause_downloads(exc.seconds, dc or home or 0)
                        delay = max(delay, exc.seconds + 5)
                    mode = "standard Telethon after cooldown" if attempt == attempts else "a fresh message"
                    await ctx.log(f"{detail}. Retrying in {delay}s with {mode}.")
                    trace("retry", delay_s=delay)
                    await _wait_download_retry(ctx, delay)
                finally:
                    rpc_context.reset(token)
        finally:
            set_outstanding(0)
            if not completed:
                counts[key] = 0
                _remove_download_parts(target)

    async def _download_with_stall(
        self,
        client: Any,
        msg: Any,
        target_base: Path,
        stall_timeout: int,
        progress_callback: Callable[[int, int | None], None],
        *,
        fast_dl: FastTelegramDownloader | None = None,
        check_control: Any = None,
        heartbeat: Any = None,
    ) -> str | None:
        last_activity = None if fast_dl is not None else time.monotonic()

        def admitted() -> None:
            nonlocal last_activity
            last_activity = time.monotonic()

        def cb(received: int, total: int | None) -> None:
            nonlocal last_activity
            last_activity = time.monotonic()
            progress_callback(received, total)

        if fast_dl is not None:
            # The convenience download_media wrapper falls back inline, bypassing
            # cleanup, re-reservation and reference refresh between transfers.
            dl_coro = fast_dl.download_document_parallel(
                client, msg, target_base, progress_callback=cb, check_control=check_control, on_admitted=admitted,
            )
        else:
            dl_coro = client.download_media(msg, file=str(target_base), progress_callback=cb)

        budget = current_budget()
        dl_task = asyncio.create_task(dl_coro)
        try:
            while not dl_task.done():
                await asyncio.wait({dl_task}, timeout=5)
                if not dl_task.done() and heartbeat:
                    heartbeat("progress")
                if not dl_task.done() and check_control:
                    await check_control()
                if last_activity is not None and ((budget and budget.waiting) or (fast_dl and fast_dl.flood_paused)):
                    last_activity = time.monotonic()
                if not dl_task.done() and last_activity is not None and time.monotonic() - last_activity > stall_timeout:
                    dl_task.cancel()
                    try:
                        await dl_task
                    except asyncio.CancelledError:
                        pass
                    raise asyncio.TimeoutError(f"Stalled over {stall_timeout}s on msg {msg.id}")
            return dl_task.result()
        except BaseException:
            if not dl_task.done():
                dl_task.cancel()
                try:
                    await dl_task
                except asyncio.CancelledError:
                    pass
            raise
