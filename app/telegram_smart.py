"""Smart Telegram filtering, creator normalization, and cached AI channel profiling."""

from __future__ import annotations

import asyncio
import inspect
import json
import re
from typing import Any, Awaitable, Callable

from app.ai_client import MultiProviderAIClient, resolve_ai_config
from app.config import Settings
from app.db import (
    GENERIC_CATEGORY_TAGS_LOWER,
    IGNORED_CREATOR_TAGS,
    Database,
    extract_refcode,
    extract_tags_from_caption,
    strip_promo_footer_lines,
)
from app.telegram_rules import PROMO_STRONG_RE, apply_channel_rules_to_text, compile_safe_regex

EXTERNAL_LINK_RE = re.compile(
    r"(https?://(?!t\.me/|telegram\.me/)[^\s]+|mega\.nz/|"
    r"mediafire\.com|ouo\.io|ouo\.press|"
    r"pan\.baidu\.com|quark\.cn|alipan\.com|"
    r"aliyundrive\.com|115\.com|123pan\.com|gofile\.io|pixeldrain\.com|refcode[A-Za-z0-9]+)",
    re.IGNORECASE,
)

CHATTER_EXACT_LOWER = {
    "hi", "hello", "hey", "ok", "okay", "nice", "good", "thanks", "thank you",
    "thx", "ty", "lol", "haha", "wow", "great", "well done", "love it", "bump",
    "looks good", "great shot", "nice work", "awesome", "amazing", "well said",
}

METADATA_HINT_RE = re.compile(
    r"#[^\s#]+|refcode[A-Za-z0-9]+|\b\d+\s*(?:photos?|images?|videos?|clips?|files?)\b|"
    r"\b\d+\s*p\s*[/+]\s*\d+\s*[vgm]\b|\b(?:password|passcode|access code|creator|author)\s*:",
    re.IGNORECASE,
)

REACTION_GIF_MAX_BYTES = 512 * 1024


def get_msg_chat_id(msg: Any, *, fallback_chat_id: int = 0) -> int:
    """Resolve the Telegram peer/chat ID for a message safely (supports real Telethon & mocks)."""
    cid = getattr(msg, "chat_id", None)
    if cid:
        try:
            return int(cid)
        except (TypeError, ValueError):
            pass
    peer = getattr(msg, "peer_id", None)
    if peer is not None:
        ch_pid = getattr(peer, "channel_id", None)
        if ch_pid:
            raw = int(ch_pid)
            return raw if raw < 0 else int(f"-100{raw}")
        chat_pid = getattr(peer, "chat_id", None)
        if chat_pid:
            raw = int(chat_pid)
            return -abs(raw)
        user_pid = getattr(peer, "user_id", None)
        if user_pid:
            return int(user_pid)
    return int(fallback_chat_id or 0)


def get_msg_sender_id(msg: Any) -> int | None:
    sid = getattr(msg, "sender_id", None)
    if sid is not None:
        try:
            return int(sid)
        except (TypeError, ValueError):
            pass
    from_id = getattr(msg, "from_id", None)
    if from_id is not None:
        for attr in ("channel_id", "user_id", "chat_id"):
            val = getattr(from_id, attr, None)
            if val:
                raw = int(val)
                if attr == "channel_id" and raw > 0:
                    return int(f"-100{raw}")
                if attr == "chat_id":
                    return -abs(raw)
                return raw
    return None


def _profile_ignored_tags(profile: dict[str, Any] | None) -> set[str]:
    out = set(GENERIC_CATEGORY_TAGS_LOWER)
    for t in IGNORED_CREATOR_TAGS:
        out.add(t.lower())
    alias_targets = {
        str(v or "").strip().lstrip("#").lower()
        for v in ((profile or {}).get("known_aliases") or {}).values()
        if str(v or "").strip().lstrip("#")
    }
    for t in (profile or {}).get("generic_tags") or []:
        cleaned = str(t or "").strip().lstrip("#").lower()
        if cleaned and cleaned not in alias_targets:
            out.add(cleaned)
    for t in (profile or {}).get("promo_keywords") or []:
        if str(t).startswith("#"):
            cleaned = str(t).strip().lstrip("#").lower()
            if cleaned:
                out.add(cleaned)
    return out


def is_promo_post(
    text: str,
    *,
    profile: dict[str, Any] | None = None,
    rule_profile: dict[str, Any] | None = None,
) -> bool:
    """Detect promotional posts while retaining media captions with subscription footers."""
    t = (text or "").strip()
    if not t:
        return False
    if PROMO_STRONG_RE.search(t):
        return True
    low = t.lower()
    if isinstance(rule_profile, dict) and rule_profile.get("enabled"):
        for kw in rule_profile.get("promo_skip_keywords") or []:
            clean_kw = str(kw or "").strip().lower()
            if clean_kw and len(clean_kw) >= 2 and clean_kw in low:
                return True
        bounded = t[:2500]
        for pat in rule_profile.get("promo_skip_regexes") or []:
            compiled, _err = compile_safe_regex(pat)
            if compiled is None:
                continue
            try:
                if compiled.search(bounded):
                    return True
            except Exception:
                continue
    ai_kws = [
        str(kw or "").strip()
        for kw in ((profile or {}).get("promo_keywords") or [])
        if str(kw or "").strip() and len(str(kw or "").strip()) >= 2
    ]
    if ai_kws and any(kw.lower() in low for kw in ai_kws):
        remainder = strip_promo_footer_lines(t, extra_keywords=ai_kws)
        if not remainder.strip() or _is_emoji_or_punct_only(remainder):
            return True
    return False


def has_useful_external_link(text: str) -> bool:
    return bool(text and EXTERNAL_LINK_RE.search(text))


def _is_emoji_or_punct_only(text: str) -> bool:
    """Keep words in any script while filtering reactions and short numbers."""
    stripped = re.sub(r"\s+", "", text or "")
    return (stripped.isdigit() and len(stripped) <= 4) or not any(ch.isalpha() for ch in stripped)


def classify_telegram_message(
    msg: Any,
    *,
    is_comment: bool = False,
    channel_id: int = 0,
    linked_chat_id: int | None = None,
    profile: dict[str, Any] | None = None,
    rule_profile: dict[str, Any] | None = None,
    skip_promo_chatter: bool = True,
    admin_sender_ids: set[int] | None = None,
    uploader_sender_ids: set[int] | None = None,
) -> tuple[str, str]:
    """Classify a Telegram message as `keep` or one of the skip categories."""
    if msg is None:
        return "service", "null_message"

    # 1. Service messages (joins, pins, title updates, kicks)
    if getattr(msg, "action", None) is not None or type(msg).__name__ == "MessageService":
        return "service", "service_message"

    doc = getattr(msg, "document", None) or getattr(msg, "video", None)
    photo = getattr(msg, "photo", None)
    attrs = getattr(doc, "attributes", None) or [] if doc is not None else []
    attr_names = {type(a).__name__ for a in attrs}
    mime = str(getattr(doc, "mime_type", "") or "").lower() if doc is not None else ""
    doc_size = int(getattr(doc, "size", 0) or 0) if doc is not None else 0

    # 2. Stickers, animated emojis, dice, and tiny reaction GIFs
    if skip_promo_chatter:
        if (
            getattr(msg, "sticker", None) is not None
            or mime == "application/x-tgsticker"
            or "DocumentAttributeSticker" in attr_names
        ):
            return "sticker_or_reaction", "sticker"
        if getattr(msg, "dice", None) is not None or "DocumentAttributeCustomEmoji" in attr_names:
            return "sticker_or_reaction", "emoji_or_dice"
        if (
            is_comment
            and ("DocumentAttributeAnimated" in attr_names or mime == "image/gif")
            and 0 < doc_size < REACTION_GIF_MAX_BYTES
        ):
            return "sticker_or_reaction", "reaction_gif"

    has_media = bool(photo or getattr(msg, "document", None) or getattr(msg, "video", None))
    text = (getattr(msg, "raw_text", None) or "").strip()

    if not skip_promo_chatter:
        if has_media or text:
            return "keep", ""
        return "service", "empty"

    # 3. Promotional posts and automated verification spam
    if is_promo_post(text, profile=profile, rule_profile=rule_profile):
        return "promo_ad", "promo_or_ad"

    # 4. In threads with mixed member chatters, optionally restrict replies to channel/uploader/admins
    reply_mode = str((profile or {}).get("reply_filter_mode") or "all_media").strip().lower()
    if is_comment and reply_mode == "uploader_or_admin_only":
        sid = get_msg_sender_id(msg)
        is_post = bool(getattr(msg, "post", False))
        allowed_ids: set[int] = set(admin_sender_ids or ()) | set(uploader_sender_ids or ())
        if channel_id:
            allowed_ids.add(int(channel_id))
        if linked_chat_id:
            allowed_ids.add(int(linked_chat_id))
        if sid is not None and not is_post and sid not in allowed_ids:
            return "chatter", "non_uploader_member_reply"

    # 5. Text-only chatter / noise when there is no media
    if not has_media:
        if not text:
            return "chatter", "empty"
        if has_useful_external_link(text):
            return "keep", ""
        low = re.sub(r"[.!\uff01?\uff1f~\uff5e\s]+$", "", text.lower()).strip()
        if low in CHATTER_EXACT_LOWER or _is_emoji_or_punct_only(text):
            return "chatter", "short_chatter"
        if is_comment and len(text) < 80 and not METADATA_HINT_RE.search(text):
            return "chatter", "comment_text_chatter"
        if not is_comment and len(text) <= 6 and not METADATA_HINT_RE.search(text):
            return "chatter", "short_chatter"

    return "keep", ""


def extract_smart_creator_metadata(
    caption: str,
    *,
    profile: dict[str, Any] | None = None,
    rule_profile: dict[str, Any] | None = None,
    alias_map: dict[str, str] | None = None,
) -> dict[str, Any]:
    """Extract normalized `(creator_name, all_tags)` plus character, promo & rule diagnostics."""
    parsed = apply_channel_rules_to_text(
        caption,
        rule_profile=rule_profile,
        ai_profile=profile,
        alias_map=alias_map,
    )
    creator_name = parsed["creator_name"]
    all_tags = parsed["all_tags"]
    is_promo = parsed["is_promo"]
    cleaned_txt = (caption or "").strip()
    is_ambiguous = bool(not creator_name and len(cleaned_txt) >= 2 and not is_promo)
    return {
        "creator_name": creator_name,
        "character": parsed.get("character") or "",
        "all_tags": all_tags,
        "cleaned_caption": parsed.get("cleaned_caption") or cleaned_txt,
        "is_promo": is_promo,
        "is_ambiguous": is_ambiguous,
        "matched_rule": parsed.get("matched_rule") or "none",
        "rule_errors": parsed.get("rule_errors") or [],
    }


def merge_tag_strings(*tag_strs: str) -> str:
    """Merge multiple `#tag1 #tag2` strings preserving order without duplicates."""
    seen: set[str] = set()
    ordered: list[str] = []
    for raw in tag_strs:
        for tok in (raw or "").split():
            t = tok.strip()
            if not t:
                continue
            if not t.startswith("#"):
                t = f"#{t}"
            low = t.lower()
            if low not in seen:
                seen.add(low)
                ordered.append(t)
    return " ".join(ordered)


async def _iter_messages_safe(
    client: Any,
    entity: Any,
    *,
    limit: int = 40,
    reply_to: int | None = None,
) -> list[Any]:
    """Call `client.iter_messages` safely regardless of whether a test mock accepts `limit`."""
    kwargs: dict[str, Any] = {}
    try:
        sig = inspect.signature(client.iter_messages)
        params = sig.parameters
        accepts_kw = any(p.kind == inspect.Parameter.VAR_KEYWORD for p in params.values())
        if (accepts_kw or "limit" in params) and limit is not None:
            kwargs["limit"] = limit
        if reply_to is not None and (accepts_kw or "reply_to" in params):
            kwargs["reply_to"] = reply_to
        if reply_to is not None and "reply_to" not in kwargs:
            return []
        if accepts_kw or "reverse" in params:
            kwargs["reverse"] = False if reply_to is None else True
    except Exception:
        if reply_to is not None:
            kwargs["reply_to"] = reply_to
        kwargs["limit"] = limit

    items: list[Any] = []
    try:
        async for m in client.iter_messages(entity, **kwargs):
            items.append(m)
            if len(items) >= limit:
                break
    except TypeError:
        # Fallback for minimal mock iter_messages(entity)
        if reply_to is not None:
            return []
        try:
            async for m in client.iter_messages(entity):
                items.append(m)
                if len(items) >= limit:
                    break
        except Exception:
            return items
    except Exception:
        return items
    return items


async def resolve_linked_chat_id(client: Any, entity: Any) -> int | None:
    """Resolve linked discussion group ID for a Telegram broadcast channel (best-effort)."""
    try:
        from telethon.tl.functions.channels import GetFullChannelRequest
    except Exception:
        return None
    if not callable(client) and not hasattr(client, "__call__"):
        return None
    try:
        full = await asyncio.wait_for(client(GetFullChannelRequest(entity)), timeout=15.0)
        linked = getattr(getattr(full, "full_chat", None), "linked_chat_id", None)
        if linked:
            val = int(linked)
            return val if val < 0 else int(f"-100{val}")
    except Exception:
        return None
    return None


def _summarize_sample_messages(
    posts: list[Any],
    replies_by_parent: dict[int, list[Any]],
) -> str:
    lines: list[str] = []
    for m in posts[:45]:
        mid = getattr(m, "id", 0)
        is_svc = getattr(m, "action", None) is not None
        if is_svc:
            lines.append(f"[id={mid} type=service]")
            continue
        has_photo = bool(getattr(m, "photo", None))
        doc = getattr(m, "document", None) or getattr(m, "video", None)
        mtype = "photo" if has_photo else ("doc_or_video" if doc else "text")
        rep_cnt = int(getattr(getattr(m, "replies", None), "replies", 0) or 0)
        txt = (getattr(m, "raw_text", None) or "").replace("\n", " / ").strip()[:160]
        reply_flag = f" reply_to={getattr(getattr(m, 'reply_to', None), 'reply_to_msg_id', '')}" if getattr(m, "reply_to", None) else ""
        lines.append(f"[id={mid} media={mtype} replies={rep_cnt}{reply_flag}] {txt}")
        for cm in (replies_by_parent.get(int(mid), []) or [])[:8]:
            cm_id = getattr(cm, "id", 0)
            cm_sid = get_msg_sender_id(cm)
            cm_media = "photo" if getattr(cm, "photo", None) else ("doc_or_video" if getattr(cm, "document", None) else "text")
            cm_txt = (getattr(cm, "raw_text", None) or "").replace("\n", " / ").strip()[:110]
            lines.append(f"  -> [reply id={cm_id} sender={cm_sid} post={bool(getattr(cm, 'post', False))} media={cm_media}] {cm_txt}")
    return "\n".join(lines)


def _build_deterministic_profile(
    posts: list[Any],
    replies_by_parent: dict[int, list[Any]],
    *,
    title: str = "",
    is_group: bool = False,
    linked_chat_id: int | None = None,
) -> dict[str, Any]:
    """Infer a structured channel profile deterministically when AI is disabled or unavailable."""
    total = len(posts)
    reply_threads = sum(1 for m in posts if int(getattr(getattr(m, "replies", None), "replies", 0) or 0) > 0)
    has_media = sum(1 for m in posts if getattr(m, "photo", None) or getattr(m, "document", None))
    has_refcode = sum(1 for m in posts if extract_refcode(getattr(m, "raw_text", None) or ""))
    has_ext_link = sum(1 for m in posts if has_useful_external_link(getattr(m, "raw_text", None) or ""))

    reply_media_total = 0
    reply_post_media = 0
    for rlist in replies_by_parent.values():
        for rm in rlist:
            if getattr(rm, "photo", None) or getattr(rm, "document", None):
                reply_media_total += 1
                if getattr(rm, "post", False):
                    reply_post_media += 1

    if is_group:
        pattern = "discussion_group"
    elif has_refcode >= max(2, total // 5) or (has_ext_link >= max(2, total // 4) and has_media < total // 2):
        pattern = "catalog_with_comments" if reply_threads > 0 else "link_catalog"
    elif reply_threads >= max(2, total // 6) or (reply_threads >= 1 and (reply_media_total > 0 or total <= 5)):
        pattern = "catalog_with_comments"
    else:
        pattern = "direct_media"

    if pattern == "catalog_with_comments" and reply_media_total > 0 and has_media <= reply_media_total:
        media_loc = "channel_or_admin_replies" if reply_post_media >= max(1, reply_media_total // 2) else "mixed"
    elif reply_media_total > 0:
        media_loc = "mixed"
    else:
        media_loc = "main_post"

    reply_filter = (
        "uploader_or_admin_only"
        if reply_post_media > 0 and reply_media_total > reply_post_media * 2
        else "all_media"
    )

    # Detect caption placement (before vs end of media sequence)
    text_after_media = 0
    text_before_media = 0
    for idx in range(1, len(posts)):
        prev_txt = bool((getattr(posts[idx - 1], "raw_text", None) or "").strip())
        cur_txt = bool((getattr(posts[idx], "raw_text", None) or "").strip())
        prev_m = bool(getattr(posts[idx - 1], "photo", None) or getattr(posts[idx - 1], "document", None))
        cur_m = bool(getattr(posts[idx], "photo", None) or getattr(posts[idx], "document", None))
        if prev_m and not prev_txt and cur_txt:
            text_after_media += 1
        elif prev_txt and cur_m and not cur_txt:
            text_before_media += 1

    caption_at_end = text_after_media >= text_before_media
    label = {
        "direct_media": "Direct media channel (posts contain albums/videos)",
        "catalog_with_comments": "Channel posts with media in linked comments",
        "discussion_group": "Discussion group with threaded media posts",
        "link_catalog": "Catalog channel sharing external download links",
    }.get(pattern, "Standard Telegram media channel")
    if linked_chat_id:
        label = f"{label} · linked discussion"

    return {
        "channel_pattern": pattern,
        "media_location": media_loc,
        "reply_filter_mode": reply_filter,
        "caption_at_end": caption_at_end,
        "creator_conventions": "Creator names typically appear as hashtags after platform/category tags.",
        "generic_tags": [],
        "promo_keywords": [],
        "known_aliases": {},
        "summary": label if not title else f"{label}",
        "source": "deterministic",
    }


async def sample_and_profile_channel(
    client: Any,
    entity: Any,
    channel_id: int,
    *,
    db: Database,
    settings: Settings,
    title: str = "",
    username: str | None = None,
    ai_client: MultiProviderAIClient | None = None,
    use_ai: bool = True,
    sample_limit: int = 40,
    log_cb: Callable[[str], Awaitable[None]] | None = None,
) -> dict[str, Any]:
    """Sample recent channel messages + replies, analyze structure once (Gemini or deterministic), and cache in SQLite."""
    posts = await _iter_messages_safe(client, entity, limit=sample_limit)
    linked_chat_id = await resolve_linked_chat_id(client, entity)
    is_group = bool(getattr(entity, "megagroup", False))

    replies_by_parent: dict[int, list[Any]] = {}
    thread_candidates = [
        m for m in posts
        if int(getattr(getattr(m, "replies", None), "replies", 0) or 0) > 0
    ][:3]
    for pm in thread_candidates:
        pm_id = int(getattr(pm, "id", 0) or 0)
        if pm_id > 0:
            rep_msgs = await _iter_messages_safe(client, entity, limit=8, reply_to=pm_id)
            if rep_msgs:
                replies_by_parent[pm_id] = rep_msgs

    profile = _build_deterministic_profile(
        posts,
        replies_by_parent,
        title=title,
        is_group=is_group,
        linked_chat_id=linked_chat_id,
    )

    eff_client = ai_client
    ai_ready = False
    if use_ai:
        if eff_client is not None:
            ai_ready = True
        else:
            ai_cfg = resolve_ai_config(settings, db)
            if ai_cfg.provider == "ollama" or bool(ai_cfg.api_key):
                eff_client = MultiProviderAIClient(ai_cfg)
                ai_ready = True

    if ai_ready and eff_client is not None and posts:
        digest = _summarize_sample_messages(posts, replies_by_parent)
        sys_prompt = (
            "You analyze Telegram photography/media channels to produce compact JSON archival strategy rules. "
            "Reply strictly with valid JSON matching the requested schema."
        )
        user_prompt = (
            f"Channel title: {title or channel_id} (@{username or ''})\n"
            f"Sampled messages + sample comment replies:\n{digest}\n\n"
            "Return JSON object with exactly these keys:\n"
            '{\n'
            '  "channel_pattern": "direct_media | catalog_with_comments | discussion_group | link_catalog",\n'
            '  "media_location": "main_post | channel_or_admin_replies | all_media_replies | mixed",\n'
            '  "reply_filter_mode": "all_media | uploader_or_admin_only",\n'
            '  "caption_at_end": true,\n'
            '  "creator_conventions": "brief rule describing where creator names vs generic tags appear",\n'
            '  "generic_tags": ["category or platform tags that are NOT creator names"],\n'
            '  "promo_keywords": ["ad or promo strings to skip"],\n'
            '  "known_aliases": {"alias": "#CanonicalName"},\n'
            '  "summary": "concise 1-sentence human summary for dashboard badge"\n'
            '}'
        )
        try:
            if hasattr(eff_client, "complete_json_with_meta"):
                ai_resp = await eff_client.complete_json_with_meta(
                    system_prompt=sys_prompt,
                    user_prompt=user_prompt,
                    timeout_sec=25.0,
                    minimal_thinking=True,
                )
                ai_res = ai_resp.get("data") if isinstance(ai_resp, dict) else {}
            else:
                ai_res = await eff_client.complete_json(
                    system_prompt=sys_prompt,
                    user_prompt=user_prompt,
                    timeout_sec=25.0,
                )
            if isinstance(ai_res, dict):
                pat = str(ai_res.get("channel_pattern") or profile["channel_pattern"])
                if pat in {"direct_media", "catalog_with_comments", "discussion_group", "link_catalog"}:
                    profile["channel_pattern"] = pat
                mloc = str(ai_res.get("media_location") or profile["media_location"])
                if mloc in {"main_post", "channel_or_admin_replies", "all_media_replies", "mixed"}:
                    profile["media_location"] = mloc
                rfm = str(ai_res.get("reply_filter_mode") or profile["reply_filter_mode"])
                if rfm in {"all_media", "uploader_or_admin_only"}:
                    profile["reply_filter_mode"] = rfm
                if "caption_at_end" in ai_res and isinstance(ai_res["caption_at_end"], bool):
                    profile["caption_at_end"] = ai_res["caption_at_end"]
                if ai_res.get("creator_conventions"):
                    profile["creator_conventions"] = str(ai_res["creator_conventions"])[:240]
                if isinstance(ai_res.get("generic_tags"), list):
                    profile["generic_tags"] = [
                        str(t).strip().lstrip("#") for t in ai_res["generic_tags"] if str(t).strip()
                    ][:40]
                if isinstance(ai_res.get("promo_keywords"), list):
                    profile["promo_keywords"] = [
                        str(t).strip() for t in ai_res["promo_keywords"] if str(t).strip()
                    ][:20]
                if isinstance(ai_res.get("known_aliases"), dict):
                    profile["known_aliases"] = {
                        str(k).strip(): str(v).strip()
                        for k, v in ai_res["known_aliases"].items()
                        if str(k).strip() and str(v).strip()
                    }
                if ai_res.get("summary"):
                    profile["summary"] = str(ai_res["summary"])[:180]
                profile["source"] = "ai"
        except Exception as exc:
            profile["source"] = "deterministic_fallback"
            if log_cb:
                await log_cb(f"[Smart Profile] AI analysis skipped (using built-in rules): {exc}")

    db.save_telegram_channel_profile(
        channel_id,
        profile,
        title=title,
        username=username,
        linked_chat_id=linked_chat_id,
    )
    return profile


async def normalize_creators_with_ai_batch(
    items: list[dict[str, str]],
    *,
    settings: Settings,
    db: Database,
    profile: dict[str, Any] | None = None,
    rule_profile: dict[str, Any] | None = None,
    alias_map: dict[str, str] | None = None,
    ai_client: MultiProviderAIClient | None = None,
    known_creators: list[str] | None = None,
    batch_size: int = 20,
    log_cb: Callable[[str], Awaitable[None]] | None = None,
) -> dict[str, dict[str, Any]]:
    """Infer canonical creator names for ambiguous captions in compact batches via Gemini/AI with deterministic fallback."""
    if not items:
        return {}

    def _det_fallback_entry(it: dict[str, str]) -> dict[str, Any]:
        parsed = extract_smart_creator_metadata(
            it.get("caption") or "",
            profile=profile,
            rule_profile=rule_profile,
            alias_map=alias_map,
        )
        return {
            "creator_name": parsed["creator_name"],
            "extra_tags": parsed["all_tags"],
            "is_promo": bool(parsed["is_promo"]),
        }

    eff_client = ai_client
    if eff_client is None:
        ai_cfg = resolve_ai_config(settings, db)
        if ai_cfg.provider != "ollama" and not ai_cfg.api_key:
            return {
                str(it["key"]): fb
                for it in items
                if (fb := _det_fallback_entry(it))["creator_name"] or fb["extra_tags"]
            }
        eff_client = MultiProviderAIClient(ai_cfg)

    ignored_lower = _profile_ignored_tags(profile)
    existing_hint = ", ".join((known_creators or [])[:35])
    out: dict[str, dict[str, Any]] = {}

    for off in range(0, len(items), max(1, batch_size)):
        chunk = items[off : off + max(1, batch_size)]
        formatted_lines = []
        for idx, it in enumerate(chunk):
            txt = (it.get("caption") or "").replace("\n", " | ")[:220]
            tags = it.get("all_tags") or ""
            formatted_lines.append(f'{idx}: caption="{txt}" existing_tags="{tags}"')

        sys_prompt = (
            "You extract the canonical creator name or handle from Telegram media captions. "
            "Never output generic genre/platform tags (#travel, #photography, #video) as a creator_name. "
            "If an item is pure promo/ad or lacks any identifiable creator name, set creator_name=\"\". "
            "Reply strictly in JSON."
        )
        user_prompt = (
            (f"Known creator names in this archive for consistency: {existing_hint}\n" if existing_hint else "")
            + "Items to normalize:\n"
            + "\n".join(formatted_lines)
            + '\n\nReturn JSON object: {"items": [{"index": 0, "creator_name": "#NameOrEmpty", "extra_tags": ["#OptionalTag"], "is_promo": false}]}'
        )

        matched_keys: set[str] = set()
        try:
            res = await eff_client.complete_json(
                system_prompt=sys_prompt,
                user_prompt=user_prompt,
                timeout_sec=30.0,
            )
            res_items = res.get("items") if isinstance(res, dict) else None
            if isinstance(res_items, list):
                for entry in res_items:
                    if not isinstance(entry, dict):
                        continue
                    idx = entry.get("index")
                    if not isinstance(idx, int) or not (0 <= idx < len(chunk)):
                        continue
                    src_it = chunk[idx]
                    key = str(src_it["key"])
                    matched_keys.add(key)
                    raw_name = str(entry.get("creator_name") or "").strip()
                    clean_core = raw_name.lstrip("#").strip()
                    if (
                        not clean_core
                        or clean_core.lower() in ignored_lower
                        or clean_core.lower() in {"none", "null", "unknown", "uncategorized", "n/a"}
                        or clean_core.isdigit()
                    ):
                        norm_name = ""
                    else:
                        norm_name = f"#{clean_core}"

                    extra_tags = []
                    for tg in entry.get("extra_tags") or []:
                        tc = str(tg or "").strip().lstrip("#")
                        if tc:
                            extra_tags.append(f"#{tc}")
                    if not norm_name:
                        fb = _det_fallback_entry(src_it)
                        if fb["creator_name"]:
                            norm_name = fb["creator_name"]
                        if fb["extra_tags"]:
                            extra_tags.extend(fb["extra_tags"].split())
                    if norm_name:
                        extra_tags.insert(0, norm_name)

                    out[key] = {
                        "creator_name": norm_name,
                        "extra_tags": merge_tag_strings(*extra_tags),
                        "is_promo": bool(entry.get("is_promo", False)) and not norm_name,
                    }
        except Exception as exc:
            if log_cb:
                await log_cb(f"[Smart AI] Batched creator lookup skipped (using heuristic names): {exc}")

        for src_it in chunk:
            key = str(src_it["key"])
            if key not in matched_keys:
                fb = _det_fallback_entry(src_it)
                if fb["creator_name"] or fb["extra_tags"]:
                    out[key] = fb

    return out


async def cleanup_existing_creator_tags(
    settings: Settings,
    db: Database,
    *,
    channel_id: int | None = None,
    dry_run: bool = True,
    use_ai: bool = True,
    ai_client: MultiProviderAIClient | None = None,
) -> dict[str, Any]:
    """Re-normalize Uncategorized or generic-tag-polluted archive rows using smart heuristics + batched AI."""
    rows = db.list_sets_for_creator_cleanup(channel_id=channel_id, limit=2000)
    ch_profiles: dict[int, dict[str, Any]] = {}
    ch_rule_profiles: dict[int, dict[str, Any]] = {}
    for ch in db.list_telegram_channels():
        cid_k = int(ch["channel_id"])
        ch_profiles[cid_k] = ch.get("ai_profile") or {}
        if ch.get("rule_profile"):
            ch_rule_profiles[cid_k] = ch["rule_profile"]
    alias_map = db.load_creator_alias_map()

    # Index parent creator names by group key / msg ID for comment propagation
    parent_creator_tag_by_group: dict[str, str] = {}
    parent_tags_by_group: dict[str, str] = {}

    def _is_polluted_creator_tag(creator_tag: str, prof: dict[str, Any] | None) -> bool:
        if not creator_tag:
            return True
        low = creator_tag.strip().lstrip("#").lower()
        return low in _profile_ignored_tags(prof)

    # First pass: compute improved deterministic names on parents
    planned: dict[int, tuple[str, str, str]] = {}  # set_id -> (new_creator_tag, new_tags, reason)
    ai_candidates: list[dict[str, str]] = []
    rows_by_id = {int(r["id"]): r for r in rows}

    for r in rows:
        sid = int(r["id"])
        cid = int(r.get("source_channel_id") or 0)
        prof = ch_profiles.get(cid)
        rprof = ch_rule_profiles.get(cid)
        cur_creator_tag = str(r.get("creator_name") or "").strip()
        cur_tags = str(r.get("all_tags") or "").strip()
        full_text = f"{r.get('catalog_caption') or ''} {r.get('caption') or ''}".strip()

        parsed = extract_smart_creator_metadata(
            full_text, profile=prof, rule_profile=rprof, alias_map=alias_map
        )
        cand_creator_tag = parsed["creator_name"]
        cand_tags = merge_tag_strings(cur_tags, parsed["all_tags"])

        if not _is_polluted_creator_tag(cand_creator_tag, prof):
            new_creator_tag = cand_creator_tag
        elif not _is_polluted_creator_tag(cur_creator_tag, prof):
            new_creator_tag = cur_creator_tag
        else:
            new_creator_tag = ""

        gk = str(r.get("set_group_key") or "")
        if new_creator_tag and not r.get("is_comment") and gk:
            parent_creator_tag_by_group.setdefault(gk, new_creator_tag)
            parent_tags_by_group.setdefault(gk, cand_tags)

        if new_creator_tag != cur_creator_tag or cand_tags != cur_tags:
            planned[sid] = (new_creator_tag, cand_tags, "deterministic")
        if not new_creator_tag and full_text:
            ai_candidates.append(
                {"key": str(sid), "caption": full_text, "all_tags": cand_tags}
            )

    # Inherit from parent in same set_group_key before spending AI tokens
    remaining_ai: list[dict[str, str]] = []
    for item in ai_candidates:
        sid = int(item["key"])
        r = rows_by_id[sid]
        gk = str(r.get("set_group_key") or "")
        inherited = parent_creator_tag_by_group.get(gk, "")
        if inherited:
            cur_tags = planned[sid][1] if sid in planned else str(r.get("all_tags") or "")
            merged = merge_tag_strings(parent_tags_by_group.get(gk, ""), cur_tags, inherited)
            planned[sid] = (inherited, merged, "parent_inherited")
        else:
            remaining_ai.append(item)

    if use_ai and remaining_ai:
        known = db.list_archive_creator_names(channel_id=channel_id, limit=60)
        ai_res = await normalize_creators_with_ai_batch(
            remaining_ai[:100],
            settings=settings,
            db=db,
            profile=ch_profiles.get(int(channel_id or 0)),
            rule_profile=ch_rule_profiles.get(int(channel_id or 0)),
            alias_map=alias_map,
            ai_client=ai_client,
            known_creators=known,
        )
        for key, inf in ai_res.items():
            sid = int(key)
            if inf.get("creator_name"):
                r = rows_by_id[sid]
                cur_tags = planned[sid][1] if sid in planned else str(r.get("all_tags") or "")
                merged = merge_tag_strings(cur_tags, inf.get("extra_tags") or "")
                planned[sid] = (inf["creator_name"], merged, "ai_normalized")

    samples: list[dict[str, Any]] = []
    updated = 0
    for sid, (new_creator_tag, new_tags, reason) in planned.items():
        r = rows_by_id[sid]
        if new_creator_tag == str(r.get("creator_name") or "") and new_tags == str(r.get("all_tags") or ""):
            continue
        if not dry_run:
            if db.update_set_creator_and_tags(sid, creator_name=new_creator_tag, all_tags=new_tags):
                updated += 1
        else:
            updated += 1
        if len(samples) < 20:
            samples.append(
                {
                    "id": sid,
                    "old_creator": r.get("creator_name") or "",
                    "new_creator": new_creator_tag,
                    "reason": reason,
                    "caption": str(r.get("caption") or "")[:90],
                }
            )

    return {
        "scanned": len(rows),
        "updated": updated,
        "dry_run": dry_run,
        "samples": samples,
    }
