"""Batched text-only AI Uncategorized Organizer with cost estimate, 429 backoff, pause/stop, and undo."""

from __future__ import annotations

import asyncio
import json
import logging
import math
import secrets
from typing import Any

from app.ai_client import (
    AIContentBlockedError,
    AIRateLimitError,
    MultiProviderAIClient,
    estimate_text_tokens,
    estimate_token_cost_usd,
    resolve_ai_config,
)
from app.config import Settings
from app.db import (
    GENERIC_CATEGORY_TAGS_LOWER,
    IGNORED_CREATOR_TAGS,
    Database,
    clean_synthetic_folder_name,
    format_creator_canonical,
    normalize_creator_key,
    resolve_alias_in_map,
    utc_now_iso,
)
from app.telegram_smart import extract_smart_creator_metadata

logger = logging.getLogger(__name__)

DEFAULT_ORGANIZER_BATCH_SIZE = 40
MAX_BISECT_CALLS_PER_BATCH = 16
ESTIMATED_OUTPUT_TOKENS_PER_SET = 55

_ORGANIZER_SYSTEM_PROMPT = (
    "You classify Uncategorized photography/media archive sets using ONLY the provided text metadata "
    "(title/folder, caption, source/channel, existing tags, and sample filenames). "
    "Match against the provided Known Creators / Alias Map whenever possible so names stay consistent. "
    "NEVER invent a creator name from generic genre/platform/spam tags "
    "(#travel, #photography, #video, #mega). "
    "If text evidence does not clearly name a creator, set creator=\"\". "
    "Output strict JSON only."
)


def _is_rate_limit_exception(exc: Exception) -> tuple[bool, float | None]:
    if isinstance(exc, AIRateLimitError):
        return True, exc.retry_after_sec
    txt = str(exc or "").lower()
    if "429" in txt or "resource_exhausted" in txt or "rate limit" in txt or "too many requests" in txt:
        return True, None
    return False, None


def _build_batch_prompt(
    batch_groups: list[dict[str, Any]],
    *,
    known_creators: list[str],
    alias_map: dict[str, str],
) -> str:
    compact_items = []
    for idx, g in enumerate(batch_groups):
        entry: dict[str, Any] = {
            "index": idx,
            "source": g.get("channel_title") or g.get("source_site") or "",
            "title": str(g.get("folder_name") or "")[:90],
        }
        cap = str(g.get("caption") or "").strip()
        if cap:
            entry["caption"] = cap[:300]
        tags = str(g.get("all_tags") or "").strip()
        if tags:
            entry["tags"] = tags[:120]
        s_files = [str(fn)[:80] for fn in (g.get("sample_filenames") or [])[:4] if str(fn).strip()]
        if s_files:
            entry["files"] = s_files
        compact_items.append(entry)

    alias_hints = [f"{k}->{v}" for k, v in list(alias_map.items())[:40]]
    parts = []
    if known_creators:
        parts.append(f"Known Canonical Creators (reuse exact spelling): {', '.join(known_creators[:90])}")
    if alias_hints:
        parts.append(f"Known Aliases: {', '.join(alias_hints)}")
    parts.append("Archive Sets (text metadata only):")
    parts.append(json.dumps(compact_items, ensure_ascii=False))
    parts.append(
        'Return JSON object: {"items": [{"index": 0, "creator": "#CanonicalOrEmpty", "character": "", '
        '"tags": ["#OptionalTag"], "confidence": "high|medium|low", "reason": "<=12 words"}]}'
    )
    return "\n".join(parts)


def estimate_uncategorized_cleanup(
    settings: Settings,
    db: Database,
    *,
    source_site: str = "",
    source_channel_id: int | None = None,
    set_group_keys: list[str] | None = None,
    uncategorized_only: bool = True,
    batch_size: int = DEFAULT_ORGANIZER_BATCH_SIZE,
    limit: int | None = None,
) -> dict[str, Any]:
    """Compute upfront batch count, token budget, and approximate USD cost before making any AI call."""
    eff_batch = max(1, min(60, int(batch_size or DEFAULT_ORGANIZER_BATCH_SIZE)))
    all_groups = db.list_uncategorized_groups(
        source_site=source_site,
        source_channel_id=source_channel_id,
        set_group_keys=set_group_keys,
        uncategorized_only=uncategorized_only,
        limit=None,
    )
    total_matching = len(all_groups)
    planned = all_groups[:limit] if (limit and limit > 0) else all_groups
    known_creators = db.list_canonical_creators_for_ai(limit=100)
    alias_map = db.load_creator_alias_map()
    ai_cfg = resolve_ai_config(settings, db)

    est_in = 0
    num_batches = 0
    for off in range(0, len(planned), eff_batch):
        chunk = planned[off : off + eff_batch]
        prompt = _build_batch_prompt(
            chunk, known_creators=known_creators, alias_map=alias_map
        )
        est_in += estimate_text_tokens(_ORGANIZER_SYSTEM_PROMPT) + estimate_text_tokens(prompt)
        num_batches += 1

    est_out = len(planned) * ESTIMATED_OUTPUT_TOKENS_PER_SET
    est_cost = estimate_token_cost_usd(ai_cfg.model, est_in, est_out)

    return {
        "total_matching_sets": total_matching,
        "planned_sets": len(planned),
        "batch_size": eff_batch,
        "estimated_batches": num_batches,
        "estimated_input_tokens": est_in,
        "estimated_output_tokens": est_out,
        "estimated_cost_usd": est_cost,
        "provider": ai_cfg.provider,
        "model": ai_cfg.model,
        "has_api_key": bool(ai_cfg.api_key or ai_cfg.provider == "ollama"),
        "known_creators_count": len(known_creators),
        "aliases_count": len(alias_map),
        "sample_sets": [
            {
                "set_group_key": g["set_group_key"],
                "title": g["folder_name"],
                "source_site": g["source_site"],
                "channel_title": g["channel_title"],
                "caption": g["caption"][:120],
            }
            for g in planned[:8]
        ],
        "set_group_keys": [g["set_group_key"] for g in planned],
    }


def _normalize_ai_suggestion(
    entry: dict[str, Any],
    group: dict[str, Any],
    *,
    alias_map: dict[str, str],
) -> dict[str, Any]:
    ignored = set(GENERIC_CATEGORY_TAGS_LOWER) | {x.lower() for x in IGNORED_CREATOR_TAGS}
    raw_creator_tag = str(entry.get("creator") or entry.get("creator_name") or "").strip()
    creator_tag_key = normalize_creator_key(raw_creator_tag)
    if not creator_tag_key or creator_tag_key in ignored or creator_tag_key.isdigit():
        norm_creator_tag = ""
    else:
        norm_creator_tag = resolve_alias_in_map(raw_creator_tag, alias_map)

    raw_char = str(entry.get("character") or "").strip().lstrip("#")
    char_key = normalize_creator_key(raw_char)
    if not char_key or char_key in ignored or char_key.isdigit() or char_key == normalize_creator_key(norm_creator_tag):
        norm_char = ""
    else:
        norm_char = " ".join(raw_char.split())[:50]

    existing_low = {
        tok.strip().lstrip("#").lower()
        for tok in str(group.get("all_tags") or "").split()
        if tok.strip()
    }
    raw_tags = entry.get("tags") or entry.get("extra_tags") or []
    if isinstance(raw_tags, str):
        raw_tags = raw_tags.split()
    added_tags: list[str] = []
    seen_added: set[str] = set()
    for tg in raw_tags:
        clean = str(tg or "").strip().lstrip("#")
        clean = "_".join(clean.split())
        if not clean:
            continue
        ck = normalize_creator_key(clean)
        canon = alias_map[ck] if ck in alias_map else f"#{clean}"
        clow = canon.lstrip("#").lower()
        if clow not in existing_low and clow not in seen_added:
            seen_added.add(clow)
            added_tags.append(canon)
    if norm_creator_tag and " " not in norm_creator_tag:
        c_low = norm_creator_tag.lstrip("#").lower()
        if c_low not in existing_low and c_low not in seen_added:
            seen_added.add(c_low)
            added_tags.insert(0, norm_creator_tag)
    if norm_char:
        ch_tag = f"#{'_'.join(norm_char.split())}"
        ch_low = ch_tag.lstrip("#").lower()
        if ch_low not in existing_low and ch_low not in seen_added:
            seen_added.add(ch_low)
            added_tags.append(ch_tag)

    conf = str(entry.get("confidence") or "low").strip().lower()
    if conf not in {"high", "medium", "low"}:
        conf = "low"
    reason = str(entry.get("reason") or "").strip()[:120]
    has_change = bool(norm_creator_tag or norm_char or added_tags)

    return {
        "set_group_key": group["set_group_key"],
        "lead_id": group.get("lead_id"),
        "source_site": group.get("source_site") or "",
        "channel_title": group.get("channel_title") or "",
        "folder_name": group.get("folder_name") or "",
        "caption": group.get("caption") or "",
        "existing_creator": group.get("creator_name") or "",
        "existing_tags": group.get("all_tags") or "",
        "sample_filenames": (group.get("sample_filenames") or [])[:4],
        "creator": norm_creator_tag,
        "character": norm_char,
        "added_tags": " ".join(added_tags),
        "confidence": conf,
        "reason": reason,
        "has_change": has_change,
    }


def _short_ai_error(exc: Exception, max_len: int = 160) -> str:
    msg = " ".join(str(exc or "").split())
    label = f"{type(exc).__name__}: {msg}" if msg else type(exc).__name__
    return label[:max_len] + ("…" if len(label) > max_len else "")


def _is_content_blocked_error(exc: Exception) -> bool:
    if isinstance(exc, AIContentBlockedError):
        return True
    txt = str(exc or "").lower()
    return any(tok in txt for tok in ("prohibited_content", "blockreason", "safety", "blocked", "prohibited", "refusal"))


def _deterministic_fallback_entry(
    group: dict[str, Any],
    *,
    ai_profile: dict[str, Any] | None = None,
    rule_profile: dict[str, Any] | None = None,
    alias_map: dict[str, str] | None = None,
    reason: str = "Deterministic fallback",
) -> dict[str, Any]:
    """Run upgraded local extractor (+ channel rules) when AI errors, omits, or returns Uncategorized."""
    cap = str(group.get("caption") or "").strip()
    raw_title = str(group.get("folder_name") or "").strip()
    clean_title = clean_synthetic_folder_name(raw_title) if raw_title else ""
    parsed = extract_smart_creator_metadata(
        cap or clean_title,
        profile=ai_profile,
        rule_profile=rule_profile,
        alias_map=alias_map,
    )
    if not parsed["creator_name"] and cap and clean_title:
        parsed_title = extract_smart_creator_metadata(
            clean_title,
            profile=ai_profile,
            rule_profile=rule_profile,
            alias_map=alias_map,
        )
        if parsed_title["creator_name"]:
            parsed = parsed_title
    tags = [t for t in str(parsed.get("all_tags") or "").split() if t]
    return {
        "creator": parsed.get("creator_name") or "",
        "character": parsed.get("character") or "",
        "tags": tags,
        "confidence": "medium" if parsed.get("creator_name") else "low",
        "reason": reason if parsed.get("creator_name") else (
            reason if "AI error:" in reason else "No match returned"
        ),
    }


def _is_recoverable_ai_error(exc: Exception) -> bool:
    """Return True for safety blocks, empty/JSON parse failures, or timeouts eligible for local fallback."""
    if isinstance(exc, (AIContentBlockedError, asyncio.TimeoutError, TimeoutError, json.JSONDecodeError, ValueError)):
        return True
    txt = str(exc or "").lower()
    return any(
        tok in txt
        for tok in ("prohibited_content", "blockreason", "safety", "blocked", "prohibited", "refusal", "json", "parse", "timeout", "empty response")
    )


def _merge_usage(dst: dict[str, int], src: dict[str, Any]) -> None:
    for k in ("input_tokens", "output_tokens", "thinking_tokens", "total_tokens"):
        dst[k] = int(dst.get(k) or 0) + int(src.get(k) or 0)


async def analyze_uncategorized_batch(
    batch_groups: list[dict[str, Any]],
    *,
    settings: Settings,
    db: Database,
    ai_client: Any | None = None,
    known_creators: list[str] | None = None,
    alias_map: dict[str, str] | None = None,
    _bisect_budget: dict[str, int] | None = None,
) -> dict[str, Any]:
    """Execute one compact text-only AI call against up to ~50 grouped sets with safety bisection & deterministic fallback."""
    if not batch_groups:
        return {"suggestions": [], "usage": {"input_tokens": 0, "output_tokens": 0, "thinking_tokens": 0, "total_tokens": 0}, "cost_usd": 0.0, "provider": "", "model": ""}

    ai_cfg = resolve_ai_config(settings, db)
    eff_client = ai_client
    if eff_client is None:
        if ai_cfg.provider != "ollama" and not ai_cfg.api_key:
            raise RuntimeError(
                f"No API key configured for AI provider '{ai_cfg.provider}'. Open AI Settings to configure one."
            )
        eff_client = MultiProviderAIClient(ai_cfg)

    known = known_creators if known_creators is not None else db.list_canonical_creators_for_ai(limit=100)
    amap = alias_map if alias_map is not None else db.load_creator_alias_map()
    ch_ai_profiles: dict[int, dict[str, Any]] = {}
    ch_rule_profiles: dict[int, dict[str, Any]] = {}
    try:
        for ch in db.list_telegram_channels():
            cid = int(ch["channel_id"])
            ch_ai_profiles[cid] = ch.get("ai_profile") or {}
            if ch.get("rule_profile"):
                ch_rule_profiles[cid] = ch["rule_profile"]
    except Exception:
        pass

    budget = _bisect_budget if _bisect_budget is not None else {"calls_used": 0, "max_calls": MAX_BISECT_CALLS_PER_BATCH}
    budget["calls_used"] += 1

    user_prompt = _build_batch_prompt(batch_groups, known_creators=known, alias_map=amap)
    ai_failed_reason = ""

    try:
        if hasattr(eff_client, "complete_json_with_meta"):
            res = await eff_client.complete_json_with_meta(
                system_prompt=_ORGANIZER_SYSTEM_PROMPT,
                user_prompt=user_prompt,
                image_base64_png=None,
                timeout_sec=55.0,
                minimal_thinking=True,
            )
            data = res.get("data") or {}
            usage = res.get("usage") or {}
            provider = str(res.get("provider") or ai_cfg.provider)
            model = str(res.get("model") or ai_cfg.model)
        else:
            data = await eff_client.complete_json(
                system_prompt=_ORGANIZER_SYSTEM_PROMPT,
                user_prompt=user_prompt,
                image_base64_png=None,
                timeout_sec=55.0,
            )
            usage = {
                "input_tokens": estimate_text_tokens(_ORGANIZER_SYSTEM_PROMPT + user_prompt),
                "output_tokens": estimate_text_tokens(json.dumps(data, ensure_ascii=False)),
                "thinking_tokens": 0,
                "total_tokens": 0,
            }
            usage["total_tokens"] = usage["input_tokens"] + usage["output_tokens"]
            provider = ai_cfg.provider
            model = ai_cfg.model
    except Exception as exc:
        is_rl, _ = _is_rate_limit_exception(exc)
        if is_rl or not _is_recoverable_ai_error(exc):
            raise
        if (
            _is_content_blocked_error(exc)
            and len(batch_groups) > 1
            and budget["calls_used"] + 2 <= budget["max_calls"]
        ):
            logger.warning(
                "AI organizer batch of %d blocked (%s); bisecting to isolate offending caption(s).",
                len(batch_groups),
                _short_ai_error(exc),
            )
            mid = len(batch_groups) // 2
            left_res = await analyze_uncategorized_batch(
                batch_groups[:mid],
                settings=settings,
                db=db,
                ai_client=eff_client,
                known_creators=known,
                alias_map=amap,
                _bisect_budget=budget,
            )
            right_res = await analyze_uncategorized_batch(
                batch_groups[mid:],
                settings=settings,
                db=db,
                ai_client=eff_client,
                known_creators=known,
                alias_map=amap,
                _bisect_budget=budget,
            )
            merged_usage = {"input_tokens": 0, "output_tokens": 0, "thinking_tokens": 0, "total_tokens": 0}
            _merge_usage(merged_usage, left_res.get("usage") or {})
            _merge_usage(merged_usage, right_res.get("usage") or {})
            eff_model = left_res.get("model") or right_res.get("model") or ai_cfg.model
            return {
                "suggestions": list(left_res.get("suggestions") or []) + list(right_res.get("suggestions") or []),
                "usage": merged_usage,
                "cost_usd": estimate_token_cost_usd(
                    eff_model, merged_usage["input_tokens"], merged_usage["output_tokens"]
                ),
                "provider": left_res.get("provider") or right_res.get("provider") or ai_cfg.provider,
                "model": eff_model,
            }

        logger.warning(
            "AI organizer batch of %d fell back to deterministic extraction: %s",
            len(batch_groups),
            _short_ai_error(exc),
            exc_info=True,
        )
        data = {}
        usage = {"input_tokens": 0, "output_tokens": 0, "thinking_tokens": 0, "total_tokens": 0}
        provider = ai_cfg.provider
        model = ai_cfg.model
        ai_failed_reason = f"Deterministic fallback (AI error: {_short_ai_error(exc)})"

    by_idx: dict[int, dict[str, Any]] = {}
    raw_items = data.get("items") if isinstance(data, dict) else None
    if isinstance(raw_items, list):
        for entry in raw_items:
            if not isinstance(entry, dict):
                continue
            idx = entry.get("index")
            if isinstance(idx, int) and 0 <= idx < len(batch_groups):
                by_idx[idx] = entry

    suggestions: list[dict[str, Any]] = []
    for idx, grp in enumerate(batch_groups):
        cid = int(grp.get("source_channel_id") or 0)
        entry = by_idx.get(idx)
        norm = (
            _normalize_ai_suggestion(entry, grp, alias_map=amap)
            if entry is not None
            else None
        )
        if norm is None or not norm.get("creator"):
            fb_reason = ai_failed_reason or "Deterministic fallback (AI empty/uncategorized)"
            fb_entry = _deterministic_fallback_entry(
                grp,
                ai_profile=ch_ai_profiles.get(cid),
                rule_profile=ch_rule_profiles.get(cid),
                alias_map=amap,
                reason=fb_reason,
            )
            fb_norm = _normalize_ai_suggestion(fb_entry, grp, alias_map=amap)
            if fb_norm.get("creator"):
                norm = fb_norm
            elif norm is None:
                norm = fb_norm
        suggestions.append(norm)

    cost = estimate_token_cost_usd(
        model, int(usage.get("input_tokens") or 0), int(usage.get("output_tokens") or 0)
    )
    return {
        "suggestions": suggestions,
        "usage": usage,
        "cost_usd": cost,
        "provider": provider,
        "model": model,
    }


class AIOrganizerRunManager:
    """Manages background dry-run batched AI organizer sessions with pause/stop and 429 backoff."""

    def __init__(
        self,
        settings: Settings,
        db: Database,
        *,
        ai_client: Any | None = None,
        rate_limit_base_backoff_sec: float = 4.0,
        max_rate_limit_retries: int = 3,
    ) -> None:
        self.settings = settings
        self.db = db
        self.ai_client = ai_client
        self.rate_limit_base_backoff_sec = float(rate_limit_base_backoff_sec)
        self.max_rate_limit_retries = int(max_rate_limit_retries)
        self._runs: dict[str, dict[str, Any]] = {}
        self._tasks: dict[str, asyncio.Task[Any]] = {}

    def start_run(
        self,
        *,
        source_site: str = "",
        source_channel_id: int | None = None,
        set_group_keys: list[str] | None = None,
        uncategorized_only: bool = True,
        batch_size: int = DEFAULT_ORGANIZER_BATCH_SIZE,
        limit: int | None = None,
    ) -> dict[str, Any]:
        eff_batch = max(1, min(60, int(batch_size or DEFAULT_ORGANIZER_BATCH_SIZE)))
        groups = self.db.list_uncategorized_groups(
            source_site=source_site,
            source_channel_id=source_channel_id,
            set_group_keys=set_group_keys,
            uncategorized_only=uncategorized_only,
            limit=limit,
        )
        known = self.db.list_canonical_creators_for_ai(limit=100)
        alias_map = self.db.load_creator_alias_map()
        ai_cfg = resolve_ai_config(self.settings, self.db)

        run_id = secrets.token_hex(8)
        total_batches = math.ceil(len(groups) / eff_batch) if groups else 0
        run_state: dict[str, Any] = {
            "run_id": run_id,
            "status": "completed" if not groups else "running",
            "stage": "done" if not groups else "running",
            "provider": ai_cfg.provider,
            "model": ai_cfg.model,
            "batch_size": eff_batch,
            "total_sets": len(groups),
            "processed_sets": 0,
            "completed_batches": 0,
            "total_batches": total_batches,
            "next_batch_index": 0,
            "input_tokens": 0,
            "output_tokens": 0,
            "thinking_tokens": 0,
            "estimated_cost_usd": 0.0,
            "rate_limit_wait_sec": 0.0,
            "rate_limit_retries": 0,
            "error_text": "",
            "created_at": utc_now_iso(),
            "finished_at": utc_now_iso() if not groups else None,
            "suggestions": [],
            "_groups": groups,
            "_known_creators": known,
            "_alias_map": alias_map,
            "_pause_requested": False,
            "_stop_requested": False,
        }
        self._runs[run_id] = run_state
        if len(self._runs) > 25:
            # Prune oldest completed runs lazily
            oldest = sorted(
                (k for k, v in self._runs.items() if k != run_id and v.get("status") != "running"),
                key=lambda k: self._runs[k].get("created_at", ""),
            )
            for k in oldest[:-10]:
                self._runs.pop(k, None)

        if groups:
            task = asyncio.create_task(self._execute_run(run_id))
            self._tasks[run_id] = task
        return self._public_view(run_state)

    def _public_view(self, run: dict[str, Any]) -> dict[str, Any]:
        return {k: v for k, v in run.items() if not k.startswith("_")}

    def get_run(self, run_id: str) -> dict[str, Any] | None:
        run = self._runs.get(run_id)
        return self._public_view(run) if run else None

    def pause_run(self, run_id: str) -> dict[str, Any] | None:
        run = self._runs.get(run_id)
        if not run:
            return None
        if run["status"] == "running":
            run["_pause_requested"] = True
            run["status"] = "paused"
            run["stage"] = "paused"
        return self._public_view(run)

    def stop_run(self, run_id: str) -> dict[str, Any] | None:
        run = self._runs.get(run_id)
        if not run:
            return None
        run["_stop_requested"] = True
        if run["status"] in {"running", "paused"}:
            run["status"] = "stopped"
            run["stage"] = "stopped"
            run["finished_at"] = utc_now_iso()
        return self._public_view(run)

    def resume_run(self, run_id: str) -> dict[str, Any] | None:
        run = self._runs.get(run_id)
        if not run:
            return None
        if run["status"] == "paused" and not run["_stop_requested"]:
            run["_pause_requested"] = False
            run["error_text"] = ""
            run["rate_limit_wait_sec"] = 0.0
            run["status"] = "running"
            run["stage"] = "running"
            existing_task = self._tasks.get(run_id)
            if existing_task is None or existing_task.done():
                self._tasks[run_id] = asyncio.create_task(self._execute_run(run_id))
        return self._public_view(run)

    async def _sleep_interruptible(self, run: dict[str, Any], seconds: float) -> bool:
        """Sleep up to `seconds` in small steps; return False if paused or stopped mid-wait."""
        rem = max(0.0, float(seconds))
        while rem > 0:
            if run["_stop_requested"] or run["_pause_requested"]:
                run["rate_limit_wait_sec"] = 0.0
                return False
            run["rate_limit_wait_sec"] = round(rem, 1)
            slice_s = min(0.2, rem)
            await asyncio.sleep(slice_s)
            rem -= slice_s
        run["rate_limit_wait_sec"] = 0.0
        return not (run["_stop_requested"] or run["_pause_requested"])

    async def _execute_run(self, run_id: str) -> None:
        run = self._runs.get(run_id)
        if not run:
            return
        groups: list[dict[str, Any]] = run["_groups"]
        eff_batch = int(run["batch_size"])
        total_batches = int(run["total_batches"])

        try:
            while int(run["next_batch_index"]) < total_batches:
                if run["_stop_requested"]:
                    run["status"] = "stopped"
                    run["stage"] = "stopped"
                    run["finished_at"] = utc_now_iso()
                    return
                if run["_pause_requested"]:
                    run["status"] = "paused"
                    run["stage"] = "paused"
                    return

                b_idx = int(run["next_batch_index"])
                chunk = groups[b_idx * eff_batch : (b_idx + 1) * eff_batch]
                if not chunk:
                    run["next_batch_index"] = b_idx + 1
                    continue

                attempt = 0
                while True:
                    if run["_stop_requested"]:
                        run["status"] = "stopped"
                        run["stage"] = "stopped"
                        run["finished_at"] = utc_now_iso()
                        return
                    if run["_pause_requested"]:
                        run["status"] = "paused"
                        run["stage"] = "paused"
                        return

                    run["stage"] = "calling_ai"
                    try:
                        res = await analyze_uncategorized_batch(
                            chunk,
                            settings=self.settings,
                            db=self.db,
                            ai_client=self.ai_client,
                            known_creators=run["_known_creators"],
                            alias_map=run["_alias_map"],
                        )
                        break
                    except asyncio.CancelledError:
                        run["status"] = "stopped"
                        run["stage"] = "stopped"
                        run["finished_at"] = utc_now_iso()
                        return
                    except Exception as exc:
                        is_rl, retry_after = _is_rate_limit_exception(exc)
                        if is_rl and attempt < self.max_rate_limit_retries:
                            attempt += 1
                            run["rate_limit_retries"] = int(run["rate_limit_retries"]) + 1
                            wait_sec = retry_after if retry_after is not None else min(
                                60.0, self.rate_limit_base_backoff_sec * (2 ** (attempt - 1))
                            )
                            run["stage"] = "rate_limit_backoff"
                            run["error_text"] = (
                                f"Rate limit (429) on batch {b_idx + 1}/{total_batches}; retrying in {wait_sec:.0f}s..."
                            )
                            cont = await self._sleep_interruptible(run, wait_sec)
                            if not cont:
                                if run["_stop_requested"]:
                                    run["status"] = "stopped"
                                    run["stage"] = "stopped"
                                    run["finished_at"] = utc_now_iso()
                                else:
                                    run["status"] = "paused"
                                    run["stage"] = "paused"
                                return
                            run["error_text"] = ""
                            continue
                        if is_rl:
                            run["status"] = "paused"
                            run["stage"] = "rate_limit_paused"
                            run["_pause_requested"] = True
                            run["error_text"] = (
                                f"Paused on HTTP 429 rate limit after {run['completed_batches']} batch(es). "
                                f"Review already-fetched suggestions or click Resume."
                            )
                            return
                        run["status"] = "error"
                        run["stage"] = "error"
                        run["error_text"] = f"{type(exc).__name__}: {exc}"
                        run["finished_at"] = utc_now_iso()
                        return

                run["suggestions"].extend(res["suggestions"])
                run["processed_sets"] = int(run["processed_sets"]) + len(chunk)
                run["completed_batches"] = int(run["completed_batches"]) + 1
                run["next_batch_index"] = b_idx + 1
                usage = res.get("usage") or {}
                run["input_tokens"] = int(run["input_tokens"]) + int(usage.get("input_tokens") or 0)
                run["output_tokens"] = int(run["output_tokens"]) + int(usage.get("output_tokens") or 0)
                run["thinking_tokens"] = int(run["thinking_tokens"]) + int(usage.get("thinking_tokens") or 0)
                run["estimated_cost_usd"] = round(
                    float(run["estimated_cost_usd"]) + float(res.get("cost_usd") or 0.0), 6
                )
                if res.get("provider"):
                    run["provider"] = res["provider"]
                if res.get("model"):
                    run["model"] = res["model"]
                run["error_text"] = ""

            if run["_stop_requested"]:
                run["status"] = "stopped"
                run["stage"] = "stopped"
            elif run["_pause_requested"]:
                run["status"] = "paused"
                run["stage"] = "paused"
                return
            else:
                run["status"] = "completed"
                run["stage"] = "done"
            run["finished_at"] = utc_now_iso()
        finally:
            self._tasks.pop(run_id, None)
