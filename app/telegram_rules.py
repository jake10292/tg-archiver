"""Local Python Telegram channel rule engine & AI one-time rule proposal helpers."""

from __future__ import annotations

import json
import re
from typing import Any

from app.ai_client import MultiProviderAIClient, resolve_ai_config
from app.config import Settings
from app.db import (
    CREATOR_LABEL_RE,
    GENERIC_CATEGORY_TAGS_LOWER,
    HASHTAG_RE,
    IGNORED_CREATOR_TAGS,
    REPLY_PREFIX_RE,
    Database,
    extract_tags_from_caption,
    format_creator_canonical,
    normalize_creator_key,
    resolve_alias_in_map,
    strip_promo_footer_lines,
    utc_now_iso,
)

VALID_HASHTAG_STRATEGIES = (
    "first_non_generic",
    "pre_label_tag",
    "labeled_only",
    "first_line_tag",
)
VALID_LINE_POSITIONS = ("any", "first_line", "after_label")
VALID_REPLY_BEHAVIORS = ("default", "inherit_parent", "standalone")

MAX_PATTERN_COUNT = 25
MAX_PATTERN_LEN = 350
MAX_RULE_INPUT_LEN = 2500

# Heuristic guard rejecting obvious catastrophic-backtracking nested quantifiers.
_REDOS_NESTED_QUANTIFIER_RE = re.compile(
    r"\([^()]*[+*][^()]*\)\s*(?:[+*]|\{\d+,\d*\})"
)

# Shared by live sync and the channel rule preview.
PROMO_STRONG_RE = re.compile(
    r"^\s*(?:#(?:promo|ad|sponsored|crosspromo)|paid promotion|advertise here|"
    r"click below to verify|claim your free prize|limited time offer|buy followers)\b",
    re.IGNORECASE,
)


def default_channel_rule_profile() -> dict[str, Any]:
    """Return a clean default Channel Rule Profile structure."""
    return {
        "enabled": False,
        "version": 1,
        "creator_regexes": [],
        "character_regexes": [],
        "hashtag_strategy": "first_non_generic",
        "line_position_hint": "any",
        "generic_tags": [],
        "promo_skip_keywords": [],
        "promo_skip_regexes": [],
        "caption_strip_regexes": [],
        "reply_thread_behavior": "default",
        "summary": "",
        "source": "manual",
        "updated_at": "",
    }


def _clean_str_list(raw: Any, *, max_items: int = 40, strip_hash: bool = False) -> list[str]:
    if raw is None:
        return []
    if isinstance(raw, str):
        items = [ln.strip() for ln in raw.splitlines() if ln.strip()]
    elif isinstance(raw, (list, tuple)):
        items = [str(x).strip() for x in raw if str(x).strip()]
    else:
        return []
    out: list[str] = []
    seen: set[str] = set()
    for it in items:
        val = it.lstrip("#").strip() if strip_hash else it
        if not val or val in seen:
            continue
        seen.add(val)
        out.append(val)
        if len(out) >= max_items:
            break
    return out


def compile_safe_regex(pattern: str) -> tuple[re.Pattern[str] | None, str | None]:
    """Validate and compile a regex pattern safely, guarding against syntax errors and ReDoS."""
    pat = str(pattern or "").strip()
    if not pat:
        return None, "Empty regex pattern"
    if len(pat) > MAX_PATTERN_LEN:
        return None, f"Pattern exceeds {MAX_PATTERN_LEN} characters: {pat[:40]}..."
    if _REDOS_NESTED_QUANTIFIER_RE.search(pat):
        return None, f"Pattern rejected (nested quantifier risk): {pat[:60]}"
    try:
        return re.compile(pat, re.IGNORECASE | re.MULTILINE), None
    except re.error as exc:
        return None, f"Invalid regex '{pat[:60]}': {exc}"


def normalize_channel_rule_profile(
    raw: dict[str, Any] | None,
    *,
    strict: bool = False,
) -> tuple[dict[str, Any], list[str]]:
    """Sanitize and validate a Channel Rule Profile JSON object."""
    base = default_channel_rule_profile()
    data = dict(raw or {})
    errors: list[str] = []

    base["enabled"] = bool(data.get("enabled", False))
    base["version"] = int(data.get("version") or 1)

    for reg_field in (
        "creator_regexes",
        "character_regexes",
        "promo_skip_regexes",
        "caption_strip_regexes",
    ):
        cleaned_list: list[str] = []
        for pat in _clean_str_list(data.get(reg_field), max_items=MAX_PATTERN_COUNT):
            compiled, err = compile_safe_regex(pat)
            if compiled is None:
                msg = f"{reg_field}: {err}"
                if strict:
                    errors.append(msg)
                continue
            cleaned_list.append(pat)
        base[reg_field] = cleaned_list

    h_strat = str(data.get("hashtag_strategy") or "first_non_generic").strip().lower()
    base["hashtag_strategy"] = (
        h_strat if h_strat in VALID_HASHTAG_STRATEGIES else "first_non_generic"
    )

    l_pos = str(data.get("line_position_hint") or "any").strip().lower()
    base["line_position_hint"] = l_pos if l_pos in VALID_LINE_POSITIONS else "any"

    r_beh = str(data.get("reply_thread_behavior") or "default").strip().lower()
    base["reply_thread_behavior"] = (
        r_beh if r_beh in VALID_REPLY_BEHAVIORS else "default"
    )

    # Generic tags can come comma/space/newline separated
    raw_gen = data.get("generic_tags")
    if isinstance(raw_gen, str):
        gen_tokens = [x.strip() for x in re.split(r"[\s,\uff0c]+", raw_gen) if x.strip()]
    else:
        gen_tokens = raw_gen
    base["generic_tags"] = _clean_str_list(gen_tokens, max_items=60, strip_hash=True)

    raw_kw = data.get("promo_skip_keywords")
    if raw_kw is None and data.get("promo_keywords") is not None:
        raw_kw = data.get("promo_keywords")
    if isinstance(raw_kw, str):
        kw_tokens = [x.strip() for x in re.split(r"[\n,\uff0c]+", raw_kw) if x.strip()]
    else:
        kw_tokens = raw_kw
    base["promo_skip_keywords"] = _clean_str_list(kw_tokens, max_items=40)

    base["summary"] = str(data.get("summary") or "")[:240].strip()
    base["source"] = str(data.get("source") or "manual")[:40].strip() or "manual"
    base["updated_at"] = str(data.get("updated_at") or utc_now_iso())
    return base, errors


def _extract_group_text(match: re.Match[str]) -> str:
    if match.lastindex:
        for i in range(1, match.lastindex + 1):
            val = match.group(i)
            if val and str(val).strip():
                return str(val).strip()
    return str(match.group(0) or "").strip()


def _clean_extracted_name(raw_val: str) -> str:
    val = str(raw_val or "").strip().lstrip("#").strip()
    val = val.strip("[]()\uff08\uff09<>\u300a\u300b\u3010\u3011\"'`~")
    val = val.rstrip(":\uff1a,\uff0c.\u3002!\uff01?\uff1f")
    val = " ".join(val.split())
    return val[:60]


def _merge_tag_tokens(*tag_inputs: str) -> str:
    ordered: list[str] = []
    seen: set[str] = set()
    for raw in tag_inputs:
        for tok in str(raw or "").split():
            t = tok.strip()
            if not t:
                continue
            if not t.startswith("#"):
                t = f"#{t}"
            if len(t) <= 1:
                continue
            low = t.lower()
            if low not in seen:
                seen.add(low)
                ordered.append(t)
    return " ".join(ordered)


def apply_channel_rules_to_text(
    caption: str,
    *,
    rule_profile: dict[str, Any] | None = None,
    ai_profile: dict[str, Any] | None = None,
    alias_map: dict[str, str] | None = None,
) -> dict[str, Any]:
    """Run local Python channel rules safely against a caption, falling back to default parser."""
    raw_caption = str(caption or "")
    rule_errors: list[str] = []

    base_generic = set(GENERIC_CATEGORY_TAGS_LOWER) | {x.lower() for x in IGNORED_CREATOR_TAGS}
    merged_aliases: dict[str, str] = {}
    for k, v in ((ai_profile or {}).get("known_aliases") or {}).items():
        nk = normalize_creator_key(k)
        nv = format_creator_canonical(v)
        if nk and nv and normalize_creator_key(nv) not in base_generic:
            merged_aliases[nk] = nv
    for k, v in (alias_map or {}).items():
        nk = normalize_creator_key(k)
        nv = format_creator_canonical(v)
        if nk and nv:
            merged_aliases[nk] = nv

    # Guard against AI channel profiles mistakenly putting known creator alias targets inside generic_tags.
    alias_target_keys = {normalize_creator_key(v) for v in merged_aliases.values() if normalize_creator_key(v)}
    extra_ignored: list[str] = []
    for t in (ai_profile or {}).get("generic_tags") or []:
        t_clean = str(t).strip().lstrip("#")
        if t_clean and normalize_creator_key(t_clean) not in alias_target_keys:
            extra_ignored.append(t_clean)

    rules_active = bool(isinstance(rule_profile, dict) and rule_profile.get("enabled"))
    norm_rules = None
    if isinstance(rule_profile, dict) and rules_active:
        norm_rules, norm_errs = normalize_channel_rule_profile(rule_profile, strict=False)
        rule_errors.extend(norm_errs)
        extra_ignored.extend(norm_rules.get("generic_tags") or [])

    ignored_lower = set(GENERIC_CATEGORY_TAGS_LOWER) | {x.lower() for x in IGNORED_CREATOR_TAGS}
    for t in extra_ignored:
        ignored_lower.add(t.lower())

    bounded_raw = raw_caption[:MAX_RULE_INPUT_LEN]

    # 1. Promo / ad keyword & regex matching
    #    - PROMO_STRONG_RE and explicit user rule_profile skip rules always mark pure promo.
    #    - AI-inferred ai_profile["promo_keywords"] often match footer CTAs (e.g. subscribe now or t.me/),
    #      so strip those footer lines first and only treat the post as promo if nothing meaningful remains.
    matched_promo = ""
    if PROMO_STRONG_RE.search(bounded_raw):
        matched_promo = "baseline_promo"
    ai_promo_kws = [
        str(kw or "").strip()
        for kw in ((ai_profile or {}).get("promo_keywords") or [])
        if str(kw or "").strip() and len(str(kw or "").strip()) >= 2
    ]
    if not matched_promo and norm_rules is not None:
        low_raw = bounded_raw.lower()
        for kw in norm_rules.get("promo_skip_keywords") or []:
            ck = str(kw or "").strip().lower()
            if ck and len(ck) >= 2 and ck in low_raw:
                matched_promo = "rule_promo_keyword"
                break
        if not matched_promo:
            for pat in norm_rules.get("promo_skip_regexes") or []:
                compiled, err = compile_safe_regex(pat)
                if compiled is None:
                    if err:
                        rule_errors.append(err)
                    continue
                try:
                    if compiled.search(bounded_raw):
                        matched_promo = "rule_promo_regex"
                        break
                except Exception as exc:
                    rule_errors.append(f"Promo regex error '{pat}': {exc}")

    # 2. Strip boilerplate/ads via caption_strip_regexes & promo footer tails before parsing names
    working = REPLY_PREFIX_RE.sub("", raw_caption).replace("]", " ")
    working_bounded = working[:MAX_RULE_INPUT_LEN]
    ai_kw_hit = bool(
        ai_promo_kws and any(kw.lower() in working_bounded.lower() for kw in ai_promo_kws)
    )
    if ai_kw_hit:
        stripped_ai = strip_promo_footer_lines(working_bounded, extra_keywords=ai_promo_kws)
        if not matched_promo and not stripped_ai.strip():
            matched_promo = "ai_promo_keyword"
        elif stripped_ai.strip():
            working_bounded = stripped_ai
    else:
        stripped_ft = strip_promo_footer_lines(working_bounded)
        if stripped_ft.strip():
            working_bounded = stripped_ft
    if norm_rules is not None:
        for pat in norm_rules.get("caption_strip_regexes") or []:
            compiled, err = compile_safe_regex(pat)
            if compiled is None:
                if err:
                    rule_errors.append(err)
                continue
            try:
                working_bounded = compiled.sub(" ", working_bounded)
            except Exception as exc:
                rule_errors.append(f"Strip regex error '{pat}': {exc}")
        working_bounded = " | ".join(
            ln.strip() for ln in re.split(r"[\r\n]+", working_bounded) if ln.strip()
        )

    cleaned_caption = working_bounded.strip()

    # 3. Extract optional Character via character_regexes
    character = ""
    if norm_rules is not None:
        for pat in norm_rules.get("character_regexes") or []:
            compiled, err = compile_safe_regex(pat)
            if compiled is None:
                if err:
                    rule_errors.append(err)
                continue
            try:
                m = compiled.search(cleaned_caption or bounded_raw)
                if m:
                    cand_ch = _clean_extracted_name(_extract_group_text(m))
                    if cand_ch and not cand_ch.isdigit() and cand_ch.lower() not in ignored_lower:
                        character = cand_ch
                        break
            except Exception as exc:
                rule_errors.append(f"Character regex error '{pat}': {exc}")

    # 4. Extract Creator via enabled custom rules, then hashtag strategy, then default fallback
    rule_creator = ""
    matched_rule = matched_promo or "none"

    if norm_rules is not None:
        target_text = cleaned_caption or working
        line_hint = norm_rules.get("line_position_hint") or "any"
        if line_hint == "first_line":
            first_line = next((ln.strip() for ln in re.split(r"[\r\n|]+", target_text) if ln.strip()), "")
            search_targets = [first_line, target_text] if first_line else [target_text]
        else:
            search_targets = [target_text]

        # 4a. Custom creator regexes
        for pat in norm_rules.get("creator_regexes") or []:
            compiled, err = compile_safe_regex(pat)
            if compiled is None:
                if err:
                    rule_errors.append(err)
                continue
            for stxt in search_targets:
                if not stxt:
                    continue
                try:
                    m = compiled.search(stxt)
                    if not m:
                        continue
                    cand = _clean_extracted_name(_extract_group_text(m))
                    ckey = normalize_creator_key(cand)
                    if not ckey or ckey in ignored_lower or ckey.isdigit():
                        continue
                    rule_creator = resolve_alias_in_map(cand, merged_aliases)
                    matched_rule = "creator_regex"
                    break
                except Exception as exc:
                    rule_errors.append(f"Creator regex error '{pat}': {exc}")
            if rule_creator:
                break

        # 4b. Hashtag/line strategy when custom regex didn't match
        if not rule_creator and not matched_promo:
            strat = norm_rules.get("hashtag_strategy") or "first_non_generic"
            if strat == "first_line_tag":
                first_ln = next((ln.strip() for ln in re.split(r"[\r\n|]+", target_text) if ln.strip()), "")
                for tag in HASHTAG_RE.findall(first_ln):
                    tc = _clean_extracted_name(tag)
                    tk = normalize_creator_key(tc)
                    if not tk or tk.isdigit():
                        continue
                    if tk in merged_aliases or tk not in ignored_lower:
                        rule_creator = resolve_alias_in_map(tc, merged_aliases)
                        matched_rule = "first_line_tag"
                        break
            elif strat == "labeled_only":
                m_lbl = CREATOR_LABEL_RE.search(target_text)
                if m_lbl:
                    tc = _clean_extracted_name(m_lbl.group(1))
                    tk = normalize_creator_key(tc)
                    if tk and tk not in ignored_lower and not tk.isdigit():
                        rule_creator = resolve_alias_in_map(tc, merged_aliases)
                        matched_rule = "labeled_only"

    # 4c. Always extract default tags & fall back cleanly to default parser
    def_source = cleaned_caption if cleaned_caption else raw_caption
    def_creator_tag, def_tags = extract_tags_from_caption(
        def_source,
        extra_ignored=extra_ignored,
        known_aliases=merged_aliases,
    )
    if def_creator_tag:
        def_creator_tag = resolve_alias_in_map(def_creator_tag, merged_aliases)

    final_creator_tag = rule_creator or ("" if matched_promo else def_creator_tag)
    if final_creator_tag and matched_rule == "none":
        matched_rule = "fallback"

    # Avoid setting character equal to creator
    if character and normalize_creator_key(character) == normalize_creator_key(final_creator_tag):
        character = ""

    extra_tag_tokens: list[str] = []
    if final_creator_tag and " " not in final_creator_tag:
        extra_tag_tokens.append(final_creator_tag)
    if character:
        ch_tok = "_".join(character.split())
        if ch_tok:
            extra_tag_tokens.append(f"#{ch_tok}")

    # Normalize existing hashtags via aliases too
    rewritten_def = []
    for tg in (def_tags or "").split():
        core = tg.lstrip("#").strip()
        if not core:
            continue
        ck = normalize_creator_key(core)
        rewritten_def.append(merged_aliases[ck] if ck in merged_aliases else f"#{core}")

    all_tags = _merge_tag_tokens(" ".join(rewritten_def), " ".join(extra_tag_tokens))

    return {
        "creator_name": final_creator_tag,
        "character": character,
        "all_tags": all_tags,
        "cleaned_caption": cleaned_caption,
        "is_promo": bool(matched_promo),
        "matched_rule": matched_rule,
        "rule_errors": rule_errors,
    }


def preview_channel_rules_on_samples(
    samples: list[dict[str, Any]],
    *,
    rule_profile: dict[str, Any],
    ai_profile: dict[str, Any] | None = None,
    alias_map: dict[str, str] | None = None,
) -> dict[str, Any]:
    """Run local Python rules against sampled captions and return per-sample extraction preview."""
    norm_rules, errors = normalize_channel_rule_profile(rule_profile, strict=True)
    # Preview evaluates the edited rules as active even before user clicks 'Save & Enable'
    eval_rules = dict(norm_rules)
    eval_rules["enabled"] = True

    rows: list[dict[str, Any]] = []
    matched_count = 0
    promo_count = 0
    for idx, sm in enumerate(samples):
        text = str(sm.get("text") or sm.get("caption") or "").strip()
        res = apply_channel_rules_to_text(
            text,
            rule_profile=eval_rules,
            ai_profile=ai_profile,
            alias_map=alias_map,
        )
        if res["creator_name"]:
            matched_count += 1
        if res["is_promo"]:
            promo_count += 1
        rows.append(
            {
                "index": idx,
                "msg_id": sm.get("msg_id"),
                "is_comment": bool(sm.get("is_comment", False)),
                "parent_msg_id": sm.get("parent_msg_id"),
                "source_text": text[:260],
                "creator_name": res["creator_name"],
                "character": res["character"],
                "all_tags": res["all_tags"],
                "cleaned_caption": res["cleaned_caption"][:200],
                "is_promo": res["is_promo"],
                "matched_rule": res["matched_rule"],
                "existing_creator": str(sm.get("existing_creator") or ""),
            }
        )

    return {
        "valid": len(errors) == 0,
        "validation_errors": errors,
        "rule_profile": norm_rules,
        "total_samples": len(samples),
        "matched_count": matched_count,
        "promo_skipped_count": promo_count,
        "results": rows,
    }


async def propose_channel_rules_with_ai(
    *,
    channel_id: int,
    title: str,
    username: str,
    samples: list[dict[str, Any]],
    settings: Settings,
    db: Database,
    ai_client: MultiProviderAIClient | None = None,
    existing_rule_profile: dict[str, Any] | None = None,
) -> dict[str, Any]:
    """Call AI ONCE on compact text-only channel captions to propose structured local parsing rules."""
    eff_client = ai_client
    if eff_client is None:
        ai_cfg = resolve_ai_config(settings, db)
        if ai_cfg.provider != "ollama" and not ai_cfg.api_key:
            raise RuntimeError(
                f"No API key configured for AI provider '{ai_cfg.provider}'. Open AI Settings to add one."
            )
        eff_client = MultiProviderAIClient(ai_cfg)

    known_creators = db.list_canonical_creators_for_ai(limit=50)
    digest_lines: list[str] = []
    for idx, sm in enumerate(samples[:30]):
        mid = sm.get("msg_id") or idx
        flags = "comment" if sm.get("is_comment") else "post"
        pid = f" reply_to={sm['parent_msg_id']}" if sm.get("parent_msg_id") else ""
        txt = str(sm.get("text") or sm.get("caption") or "").replace("\n", " / ").strip()[:240]
        digest_lines.append(f"[{idx} id={mid} {flags}{pid}] {txt}")

    sys_prompt = (
        "You design SAFE, valid Python regular expressions (re.IGNORECASE) and keyword rules to parse Telegram photography/media channel captions. "
        "Keep regexes simple (avoid nested quantifiers like (a+)+), use 1 capturing group (...) for creator or character extraction, "
        "and distinguish real creator names/handles from generic style/platform tags (#archive, #gallery, #photo, #travel, #art). "
        "Respond strictly with JSON."
    )
    user_prompt = (
        f"Channel: {title or channel_id} (@{username or ''})\n"
        + (f"Existing archive creators for naming style: {', '.join(known_creators[:30])}\n" if known_creators else "")
        + "Text-only sample posts (ordered newest/representative):\n"
        + "\n".join(digest_lines)
        + "\n\nReturn strict JSON object with these keys:\n"
        + json.dumps(
            {
                "creator_regexes": ["example: Creator:\\s*([^\\s|]+)"],
                "character_regexes": ["example: (?:Subject|Character):\\s*([^\\s|\\n]+)"],
                "hashtag_strategy": "first_non_generic | pre_label_tag | labeled_only | first_line_tag",
                "line_position_hint": "any | first_line | after_label",
                "generic_tags": ["category/platform tags that are NOT creator names"],
                "promo_skip_keywords": ["ad or promo substrings to skip"],
                "promo_skip_regexes": [],
                "caption_strip_regexes": ["footer/channel promo boilerplate regex to strip before parsing"],
                "reply_thread_behavior": "default | inherit_parent | standalone",
                "channel_pattern": "direct_media | catalog_with_comments | discussion_group | link_catalog",
                "summary": "1-sentence description of how captions in this channel work",
            },
            ensure_ascii=False,
            indent=2,
        )
    )

    if hasattr(eff_client, "complete_json_with_meta"):
        ai_resp = await eff_client.complete_json_with_meta(
            system_prompt=sys_prompt,
            user_prompt=user_prompt,
            timeout_sec=35.0,
            minimal_thinking=True,
        )
    else:
        raw_only = await eff_client.complete_json(
            system_prompt=sys_prompt,
            user_prompt=user_prompt,
            timeout_sec=35.0,
        )
        ai_resp = {"data": raw_only, "usage": {}, "provider": "", "model": ""}
    raw_data = ai_resp.get("data") or {}
    if not isinstance(raw_data, dict):
        raw_data = {}

    proposed_raw = dict(raw_data)
    proposed_raw["enabled"] = True
    proposed_raw["source"] = "ai"
    proposed_raw["updated_at"] = utc_now_iso()
    norm_rules, validation_errors = normalize_channel_rule_profile(proposed_raw, strict=False)

    # Preserve channel pattern metadata cleanly for optional sync with ai_profile
    channel_pattern = str(raw_data.get("channel_pattern") or "").strip()
    if channel_pattern not in {"direct_media", "catalog_with_comments", "discussion_group", "link_catalog"}:
        channel_pattern = "direct_media"

    alias_map = db.load_creator_alias_map()
    preview = preview_channel_rules_on_samples(
        samples,
        rule_profile=norm_rules,
        alias_map=alias_map,
    )
    return {
        "proposed_rules": preview["rule_profile"],
        "channel_pattern": channel_pattern,
        "validation_errors": validation_errors,
        "preview": preview,
        "usage": ai_resp.get("usage") or {},
        "provider": ai_resp.get("provider") or "",
        "model": ai_resp.get("model") or "",
    }
