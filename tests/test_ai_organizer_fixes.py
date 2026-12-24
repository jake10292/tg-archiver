"""Tests for AI organizer Gemini safety bisection, actionable error details, _idNNNN stripping, and alias/generic safeguards."""

from __future__ import annotations

import asyncio
import json
from dataclasses import replace
from pathlib import Path
from typing import Any

import httpx
import pytest

from app.ai_client import AIConfig, AIContentBlockedError, MultiProviderAIClient
from app.ai_organizer import _deterministic_fallback_entry, analyze_uncategorized_batch
from app.crypto import CryptoManager
from app.db import Database, clean_synthetic_folder_name, extract_tags_from_caption
from app.telegram_smart import extract_smart_creator_metadata
from tests.test_db_migration import _make_settings


def test_folder_suffix_stripping_generic_tags_and_alias_target_rescue() -> None:
    # Synthetic folder stripping directly
    assert (
        clean_synthetic_folder_name("2026-09-24_13-58-17_#wildlife #outdoors #night #video #lighting_id101")
        == "#wildlife #outdoors #night #video #lighting"
    )
    assert (
        clean_synthetic_folder_name("2026-12-17_08-13-35_Moon #demoauthor22_id1553")
        == "Moon #demoauthor22"
    )
    assert (
        clean_synthetic_folder_name("2026-12-17_08-13-27_Maple #River42_id1549")
        == "Maple #River42"
    )

    # Three representative examples through extract_tags_from_caption
    assert extract_tags_from_caption("2026-09-24_13-58-17_#wildlife #outdoors #night #video #lighting_id101")[0] == ""
    assert extract_tags_from_caption("2026-12-17_08-13-35_Moon #demoauthor22_id1553")[0] == "#demoauthor22"
    assert extract_tags_from_caption("2026-12-17_08-13-27_Maple #River42_id1549")[0] == "#River42"

    # Expanded generic hashtags never promote to creator
    assert extract_tags_from_caption("#desert #landscape #ocean #music #plants #sunset #spring #painting #forest")[0] == ""

    # Poisoned AI profile listing alias targets inside generic_tags must NOT hide real handles
    poisoned_profile = {
        "generic_tags": ["demoauthor22", "River42", "lighting", "desert"],
        "known_aliases": {"Moon": "#demoauthor22", "Maple": "#River42", "archive": "#archive"},
    }
    res_1553 = _deterministic_fallback_entry(
        {
            "caption": "Moon  #demoauthor22 | Field notes",
            "folder_name": "2026-12-17_08-13-35_Moon  #demoauthor22_id1553",
        },
        ai_profile=poisoned_profile,
    )
    assert res_1553["creator"] == "#demoauthor22"

    res_1549 = _deterministic_fallback_entry(
        {
            "caption": "Maple  #River42 | Where was this taken?",
            "folder_name": "2026-12-17_08-13-27_Maple  #River42_id1549",
        },
        ai_profile=poisoned_profile,
    )
    assert res_1549["creator"] == "#River42"

    res_101 = _deterministic_fallback_entry(
        {
            "caption": "#wildlife #outdoors #night #video #lighting | Outdoor photography collection",
            "folder_name": "2026-09-24_13-58-17_#wildlife #outdoors #night #video #lighting_id101",
        },
        ai_profile=poisoned_profile,
    )
    assert res_101["creator"] == ""

    # Generic tag stays blocked even if self-mapped in known_aliases
    assert extract_smart_creator_metadata("#archive #lighting", profile=poisoned_profile)["creator_name"] == ""


def test_gemini_client_safety_settings_and_content_block_error() -> None:
    seen_payloads: list[dict[str, Any]] = []

    def _handler(request: httpx.Request) -> httpx.Response:
        body = json.loads(request.content.decode())
        seen_payloads.append(body)
        if len(seen_payloads) == 1:
            return httpx.Response(
                200,
                json={"promptFeedback": {"blockReason": "PROHIBITED_CONTENT"}, "usageMetadata": {"promptTokenCount": 50}},
            )
        return httpx.Response(
            200,
            json={
                "candidates": [{"finishReason": "SAFETY", "content": {"parts": []}}],
                "usageMetadata": {"promptTokenCount": 10},
            },
        )

    async def _run() -> None:
        cfg = AIConfig(
            provider="gemini",
            model="gemini-3.5-flash-lite",
            api_key="test-key",
            ollama_base_url="http://127.0.0.1:11434",
            vision_enabled=False,
        )
        async with httpx.AsyncClient(transport=httpx.MockTransport(_handler)) as http:
            client = MultiProviderAIClient(cfg, http_client=http)
            with pytest.raises(AIContentBlockedError, match="PROHIBITED_CONTENT") as ei1:
                await client.complete_json_with_meta(
                    system_prompt="Return JSON.",
                    user_prompt="test",
                    minimal_thinking=True,
                )
            assert ei1.value.block_reason == "PROHIBITED_CONTENT"
            assert "safetySettings" in seen_payloads[0]
            assert all(rule["threshold"] == "BLOCK_LOW_AND_ABOVE" for rule in seen_payloads[0]["safetySettings"])
            assert seen_payloads[0]["generationConfig"]["thinkingConfig"] == {"thinkingLevel": "MINIMAL"}

            with pytest.raises(AIContentBlockedError, match="SAFETY") as ei2:
                await client.complete_json_with_meta(
                    system_prompt="Return JSON.",
                    user_prompt="test2",
                    minimal_thinking=True,
                )
            assert ei2.value.block_reason == "SAFETY"

    asyncio.run(_run())


def test_ai_organizer_bisects_blocked_batch_and_surfaces_short_error_detail(tmp_path: Path) -> None:
    cfg = replace(_make_settings(tmp_path), gemini_api_key="k")
    db = Database(cfg.db_path, crypto=CryptoManager(cfg.app_encryption_key))
    db.init_schema()

    groups = [
        {"set_group_key": "g0", "source_channel_id": 0, "folder_name": "set_0", "caption": "clean creator zero", "all_tags": ""},
        {"set_group_key": "g1", "source_channel_id": 0, "folder_name": "2026-09-24_13-58-17_#wildlife #outdoors #night #video #lighting_id101", "caption": "BLOCK_ME sample landscape", "all_tags": "#wildlife #lighting"},
        {"set_group_key": "g2", "source_channel_id": 0, "folder_name": "2026-12-17_08-13-35_Moon #demoauthor22_id1553", "caption": "Moon #demoauthor22", "all_tags": "#demoauthor22"},
        {"set_group_key": "g3", "source_channel_id": 0, "folder_name": "2026-12-17_08-13-27_Maple #River42_id1549", "caption": "Maple #River42", "all_tags": "#River42"},
    ]

    class _BisectingAI:
        def __init__(self) -> None:
            self.calls: list[str] = []

        async def complete_json_with_meta(self, *, user_prompt: str, **_kw: Any) -> dict[str, Any]:
            self.calls.append(user_prompt)
            if "BLOCK_ME" in user_prompt:
                raise AIContentBlockedError("Gemini blocked prompt (PROHIBITED_CONTENT)", block_reason="PROHIBITED_CONTENT")
            marker = "Archive Sets (text metadata only):\n"
            raw_json = user_prompt.split(marker, 1)[1].split("\nReturn JSON object:", 1)[0]
            arr = json.loads(raw_json)
            items = []
            for entry in arr:
                cap = entry.get("caption") or ""
                if "zero" in cap:
                    items.append({"index": entry["index"], "creator": "#CreatorZero", "tags": [], "confidence": "high", "reason": "AI matched"})
                elif "demoauthor22" in cap:
                    items.append({"index": entry["index"], "creator": "#demoauthor22", "tags": [], "confidence": "high", "reason": "AI matched"})
                elif "River42" in cap:
                    items.append({"index": entry["index"], "creator": "#River42", "tags": [], "confidence": "high", "reason": "AI matched"})
            return {
                "data": {"items": items},
                "usage": {"input_tokens": 20, "output_tokens": 10, "thinking_tokens": 0, "total_tokens": 30},
                "provider": "gemini",
                "model": "gemini-3.5-flash-lite",
            }

    fake_ai = _BisectingAI()
    res = asyncio.run(analyze_uncategorized_batch(groups, settings=cfg, db=db, ai_client=fake_ai))
    by_gk = {s["set_group_key"]: s for s in res["suggestions"]}
    # All 3 clean items rescued by Gemini despite 1 blocked item in the original batch!
    assert by_gk["g0"]["creator"] == "#CreatorZero"
    assert by_gk["g2"]["creator"] == "#demoauthor22"
    assert by_gk["g3"]["creator"] == "#River42"
    # Blocked item stays uncategorized (never #lighting_id101!) and surfaces concise actionable error detail
    assert by_gk["g1"]["creator"] == ""
    assert "AIContentBlockedError: Gemini blocked prompt (PROHIBITED_CONTENT)" in by_gk["g1"]["reason"]
    assert res["usage"]["input_tokens"] > 0
    assert res["cost_usd"] > 0
