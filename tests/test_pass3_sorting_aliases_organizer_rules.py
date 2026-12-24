"""Pass 3 tests: Zero-AI sync, reply-to-parent inheritance, aliases, batched AI organizer & channel rules."""

from __future__ import annotations

import asyncio
import json
from contextlib import asynccontextmanager
from dataclasses import replace
from datetime import datetime, timedelta, timezone
from pathlib import Path
from types import SimpleNamespace
from typing import Any

import httpx
import pytest
from fastapi.testclient import TestClient

from app.ai_client import (
    AIConfig,
    AIRateLimitError,
    MultiProviderAIClient,
    resolve_ai_config,
)
from app.ai_organizer import AIOrganizerRunManager, estimate_uncategorized_cleanup
from app.archiver_core import StagedBundle, save_local_bundles
from app.crypto import CryptoManager
from app.db import (
    Database,
    normalize_creator_key,
    resolve_alias_in_map,
    tokenize_for_fts,
)
from app.providers.base import JobContext
from app.providers.telegram import TelegramProvider
from app.server import create_app
from app.telegram_rules import apply_channel_rules_to_text, normalize_channel_rule_profile
from tests.test_auth_sessions import _make_auth_app
from tests.test_db_migration import _make_settings


class _StrictCountingAIClient:
    """Mock AI client that records every text prompt + image arg and supports usage/429 simulation."""

    def __init__(self, responses: list[Any] | None = None) -> None:
        self.responses = list(responses or [])
        self.calls: list[dict[str, Any]] = []

    async def complete_json(
        self,
        *,
        system_prompt: str,
        user_prompt: str,
        image_base64_png: str | None = None,
        timeout_sec: float = 60.0,
    ) -> dict[str, Any]:
        return (
            await self.complete_json_with_meta(
                system_prompt=system_prompt,
                user_prompt=user_prompt,
                image_base64_png=image_base64_png,
                timeout_sec=timeout_sec,
            )
        )["data"]

    async def complete_json_with_meta(
        self,
        *,
        system_prompt: str,
        user_prompt: str,
        image_base64_png: str | None = None,
        timeout_sec: float = 60.0,
        minimal_thinking: bool = False,
    ) -> dict[str, Any]:
        assert image_base64_png is None, "Pass 3 AI flows must never send images/videos"
        self.calls.append(
            {
                "system": system_prompt,
                "user": user_prompt,
                "minimal_thinking": minimal_thinking,
            }
        )
        if not self.responses:
            return {
                "data": {"items": []},
                "usage": {"input_tokens": 100, "output_tokens": 20, "thinking_tokens": 0, "total_tokens": 120},
                "provider": "gemini",
                "model": "gemini-3.5-flash-lite",
            }
        nxt = self.responses.pop(0)
        if isinstance(nxt, Exception):
            raise nxt
        return {
            "data": nxt,
            "usage": {"input_tokens": 420, "output_tokens": 95, "thinking_tokens": 0, "total_tokens": 515},
            "provider": "gemini",
            "model": "gemini-3.5-flash-lite",
        }


def test_gemini_35_flash_lite_default_thinking_and_429_parsing(tmp_path: Path) -> None:
    """Default model is gemini-3.5-flash-lite, sends minimal thinkingLevel safely, and raises AIRateLimitError on 429."""
    cfg = _make_settings(tmp_path)
    assert cfg.gemini_model == "gemini-3.5-flash-lite"
    db = Database(cfg.db_path, crypto=CryptoManager(cfg.app_encryption_key))
    db.init_schema()
    resolved = resolve_ai_config(cfg, db)
    assert resolved.model == "gemini-3.5-flash-lite"

    bodies: list[dict[str, Any]] = []

    async def _exercise() -> None:
        def handler_ok(request: httpx.Request) -> httpx.Response:
            bodies.append(json.loads(request.content.decode("utf-8")))
            return httpx.Response(
                200,
                json={
                    "candidates": [{"content": {"parts": [{"text": '{"items": []}'}]}}],
                    "usageMetadata": {
                        "promptTokenCount": 300,
                        "candidatesTokenCount": 40,
                        "thoughtsTokenCount": 0,
                        "totalTokenCount": 340,
                    },
                },
            )

        async with httpx.AsyncClient(transport=httpx.MockTransport(handler_ok)) as hc:
            client = MultiProviderAIClient(AIConfig("gemini", "gemini-3.5-flash-lite", "k", "", False), http_client=hc)
            res = await client.complete_json_with_meta(
                system_prompt="s", user_prompt="u", minimal_thinking=True
            )
            assert res["usage"]["input_tokens"] == 300
            assert bodies[0]["generationConfig"]["thinkingConfig"] == {"thinkingLevel": "MINIMAL"}

        # 429 RESOURCE_EXHAUSTED surfaces Retry-After cleanly
        def handler_429(request: httpx.Request) -> httpx.Response:
            return httpx.Response(
                429,
                headers={"Retry-After": "9"},
                json={"error": {"status": "RESOURCE_EXHAUSTED", "message": "Quota exceeded"}},
            )

        async with httpx.AsyncClient(transport=httpx.MockTransport(handler_429)) as hc2:
            client2 = MultiProviderAIClient(AIConfig("gemini", "gemini-3.5-flash-lite", "k", "", False), http_client=hc2)
            with pytest.raises(AIRateLimitError) as exc_info:
                await client2.complete_json_with_meta(system_prompt="s", user_prompt="u", minimal_thinking=True)
            assert exc_info.value.retry_after_sec == 9.0

    asyncio.run(_exercise())


def test_zero_ai_live_sync_reply_inheritance_and_alias_normalization(tmp_path: Path) -> None:
    """Live Telegram sync uses $0 AI, inherits parent metadata cleanly on replies, and normalizes aliases."""
    cfg = _make_settings(tmp_path)
    db = Database(cfg.db_path, crypto=CryptoManager(cfg.app_encryption_key))
    db.init_schema()

    # Register alias ("river" -> "#RiverStudio") BEFORE sync
    db.upsert_creator_alias("river", "RiverStudio")
    assert normalize_creator_key("  #River  ") == "river"

    ch_id = -1001000000008
    t0 = datetime(2026, 12, 10, 12, 0, 0, tzinfo=timezone.utc)

    parent_post = SimpleNamespace(
        id=101,
        chat_id=ch_id,
        date=t0,
        raw_text="#river | Studio Nature Collection (20 photos)\n#city #travel",
        grouped_id=None,
        reply_to=None,
        replies=SimpleNamespace(comments=True, replies=1),
        photo=object(),
        document=None,
    )
    reply_no_tags = SimpleNamespace(
        id=501,
        chat_id=ch_id,
        date=t0 + timedelta(hours=2),
        raw_text="extra bonus video clip",
        grouped_id=None,
        reply_to=SimpleNamespace(reply_to_msg_id=101, reply_to_top_id=101),
        replies=None,
        photo=None,
        document=SimpleNamespace(size=400_000, mime_type="video/mp4", attributes=[]),
    )

    class _FakeSyncClient:
        async def get_input_entity(self, ch: int) -> int:
            return ch

        async def get_entity(self, ch: int) -> SimpleNamespace:
            return SimpleNamespace(id=ch, title="Nature Archive", username="nature_ch")

        async def iter_messages(self, entity: Any, min_id: int = 0, reverse: bool = True, reply_to: int | None = None, **kwargs):
            if reply_to == 101:
                yield reply_no_tags
                return
            if parent_post.id > min_id:
                yield parent_post

        async def download_media(self, msg: Any, file: str, progress_callback=None) -> str:
            out = f"{file}.jpg"
            Path(out).write_bytes(bytes(msg.document.size) if msg.document else b"IMGDATA" * 16)
            return out

    @asynccontextmanager
    async def _acq():
        yield _FakeSyncClient()

    fake_ai = _StrictCountingAIClient()

    async def _noop(*_a, **_kw) -> None:
        return None

    async def _run() -> None:
        st_dir = cfg.staging_dir / "job_z1"
        ar_dir = cfg.archive_dir / "job_z1"
        st_dir.mkdir(parents=True, exist_ok=True)
        ar_dir.mkdir(parents=True, exist_ok=True)
        ctx = JobContext(
            job_id=10,
            settings=cfg,
            db=db,
            tg_manager=SimpleNamespace(acquire=_acq),  # type: ignore[arg-type]
            staging_dir=st_dir,
            archive_dir=ar_dir,
            destination="local",
            mode="standard",
            ai_client=fake_ai,
            log=_noop,
            emit_progress=_noop,
            check_control=_noop,
        )
        await TelegramProvider().run_job(
            ctx,
            {"action": "sync_channel", "channel_id": ch_id, "smart_ai_assist": True, "skip_promo_chatter": True},
            None,
        )

    asyncio.run(_run())

    # ZERO AI calls during live sync!
    assert fake_ai.calls == []

    # Reply inherited canonicalized creator #RiverStudio + parent context title + tags!
    res = db.search_sets(limit=20)
    assert res["total"] == 1
    card = res["items"][0]
    assert card["creator_name"] == "#RiverStudio"
    assert len(card["parts"]) == 2
    reply_part = next(p for p in card["parts"] if p["is_comment"])
    assert reply_part["creator_name"] == "#RiverStudio"
    assert "#city" in reply_part["all_tags"]
    assert "Studio Nature Collection" in reply_part["catalog_caption"]

    # Standalone external bundle saved locally ALSO resolves creator_aliases automatically
    ext_dir = cfg.staging_dir / "ext_1"
    ext_dir.mkdir(parents=True, exist_ok=True)
    (ext_dir / "p1.jpg").write_bytes(b"JPG")
    save_local_bundles(
        settings=cfg,
        db=db,
        bundles=[
            StagedBundle(
                folder_name="ExtSet_1",
                staging_path=ext_dir,
                source_site="mediafire",
                caption="MediaFire pack",
                creator_name="RIVER",
                all_tags="#river #art",
                set_group_key="mf:ext1",
                file_count=1,
            )
        ],
    )
    ext_row = db.search_sets(query="ExtSet_1", limit=5)["items"][0]
    assert ext_row["creator_name"] == "#RiverStudio"
    assert "#RiverStudio" in ext_row["all_tags"]


def test_alias_api_crud_inline_edit_and_grouping_safe_sweep(tmp_path: Path) -> None:
    """Alias CRUD endpoints validate self-aliases, auto-normalize inline edits, and sweep grouped sets cleanly."""
    settings, app = _make_auth_app(tmp_path)
    db: Database = app.state.db

    with db.connect() as conn:
        b1 = db.get_or_create_batch(conn, 1, "backup_0001", source_site="mega")
        b2 = db.get_or_create_batch(conn, 2, "backup_0002", source_site="mega")
        for idx, bid in enumerate([b1, b2], start=1):
            conn.execute(
                """
                INSERT INTO archive_sets(
                    batch_id, source_site, source_channel_id, first_msg_id, last_msg_id,
                    file_count, folder_name, caption, creator_name, all_tags, set_group_key, created_at
                ) VALUES (?, 'mega', 0, ?, ?, 5, ?, 'Multi part set', '#sample_sky', '#sample_sky #travel', 'tg:grp1', '2026-12-01T00:00:00Z')
                """,
                (bid, idx, idx, f"part_{idx}"),
            )

    with TestClient(app, base_url="https://app.example.test") as client:
        assert client.post("/login", data={"username": "fixture-user", "password": "fixture-password"}, follow_redirects=False).status_code in {302, 303}

        # Self-alias rejected cleanly
        r_bad = client.post("/api/aliases", json={"alias": "#Taylor", "canonical_name": "taylor"})
        assert r_bad.status_code == 400

        # Valid alias saved cleanly
        r_ok = client.post("/api/aliases", json={"alias": "sample_sky", "canonical_name": "BrookStudio"})
        assert r_ok.status_code == 200
        assert r_ok.json()["alias"]["canonical_name"] == "#BrookStudio"

        # Dry-run sweep shows 1 grouped set / 2 rows without modifying DB yet
        r_dry = client.post("/api/aliases/apply", json={"dry_run": True})
        assert r_dry.status_code == 200
        assert r_dry.json()["updated_groups"] == 1
        assert r_dry.json()["updated_rows"] == 2
        assert db.search_sets(limit=10)["items"][0]["creator_name"] == "#sample_sky"

        # Live apply merges both parts + updates #tags + FTS5
        r_app = client.post("/api/aliases/apply", json={"dry_run": False})
        assert r_app.status_code == 200
        assert r_app.json()["updated_groups"] == 1
        assert r_app.json()["updated_rows"] == 2
        found = db.search_sets(query="BrookStudio", limit=10)
        assert found["total"] == 1
        assert found["items"][0]["creator_name"] == "#BrookStudio"
        assert "#BrookStudio" in found["items"][0]["all_tags"]
        assert "#sample_sky" not in found["items"][0]["all_tags"]

        # Inline edit specifying another alias normalizes automatically
        client.post("/api/aliases", json={"alias": "forest_alias", "canonical_name": "#ForestStudio"})
        r_patch = client.patch(
            "/api/sets/metadata",
            json={"set_group_key": "tg:grp1", "creator_name": "FOREST_ALIAS"},
        )
        assert r_patch.status_code == 200
        assert r_patch.json()["creator_name"] == "#ForestStudio"


def test_batched_ai_organizer_429_pause_dry_run_commit_and_revert(tmp_path: Path) -> None:
    """Organizer sends text-only batches with context, handles 429 + pause, commits safely & reverts on demand."""
    fake_ai = _StrictCountingAIClient(
        responses=[
            # Batch 1: hits HTTP 429 first, then succeeds on retry!
            AIRateLimitError("429 RESOURCE_EXHAUSTED", retry_after_sec=0.05),
            {
                "items": [
                    {
                        "index": 0,
                        "creator": "#river",  # Must resolve via creator_aliases to #RiverStudio!
                        "character": "Valley",
                        "tags": ["#city", "#photo"],
                        "confidence": "high",
                        "reason": "Filename & caption mention river Valley",
                    },
                    {
                        "index": 1,
                        "creator": "#archive",  # Generic tag must be rejected -> ""
                        "character": "",
                        "tags": ["#portrait"],
                        "confidence": "low",
                        "reason": "Only generic tag found",
                    },
                ]
            },
            # Batch 2 response
            {
                "items": [
                    {
                        "index": 0,
                        "creator": "#HillStudio",
                        "character": "Mountain",
                        "tags": ["#photography"],
                        "confidence": "high",
                        "reason": "Title mentions HillStudio",
                    }
                ]
            },
        ]
    )

    settings = replace(_make_settings(tmp_path), gemini_api_key="k")
    db = Database(settings.db_path, crypto=CryptoManager(settings.app_encryption_key))
    db.init_schema()
    db.upsert_creator_alias("river", "RiverStudio")

    # Seed existing canonical creator so context injection has names, plus 3 Uncategorized grouped sets (1 multi-part)
    with db.connect() as conn:
        b1 = db.get_or_create_batch(conn, 1, "b_1")
        b2 = db.get_or_create_batch(conn, 2, "b_2")
        b3 = db.get_or_create_batch(conn, 3, "b_3")
        b4 = db.get_or_create_batch(conn, 4, "b_4")
        conn.execute(
            "INSERT INTO archive_sets(batch_id, source_site, folder_name, caption, creator_name, all_tags, set_group_key, created_at) VALUES (?, 'telegram', 'Canon', 'Canon set', '#HillStudio', '#HillStudio', 'k:canon', '2026-12-01T00:00:00Z')",
            (b1,),
        )
        conn.execute(
            "INSERT INTO archive_sets(batch_id, source_site, folder_name, caption, creator_name, all_tags, set_group_key, created_at) VALUES (?, 'mega', 'river_valley_1', 'river valley photoshoot', '', '#mega', 'tg:u1', '2026-12-03T00:00:00Z')",
            (b2,),
        )
        conn.execute(
            "INSERT INTO archive_sets(batch_id, source_site, folder_name, caption, creator_name, all_tags, set_group_key, created_at) VALUES (?, 'mega', 'river_valley_2', 'river valley part 2', '', '#mega', 'tg:u1', '2026-12-03T01:00:00Z')",
            (b3,),
        )
        conn.execute(
            "INSERT INTO archive_sets(batch_id, source_site, folder_name, caption, creator_name, all_tags, set_group_key, created_at) VALUES (?, 'telegram', 'uncat_2', '#archive daily landscape', '', '#archive', 'tg:u2', '2026-12-02T00:00:00Z')",
            (b4,),
        )
        conn.execute(
            "INSERT INTO archive_sets(batch_id, source_site, folder_name, caption, creator_name, all_tags, set_group_key, created_at) VALUES (?, 'mega', 'HillStudio_Mountain', 'HillStudio Mountain Gallery', '', '#mega', 'mg:u3', '2026-12-01T10:00:00Z')",
            (b1,),
        )

    app = create_app(settings=settings, db=db, ai_client=fake_ai, start_worker=False)  # type: ignore[arg-type]
    # Use tiny backoff for crisp fast unit test
    mgr = AIOrganizerRunManager(settings, db, ai_client=fake_ai, rate_limit_base_backoff_sec=0.05, max_rate_limit_retries=2)
    app.state.ai_organizer = mgr

    with TestClient(app) as client:
        # 1. Estimate check
        r_est = client.post("/api/ai/organize/estimate", json={"batch_size": 2})
        assert r_est.status_code == 200
        est = r_est.json()
        assert est["total_matching_sets"] == 3
        assert est["estimated_batches"] == 2
        assert est["known_creators_count"] >= 1
        assert est["model"] == "gemini-3.5-flash-lite"

        # 2. Preview API does not mutate DB and normalizes returned alias + rejects generic creator
        r_run = client.post("/api/ai/organize/runs", json={"batch_size": 2})
        assert r_run.status_code == 200
        run_id = r_run.json()["run"]["run_id"]

        run_data: dict[str, Any] = {}
        for _ in range(40):
            rr = client.get(f"/api/ai/organize/runs/{run_id}").json()["run"]
            if rr["status"] in {"completed", "paused", "stopped", "error"}:
                run_data = rr
                break
            import time as _t
            _t.sleep(0.05)

        assert run_data["status"] == "completed"
        assert run_data["rate_limit_retries"] == 1
        assert len(run_data["suggestions"]) == 3
        # Verify prompt carried Known Canonical Creators & minimal thinking was used
        assert "#HillStudio" in fake_ai.calls[0]["user"]
        assert fake_ai.calls[0]["minimal_thinking"] is True

        by_gk = {s["set_group_key"]: s for s in run_data["suggestions"]}
        assert by_gk["tg:u1"]["creator"] == "#RiverStudio"
        assert by_gk["tg:u1"]["character"] == "Valley"
        assert by_gk["tg:u2"]["creator"] == ""  # Generic #archive rejected!

        # DB still untouched after dry-run!
        assert db.get_group_summary("tg:u1")["creator_name"] == ""

        # 3. Commit ONLY tg:u1 (updates BOTH grouped rows in tg:u1 cleanly!)
        r_commit = client.post(
            "/api/ai/organize/commit",
            json={
                "items": [
                    {
                        "set_group_key": "tg:u1",
                        "creator": by_gk["tg:u1"]["creator"],
                        "character": by_gk["tg:u1"]["character"],
                        "add_tags": by_gk["tg:u1"]["added_tags"],
                    }
                ],
                "provider": "gemini",
                "model": "gemini-3.5-flash-lite",
            },
        )
        assert r_commit.status_code == 200
        cdata = r_commit.json()
        assert cdata["updated_groups"] == 1
        assert cdata["updated_rows"] == 2
        assert cdata["batch_id"] is not None

        grp_after = db.get_group_summary("tg:u1")
        assert grp_after["creator_name"] == "#RiverStudio"
        assert "#Valley" in grp_after["all_tags"]

        # 4. Revert batch in one click restores original Uncategorized state!
        r_rev = client.post("/api/ai/organize/revert", json={"batch_id": cdata["batch_id"]})
        assert r_rev.status_code == 200
        assert r_rev.json()["restored_rows"] == 2
        assert db.get_group_summary("tg:u1")["creator_name"] == ""

        # 5. Stopping a slow/rate-limited multi-batch run mid-run preserves already-fetched partial suggestions
        slow_ai = _StrictCountingAIClient(
            responses=[
                {"items": [{"index": 0, "creator": "#RiverStudio", "character": "", "tags": [], "confidence": "high", "reason": "Part 1"}]},
                AIRateLimitError("429 Quota", retry_after_sec=10.0),
            ]
        )
        mgr.ai_client = slow_ai
        mgr.rate_limit_base_backoff_sec = 5.0
        mgr.max_rate_limit_retries = 2
        r_stop_run = client.post("/api/ai/organize/runs", json={"batch_size": 1})
        assert r_stop_run.status_code == 200
        stop_rid = r_stop_run.json()["run"]["run_id"]
        import time as _t
        for _ in range(40):
            cur = client.get(f"/api/ai/organize/runs/{stop_rid}").json()["run"]
            if cur["completed_batches"] >= 1 and cur.get("rate_limit_wait_sec", 0) > 0:
                break
            _t.sleep(0.05)
        stopped = client.post(f"/api/ai/organize/runs/{stop_rid}/stop").json()["run"]
        assert stopped["status"] == "stopped"
        assert len(stopped["suggestions"]) >= 1
        assert stopped["suggestions"][0]["creator"] == "#RiverStudio"


def test_ai_channel_rule_generator_preview_validation_and_safe_execution(tmp_path: Path) -> None:
    """One-time Channel Rule generator samples text-only, validates regexes, and executes safely in sync_channel."""
    ch_id = -1001000000004
    fake_ai = _StrictCountingAIClient(
        responses=[
            {
                "creator_regexes": [r"Creator:\s*([^\s|]+)"],
                "character_regexes": [r"(?:Subject|Art):\s*([^\s|\n]+)"],
                "hashtag_strategy": "first_non_generic",
                "line_position_hint": "any",
                "generic_tags": ["garden"],
                "promo_skip_keywords": ["Redeem your coupon"],
                "promo_skip_regexes": [],
                "caption_strip_regexes": [r"Special offer.*$"],
                "reply_thread_behavior": "inherit_parent",
                "channel_pattern": "direct_media",
                "summary": "Extract creator after Creator: and strip promo footer.",
            }
        ]
    )

    settings = replace(_make_settings(tmp_path), gemini_api_key="k")
    db = Database(settings.db_path, crypto=CryptoManager(settings.app_encryption_key))
    db.init_schema()
    db.upsert_telegram_channel(channel_id=ch_id, title="Garden Demo Channel")
    with db.connect() as conn:
        b1 = db.get_or_create_batch(conn, 1, "b_ch1", source_site="telegram", source_channel_id=ch_id)
        conn.execute(
            """
            INSERT INTO archive_sets(
                batch_id, source_site, source_channel_id, first_msg_id, last_msg_id,
                file_count, folder_name, caption, set_group_key, created_at
            ) VALUES (?, 'telegram', ?, 10, 10, 1, 's1', '#garden Creator: Robin Subject: Beacon\nSpecial offer today', 'tg:ch:10', '2026-12-01T00:00:00Z')
            """,
            (b1, ch_id),
        )
        conn.execute(
            """
            INSERT INTO archive_sets(
                batch_id, source_site, source_channel_id, first_msg_id, last_msg_id,
                file_count, folder_name, caption, set_group_key, created_at
            ) VALUES (?, 'telegram', ?, 11, 11, 1, 's2', 'Redeem your coupon today', 'tg:ch:11', '2026-12-01T01:00:00Z')
            """,
            (b1, ch_id),
        )

    app = create_app(settings=settings, db=db, tg_manager=SimpleNamespace(), ai_client=fake_ai, start_worker=False)  # type: ignore[arg-type]

    with TestClient(app) as client:
        # 1. Analyze-rules runs AI once & returns preview WITHOUT saving until user saves
        r_gen = client.post(f"/api/telegram/channels/{ch_id}/analyze-rules", json={"sample_source": "archive", "save": False})
        assert r_gen.status_code == 200
        gdata = r_gen.json()
        assert len(fake_ai.calls) == 1
        assert db.get_telegram_channel(ch_id)["rule_profile"] is None  # Dry-run!
        results_by_mid = {r["msg_id"]: r for r in gdata["preview"]["results"]}
        assert results_by_mid[10]["creator_name"] == "#Robin"
        assert results_by_mid[10]["character"] == "Beacon"
        assert results_by_mid[11]["is_promo"] is True

        # 2. Malformed & ReDoS regexes are rejected on PUT (400)
        r_bad_rx = client.put(
            f"/api/telegram/channels/{ch_id}/rules",
            json={"enabled": True, "creator_regexes": ["[unclosed("]},
        )
        assert r_bad_rx.status_code == 400
        r_redos = client.put(
            f"/api/telegram/channels/{ch_id}/rules",
            json={"enabled": True, "creator_regexes": ["(a+)+b"]},
        )
        assert r_redos.status_code == 400

        # 3. Valid rules save cleanly
        r_save = client.put(f"/api/telegram/channels/{ch_id}/rules", json=gdata["proposed_rules"])
        assert r_save.status_code == 200
        assert r_save.json()["channel"]["rule_profile"]["enabled"] is True

    # 4. Safe local execution fallback if rule_profile contains a corrupted regex or unmatched caption
    corrupt_rules = {
        "enabled": True,
        "creator_regexes": ["[broken", r"Creator:\s*([^\s|]+)"],
        "character_regexes": [],
        "caption_strip_regexes": ["["],
    }
    res_good = apply_channel_rules_to_text("Creator: PineStudio", rule_profile=corrupt_rules)
    assert res_good["creator_name"] == "#PineStudio"
    res_fb = apply_channel_rules_to_text("#RealTag #gallery", rule_profile=corrupt_rules)
    assert res_fb["creator_name"] == "#RealTag"
    norm_clean, errs = normalize_channel_rule_profile(corrupt_rules, strict=False)
    assert len(norm_clean["creator_regexes"]) == 1
    assert errs == []


def test_telegram_sync_with_enabled_channel_rules_and_standalone_reply_behavior(tmp_path: Path) -> None:
    """Enabled channel rules extract creator+character locally, skip promo keywords, and respect reply_thread_behavior."""
    cfg = _make_settings(tmp_path)
    db = Database(cfg.db_path, crypto=CryptoManager(cfg.app_encryption_key))
    db.init_schema()
    ch_id = -100999888777
    db.save_telegram_channel_rule_profile(
        ch_id,
        {
            "enabled": True,
            "creator_regexes": [r"Creator:\s*([^\s|]+)"],
            "character_regexes": [r"(?:Subject):\s*([^\s|\n]+)"],
            "promo_skip_keywords": ["Partner offer"],
            "caption_strip_regexes": [r"Special offer.*$"],
            "reply_thread_behavior": "standalone",
        },
        title="Rule Sync Channel",
    )

    t0 = datetime(2026, 12, 12, 10, 0, 0, tzinfo=timezone.utc)
    parent = SimpleNamespace(
        id=10,
        chat_id=ch_id,
        date=t0,
        raw_text="Creator: PineWorks Subject: Summit\nSpecial offer for subscribers",
        grouped_id=None,
        reply_to=None,
        replies=SimpleNamespace(comments=True, replies=2),
        photo=object(),
        document=None,
    )
    reply_inherit = SimpleNamespace(
        id=101,
        chat_id=ch_id,
        date=t0 + timedelta(minutes=2),
        raw_text="extra shots",
        grouped_id=None,
        reply_to=SimpleNamespace(reply_to_msg_id=10, reply_to_top_id=10),
        replies=None,
        photo=object(),
        document=None,
    )
    reply_other_author = SimpleNamespace(
        id=102,
        chat_id=ch_id,
        date=t0 + timedelta(minutes=5),
        raw_text="Creator: AutumnStudio",
        grouped_id=None,
        reply_to=SimpleNamespace(reply_to_msg_id=10, reply_to_top_id=10),
        replies=None,
        photo=object(),
        document=None,
    )
    promo_post = SimpleNamespace(
        id=11,
        chat_id=ch_id,
        date=t0 + timedelta(minutes=10),
        raw_text="Weekly roundup Partner offer: spam123",
        grouped_id=None,
        reply_to=None,
        replies=None,
        photo=object(),
        document=None,
    )

    dl_ids: list[int] = []

    class _RuleSyncClient:
        async def get_input_entity(self, ch: int) -> int:
            return ch

        async def get_entity(self, ch: int) -> SimpleNamespace:
            return SimpleNamespace(id=ch, title="Rule Sync Channel")

        async def iter_messages(self, entity: Any, min_id: int = 0, reverse: bool = True, reply_to: int | None = None, **kwargs):
            if reply_to == 10:
                yield reply_inherit
                yield reply_other_author
                return
            for m in (parent, promo_post):
                if m.id > min_id:
                    yield m

        async def download_media(self, msg: Any, file: str, progress_callback=None) -> str:
            dl_ids.append(int(msg.id))
            out = f"{file}.jpg"
            Path(out).write_bytes(b"X" * 64)
            return out

    @asynccontextmanager
    async def _acq():
        yield _RuleSyncClient()

    fake_ai = _StrictCountingAIClient()

    async def _noop(*_a, **_kw) -> None:
        return None

    async def _run() -> None:
        st_dir = cfg.staging_dir / "job_r1"
        ar_dir = cfg.archive_dir / "job_r1"
        st_dir.mkdir(parents=True, exist_ok=True)
        ar_dir.mkdir(parents=True, exist_ok=True)
        ctx = JobContext(
            job_id=20,
            settings=cfg,
            db=db,
            tg_manager=SimpleNamespace(acquire=_acq),  # type: ignore[arg-type]
            staging_dir=st_dir,
            archive_dir=ar_dir,
            destination="local",
            mode="standard",
            ai_client=fake_ai,
            log=_noop,
            emit_progress=_noop,
            check_control=_noop,
        )
        await TelegramProvider().run_job(ctx, {"action": "sync_channel", "channel_id": ch_id}, None)

    asyncio.run(_run())

    assert fake_ai.calls == []
    assert 11 not in dl_ids  # Custom promo_skip_keywords skipped msg 11!
    assert sorted(dl_ids) == [10, 101, 102]
    cards = db.search_sets(limit=10)["items"]
    by_creator_tag = {c["creator_name"]: c for c in cards}
    assert "#PineWorks" in by_creator_tag
    assert "#AutumnStudio" in by_creator_tag  # Standalone reply with its own creator got its own card!
    assert "#Summit" in by_creator_tag["#PineWorks"]["all_tags"]
    assert len(by_creator_tag["#PineWorks"]["parts"]) == 2  # Parent + unlabelled reply_inherit stayed grouped together!
