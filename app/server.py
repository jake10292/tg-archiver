"""FastAPI backend for tg_archiver (Creator Search UI, Site Providers, Job Queue & WebSocket)."""

from __future__ import annotations

import asyncio
import hmac
import json
import os
import secrets
import shutil
import signal
import tempfile
import threading
import time
from contextlib import asynccontextmanager
from dataclasses import asdict
from functools import cache
from pathlib import Path
from typing import Any
from urllib.parse import parse_qs

import httpx
import uvicorn
from fastapi import Body, FastAPI, HTTPException, Query, Request, WebSocket, WebSocketDisconnect
from fastapi.responses import (
    FileResponse,
    HTMLResponse,
    JSONResponse,
    RedirectResponse,
    Response,
    StreamingResponse,
)
from fastapi.staticfiles import StaticFiles
from pydantic import BaseModel, Field
from starlette.background import BackgroundTask

from app.ai_client import (
    AIRateLimitError,
    MultiProviderAIClient,
    SUPPORTED_AI_PROVIDERS,
    get_masked_ai_settings,
    resolve_ai_config,
)
from app.ai_organizer import (
    AIOrganizerRunManager,
    analyze_uncategorized_batch,
    estimate_uncategorized_cleanup,
)
from app.ai_scraper import (
    AIScrapeResult,
    AIScraperEngine,
    download_ai_scraped_media,
    resolve_creds_for_url,
)
from app import telegram_panel, telegram_setup
from app.telegram_fast_dl import get_session_dc_id, get_msg_media_dc_id
from app.archiver_core import (
    backup_database_to_telegram,
    cleanup_orphan_temp_dirs_detailed,
    get_free_disk_gb,
    get_telegram_upload_lock,
    inspect_storage_health,
)
from app.auth import (
    SESSION_COOKIE_NAME,
    SESSION_MAX_AGE_SEC,
    create_session_token,
    is_direct_localhost_health_request,
    is_https_request,
    render_login_html,
    verify_password,
    verify_session_token,
)
from app.backfill_links import backfill_backup_links
from app.config import Settings, load_settings
from app.cookies import parse_cookies
from app.crypto import CryptoManager
from app.db import Database
from app.reading import create_reading_router
from app.disk_reservations import DiskReservation
from app.job_control import DiskSpaceGuardTriggered
from app import bulk_upload
from app.upload_session import CHUNK_BYTES, UploadSession
from app.media_host import (
    build_media_response,
    compute_expiry_iso,
    delete_hosted_item_and_files,
    detect_media_info,
    extract_video_thumbnail,
    generate_short_id,
    needs_discord_embed_transcode,
    probe_video_metadata,
    purge_expired_hosted_media,
    resolve_hosted_path,
    sanitize_relpath,
    transcode_discord_embed,
)
from app.migrate import export_master_index_csv
from app.mirror import (
    download_archived_volume_from_telegram,
    test_mirror_channel,
)
from app.providers.base import parse_lines
from app.providers.mega import is_mega_url, parse_mega_url
from app.providers.registry import ProviderRegistry
from app.share_routes import create_share_router
from app.telemetry import NetworkTrafficSampler
from app.telegram_client import TelegramSessionManager
from app.telegram_rules import (
    default_channel_rule_profile,
    normalize_channel_rule_profile,
    preview_channel_rules_on_samples,
    propose_channel_rules_with_ai,
)
from app.telegram_smart import (
    _iter_messages_safe,
    cleanup_existing_creator_tags,
    resolve_linked_chat_id,
    sample_and_profile_channel,
)
from app.thumbnails import (
    delete_thumb_dir_for_set,
    delete_thumb_file,
    get_thumbnail_storage_stats,
    resolve_thumb_path,
)
from app.worker import JobQueueManager

STATIC_DIR = Path(__file__).resolve().parent / "static"


def trigger_process_restart(delay_sec: float = 0.3, force_exit_sec: float = 25.0) -> None:
    """Schedule a graceful SIGTERM (for systemd auto-restart) with a forced exit fallback."""

    def _send_sigterm() -> None:
        os.kill(os.getpid(), signal.SIGTERM)

    def _force_exit() -> None:
        os._exit(1)

    t_term = threading.Timer(delay_sec, _send_sigterm)
    t_term.daemon = True
    t_term.start()

    t_force = threading.Timer(force_exit_sec, _force_exit)
    t_force.daemon = True
    t_force.start()


class BackfillRequest(BaseModel):
    dry_run: bool = False


class CustomSiteCreate(BaseModel):
    display_name: str = Field(..., min_length=1, max_length=80)
    base_url: str = Field(default="", max_length=300)
    default_engine: str = Field(default="gallery-dl")
    request_delay_sec: float = Field(default=1.5, ge=0.0, le=120.0)
    default_destination: str = Field(default="telegram")
    css_selector: str = Field(default="")
    icon: str = Field(default="🌐", max_length=8)


class CredentialsUpdate(BaseModel):
    cookies_raw: str | None = None
    credentials: dict[str, Any] | None = None


class TelegramChannelUpsert(BaseModel):
    channel_id: int
    title: str = ""
    role: str = "source"
    last_msg_id: int | None = None
    caption_at_end: bool = True
    fetch_comments: bool = True
    concurrent_downloads: int = Field(default=4, ge=1, le=8)
    catalog_channel_id: int | None = None
    smart_ai_assist: bool | None = None
    skip_promo_chatter: bool | None = None


class CreatorCleanupRequest(BaseModel):
    dry_run: bool = True
    use_ai: bool = True
    channel_id: int | None = None


class MirrorSettingsUpdate(BaseModel):
    enabled: bool = False
    channel_id: str = Field(default="", max_length=120)


class JobCreateRequest(BaseModel):
    site_key: str
    mode: str = Field(default="standard")
    destination: str = Field(default="telegram")
    params: dict[str, Any] = Field(default_factory=dict)


class WorkerConcurrencyUpdate(BaseModel):
    parallel_external_lane: bool


class JobRetryRequest(BaseModel):
    reset_checkpoint: bool = False


class SetFavoriteRequest(BaseModel):
    is_favorite: bool


class SetFavoriteByKeyRequest(BaseModel):
    set_group_key: str | int
    is_favorite: bool


class SetMetadataUpdateRequest(BaseModel):
    creator_name: str | None = Field(default=None, max_length=200)
    caption: str | None = Field(default=None, max_length=4000)
    all_tags: str | None = Field(default=None, max_length=1000)


class SetMetadataByKeyRequest(SetMetadataUpdateRequest):
    set_group_key: str | int


class SetsBulkUpdateRequest(BaseModel):
    set_group_keys: list[str | int] = Field(..., min_length=1, max_length=500)
    is_favorite: bool | None = None
    creator_name: str | None = Field(default=None, max_length=200)
    caption: str | None = Field(default=None, max_length=4000)
    all_tags: str | None = Field(default=None, max_length=1000)
    add_tags: str | None = Field(default=None, max_length=1000)


class UploadInitRequest(BaseModel):
    upload_mode: str = Field(default="host")  # host | telegram | local
    total_bytes: int = Field(default=0, ge=0)
    file_count: int = Field(default=1, ge=1)
    bundle_name: str = Field(default="")
    is_folder: bool = False
    is_public: bool = False
    expiry_choice: str = Field(default="7d")
    creator_name: str = Field(default="")
    all_tags: str = Field(default="")
    caption: str = Field(default="")


class HostedPatchRequest(BaseModel):
    is_public: bool | None = None
    expiry_choice: str | None = None


class HostedArchiveRequest(BaseModel):
    destination: str = Field(default="telegram")
    creator_name: str = Field(default="")
    all_tags: str = Field(default="")
    caption: str = Field(default="")
    delete_local_after: bool = False


class AISettingsUpdate(BaseModel):
    provider: str = Field(default="gemini")
    models: dict[str, str] = Field(default_factory=dict)
    api_keys: dict[str, str] = Field(default_factory=dict)
    ollama_base_url: str = Field(default="")
    vision_enabled: bool = False


class AITestRequest(BaseModel):
    provider: str | None = None
    model: str | None = None
    api_key: str | None = None
    ollama_base_url: str | None = None
    vision_enabled: bool | None = None


class AIAnalyzeRequest(BaseModel):
    urls: list[str] | str
    prompt: str = Field(default="")
    site_key: str = Field(default="auto")
    fetch_strategy: str = Field(default="auto")
    force_ai: bool = False
    crawl_mode: str = Field(default="pagination")
    max_steps: int = Field(default=5, ge=1, le=25)


class AIDownloadRequest(BaseModel):
    site_key: str = Field(default="ai_importer")
    destination: str = Field(default="telegram")  # telegram | local | host
    source_url: str = Field(default="")
    referer: str = Field(default="")
    user_agent: str = Field(default="")
    creator_name: str = Field(default="")
    all_tags: str = Field(default="")
    set_title: str = Field(default="")
    selected_urls: list[str] = Field(..., min_length=1)
    is_public: bool = False
    expiry_choice: str = Field(default="7d")


class DomainRecipeSave(BaseModel):
    domain: str = Field(..., min_length=1, max_length=255)
    recipe: dict[str, Any] = Field(default_factory=dict)
    item_count: int | None = None


class CreatorAliasCreateRequest(BaseModel):
    alias: str = Field(..., min_length=1, max_length=150)
    canonical_name: str = Field(..., min_length=1, max_length=150)


class AliasApplyRequest(BaseModel):
    dry_run: bool = False


class AIOrganizeScopeRequest(BaseModel):
    source_site: str = Field(default="", max_length=60)
    source_channel_id: int | None = None
    set_group_keys: list[str] | None = None
    uncategorized_only: bool = True
    batch_size: int = Field(default=40, ge=1, le=60)
    limit: int | None = Field(default=None, ge=1, le=5000)


class AIOrganizeCommitItem(BaseModel):
    set_group_key: str | int
    creator: str | None = Field(default=None, max_length=200)
    character: str | None = Field(default=None, max_length=100)
    tags: list[str] | str | None = None
    add_tags: list[str] | str | None = None


class AIOrganizeCommitRequest(BaseModel):
    items: list[AIOrganizeCommitItem] = Field(..., min_length=1, max_length=2000)
    provider: str = Field(default="")
    model: str = Field(default="")
    input_tokens: int = Field(default=0, ge=0)
    output_tokens: int = Field(default=0, ge=0)
    estimated_cost_usd: float = Field(default=0.0, ge=0.0)


class AIOrganizeRevertRequest(BaseModel):
    batch_id: int | None = None


class ChannelRuleAnalyzeRequest(BaseModel):
    sample_source: str = Field(default="auto")  # auto | archive | telegram
    limit: int = Field(default=25, ge=5, le=50)
    save: bool = False


class ChannelRulePreviewRequest(BaseModel):
    rule_profile: dict[str, Any] = Field(default_factory=dict)
    samples: list[dict[str, Any]] | None = None
    sample_source: str = Field(default="auto")
    limit: int = Field(default=25, ge=5, le=50)


def get_disk_status(path: Path, guard_min_free_gb: float) -> dict[str, Any]:
    """Return disk space telemetry in GB relative to the configured disk guard."""
    target = path if path.exists() else path.parent
    usage = shutil.disk_usage(target)
    gb = 1024 ** 3
    total_gb = round(usage.total / gb, 2)
    used_gb = round(usage.used / gb, 2)
    free_gb = round(usage.free / gb, 2)
    used_pct = round((usage.used / usage.total) * 100, 1) if usage.total else 0.0
    return {
        "total_gb": total_gb,
        "used_gb": used_gb,
        "free_gb": free_gb,
        "used_pct": used_pct,
        "guard_min_free_gb": guard_min_free_gb,
        "disk_ok": free_gb >= guard_min_free_gb,
    }


def _mask_credentials(creds: dict[str, Any] | None) -> dict[str, Any]:
    if not creds:
        return {"has_cookies": False, "cookie_meta": {}, "fields": {}}
    raw_fields = creds.get("credentials") or {}
    masked: dict[str, Any] = {}
    for k, v in raw_fields.items():
        if not v:
            masked[k] = ""
        elif any(s in k.lower() for s in ("password", "secret", "token")):
            masked[k] = "••••••••"
        else:
            masked[k] = v
    return {
        "has_cookies": bool((creds.get("cookies_raw") or "").strip()),
        "cookies_format": creds.get("cookies_format") or "",
        "cookie_meta": creds.get("cookies_meta") or {},
        "fields": masked,
        "updated_at": creds.get("updated_at"),
    }


def create_app(
    settings: Settings | None = None,
    db: Database | None = None,
    tg_manager: Any | None = None,
    ai_client: MultiProviderAIClient | None = None,
    start_worker: bool = True,
) -> FastAPI:
    """Construct and configure the FastAPI application."""
    cfg = settings or load_settings()
    crypto = CryptoManager(cfg.app_encryption_key) if cfg.app_encryption_key else None
    database = db or Database(cfg.db_path, crypto=crypto)
    database.init_schema()
    if cfg.source_channel:
        database.backfill_telegram_source_metadata(default_source_channel_id=cfg.source_channel)
    session_mgr = tg_manager or TelegramSessionManager(cfg)
    if not tg_manager and not (cfg.api_id and cfg.api_hash):
        saved_api = database.telegram_api()
        if saved_api:
            session_mgr.configure_api(**saved_api)
    registry = ProviderRegistry(database)
    worker = JobQueueManager(
        settings=cfg, db=database, tg_manager=session_mgr, registry=registry, ai_client=ai_client
    )
    organizer_mgr = AIOrganizerRunManager(cfg, database, ai_client=ai_client)
    telemetry_sampler = NetworkTrafficSampler(interval_sec=1.0, history_len=60)
    telemetry_sampler.sample_once()
    bg_tasks: set[asyncio.Task[None]] = set()
    uploads: dict[str, UploadSession] = {}
    boot_id = secrets.token_hex(8)
    auth_enabled = bool(
        cfg.dashboard_user and cfg.dashboard_password_hash and cfg.session_secret
    )

    @asynccontextmanager
    async def lifespan(_app: FastAPI):
        if start_worker:
            await worker.start()
        await telemetry_sampler.start()
        try:
            yield
        finally:
            for session in uploads.values():
                session.claim.close()
            uploads.clear()
            await telemetry_sampler.stop()
            for t in list(bg_tasks):
                t.cancel()
            if bg_tasks:
                await asyncio.gather(*bg_tasks, return_exceptions=True)
            active_org = getattr(fastapi_app.state, "ai_organizer", organizer_mgr)
            for t in list(active_org._tasks.values()):
                t.cancel()
            if active_org._tasks:
                await asyncio.gather(*active_org._tasks.values(), return_exceptions=True)
            if start_worker:
                await worker.stop()
            if hasattr(session_mgr, "close"):
                await session_mgr.close()

    fastapi_app = FastAPI(
        title="tg_archiver",
        version="3.0.0",
        description="Creator & Media Archive Search UI, Plugin Tabs, and Async Worker Queue",
        lifespan=lifespan,
    )

    fastapi_app.state.settings = cfg
    fastapi_app.state.db = database
    fastapi_app.state.tg_manager = session_mgr
    fastapi_app.state.registry = registry
    fastapi_app.state.worker = worker
    fastapi_app.state.ai_organizer = organizer_mgr
    fastapi_app.state.telemetry_sampler = telemetry_sampler
    fastapi_app.state.boot_id = boot_id
    fastapi_app.state.auth_enabled = auth_enabled

    @fastapi_app.middleware("http")
    async def dashboard_auth_middleware(request: Request, call_next):
        if not auth_enabled:
            return await call_next(request)

        path = request.url.path
        if path in {"/login", "/logout", "/static/styles.css"}:
            return await call_next(request)
        if is_direct_localhost_health_request(request):
            return await call_next(request)

        token = request.cookies.get(SESSION_COOKIE_NAME, "")
        user = verify_session_token(
            token,
            expected_username=cfg.dashboard_user,
            secret=cfg.session_secret,
        )
        if user:
            request.state.dashboard_user = user
            return await call_next(request)

        if path.startswith("/api/") or path.startswith("/ws/"):
            return JSONResponse(status_code=401, content={"detail": "Not authenticated"})
        return RedirectResponse(url="/login", status_code=302)

    if STATIC_DIR.exists():
        fastapi_app.mount("/static", StaticFiles(directory=str(STATIC_DIR)), name="static")

    fastapi_app.include_router(create_share_router(cfg, database))
    fastapi_app.include_router(create_reading_router(cfg, database, worker.pause_for_low_disk))

    @fastapi_app.get("/login", include_in_schema=False)
    async def login_page(request: Request):
        if auth_enabled:
            token = request.cookies.get(SESSION_COOKIE_NAME, "")
            if verify_session_token(
                token,
                expected_username=cfg.dashboard_user,
                secret=cfg.session_secret,
            ):
                return RedirectResponse(url="/", status_code=302)
        return HTMLResponse(content=render_login_html())

    @fastapi_app.post("/login", include_in_schema=False)
    async def login_submit(request: Request):
        ctype = (request.headers.get("content-type") or "").lower()
        is_json = "application/json" in ctype
        username = ""
        password = ""
        if is_json:
            try:
                body_data = await request.json()
                username = str(body_data.get("username") or "").strip()
                password = str(body_data.get("password") or "")
            except Exception:
                pass
        else:
            raw_body = (await request.body()).decode("utf-8", errors="ignore")
            parsed = parse_qs(raw_body, keep_blank_values=True)
            username = str((parsed.get("username") or [""])[0]).strip()
            password = str((parsed.get("password") or [""])[0])

        user_ok = bool(cfg.dashboard_user) and hmac.compare_digest(
            username, cfg.dashboard_user
        )
        pw_ok = verify_password(password, cfg.dashboard_password_hash)
        if not (auth_enabled and user_ok and pw_ok):
            if is_json:
                return JSONResponse(status_code=401, content={"detail": "Invalid username or password."})
            return HTMLResponse(
                content=render_login_html("Invalid username or password.", username),
                status_code=401,
            )

        token = create_session_token(cfg.dashboard_user, cfg.session_secret)
        if is_json:
            resp: Any = JSONResponse(content={"ok": True, "username": cfg.dashboard_user})
        else:
            resp = RedirectResponse(url="/", status_code=303)
        resp.set_cookie(
            key=SESSION_COOKIE_NAME,
            value=token,
            max_age=SESSION_MAX_AGE_SEC,
            path="/",
            httponly=True,
            secure=is_https_request(request),
            samesite="lax",
        )
        return resp

    @fastapi_app.api_route("/logout", methods=["GET", "POST"], include_in_schema=False)
    async def logout_endpoint(request: Request):
        resp = RedirectResponse(url="/login", status_code=303)
        resp.delete_cookie(
            key=SESSION_COOKIE_NAME,
            path="/",
            httponly=True,
            secure=is_https_request(request),
            samesite="lax",
        )
        return resp

    @fastapi_app.get("/", include_in_schema=False)
    async def index() -> HTMLResponse:
        index_file = STATIC_DIR / "index.html"
        if not index_file.exists():
            raise HTTPException(status_code=404, detail="Frontend index.html not found.")
        html_text = index_file.read_text(encoding="utf-8")
        html_text = html_text.replace(
            'href="/static/styles.css"', f'href="/static/styles.css?v={boot_id}"'
        ).replace(
            'src="/static/app.js"', f'src="/static/app.js?v={boot_id}"'
        )
        for name in ("reading.css", "reading.js"):
            html_text = html_text.replace(f'"/static/{name}"', f'"/static/{name}?v={boot_id}"')
        return HTMLResponse(
            content=html_text,
            headers={"Cache-Control": "no-store, must-revalidate"},
        )

    @fastapi_app.get("/api/health")
    async def health() -> dict[str, str]:
        return {"status": "ok"}

    def _build_mirror_summary() -> dict[str, Any]:
        m_cfg = database.get_mirror_settings(cfg)
        base_stats = database.stats()
        eligible = int(base_stats.get("volumes_linked") or 0)
        resolved_id = m_cfg.get("resolved_channel_id")
        if resolved_id:
            pending = len(database.list_volumes_needing_mirror(target_mirror_channel_id=int(resolved_id)))
            mirrored = max(0, eligible - pending)
        else:
            mirrored = int(base_stats.get("volumes_mirrored") or 0)
        return {
            **m_cfg,
            "mirrored_volumes": mirrored,
            "mirror_eligible_volumes": eligible,
            "volumes_total": int(base_stats.get("volumes_total") or 0),
        }

    def _build_enriched_stats() -> dict[str, Any]:
        s = database.stats()
        disk_thumbs = get_thumbnail_storage_stats(cfg.thumbnails_dir)
        if disk_thumbs["file_count"] > 0:
            s["thumb_count"] = max(int(s.get("thumb_count") or 0), int(disk_thumbs["file_count"]))
            s["thumb_bytes"] = int(disk_thumbs["total_bytes"])
            s["thumb_mb"] = float(disk_thumbs["total_mb"])
        s["thumb_disk_files"] = int(disk_thumbs["file_count"])
        s["thumb_disk_bytes"] = int(disk_thumbs["total_bytes"])
        m_sum = _build_mirror_summary()
        s["mirror_backup_enabled"] = m_sum["enabled"]
        s["mirror_backup_channel_id"] = m_sum["channel_id"]
        s["mirror_backup_resolved_id"] = m_sum["resolved_channel_id"]
        s["mirror_channel_title"] = m_sum["channel_title"]
        s["mirrored_volumes"] = m_sum["mirrored_volumes"]
        s["mirror_eligible_volumes"] = m_sum["mirror_eligible_volumes"]
        return s

    @fastapi_app.get("/api/system/status")
    async def system_status() -> dict[str, Any]:
        src_ch = database.get_telegram_channel(cfg.source_channel)
        next_batch_raw = database.get_setting("next_batch_num", "1")
        return {
            "boot_id": boot_id,
            "disk": get_disk_status(cfg.base_dir, cfg.disk_guard_min_free_gb),
            "stats": _build_enriched_stats(),
            "pipeline": {
                "max_bundle_mb": cfg.max_bundle_mb,
                "max_batch_mb": cfg.max_batch_mb,
                "split_volume_mb": cfg.split_volume_mb,
                "archive_volume_size_mb": cfg.effective_volume_size_mb,
                "parallel_external_lane": worker.parallel_external_lane_enabled(),
                "lanes": worker.get_lane_status(),
                "next_batch_num": int(next_batch_raw or 1),
                "last_msg_id": src_ch["last_msg_id"] if src_ch else 0,
                "source_channel": cfg.source_channel,
                "backup_channel": cfg.backup_channel,
            },
        }

    @fastapi_app.get("/api/system/telemetry")
    async def system_telemetry() -> dict[str, Any]:
        sampler: NetworkTrafficSampler = getattr(
            fastapi_app.state, "telemetry_sampler", telemetry_sampler
        )
        return sampler.snapshot()

    @fastapi_app.post("/api/system/restart", status_code=202)
    async def restart_server() -> dict[str, Any]:
        """Gracefully pause active jobs with checkpoints, then trigger systemd restart."""
        paused_ids: list[int] = []
        if start_worker or getattr(worker, "_active_tasks", None):
            paused_ids = await worker.prepare_graceful_restart(timeout_sec=18.0)
        trigger_process_restart()
        return {
            "status": "restarting",
            "boot_id": boot_id,
            "auto_resume_job_ids": paused_ids,
        }

    # ---------- Archive Search & Backfill (Phase 2) ----------

    @fastapi_app.get("/api/stats")
    async def stats_endpoint() -> dict[str, Any]:
        return _build_enriched_stats()

    @fastapi_app.get("/api/sets")
    async def list_sets(
        selection: bool = Query(default=False),
        q: str = Query(default="", max_length=200),
        creator: str = Query(default="", max_length=120),
        tag: str = Query(default="", max_length=120),
        source_site: str = Query(default="", max_length=60),
        source_channel_id: str = Query(default="", max_length=32),
        channel_id: str = Query(default="", max_length=32),
        batch_num: str = Query(default="", max_length=20),
        date_from: str = Query(default="", max_length=32),
        date_to: str = Query(default="", max_length=32),
        favorites_only: bool = Query(default=False),
        uncategorized_only: bool = Query(default=False),
        grouped: bool = Query(default=True),
        media_type: str = Query(default="", max_length=20),
        sort: str = Query(default="", max_length=32),
        seed: str = Query(default="", max_length=64),
        limit: int = Query(default=24, ge=1, le=100),
        offset: int = Query(default=0, ge=0),
    ) -> dict[str, Any]:
        allowed_sorts = {
            "recently_added",
            "recently_favorited",
            "favorited",
            "post_date_desc",
            "post_date_asc",
            "batch_desc",
            "most_files",
            "file_count_desc",
            "largest_size",
            "size_desc",
            "random",
            "shuffle",
        }
        sort_clean = sort.strip().lower() or ("recently_favorited" if favorites_only else "recently_added")
        if sort_clean not in allowed_sorts:
            raise HTTPException(status_code=400, detail=f"Invalid sort option: {sort}")

        mt_clean = media_type.strip().lower()
        if mt_clean and mt_clean not in {"video", "videos", "vid", "photo", "photos", "image", "images", "img"}:
            raise HTTPException(status_code=400, detail=f"Invalid media_type filter: {media_type}")

        parsed_batch: int | None = None
        if batch_num.strip():
            try:
                parsed_batch = int(batch_num.strip())
            except ValueError as exc:
                raise HTTPException(status_code=400, detail="batch_num must be an integer.") from exc

        raw_ch = (source_channel_id or channel_id).strip()
        parsed_channel_id: int | None = None
        if raw_ch:
            try:
                parsed_channel_id = int(raw_ch)
            except ValueError as exc:
                raise HTTPException(status_code=400, detail="source_channel_id must be an integer.") from exc

        result = await asyncio.to_thread(
            database.search_sets,
            selection=selection,
            query=q,
            creator=creator,
            tag=tag,
            source_site=source_site,
            source_channel_id=parsed_channel_id,
            batch_num=parsed_batch,
            date_from=date_from,
            date_to=date_to,
            favorites_only=favorites_only,
            uncategorized_only=uncategorized_only,
            grouped=grouped,
            media_type=mt_clean,
            sort=sort_clean,
            seed=seed or None,
            limit=limit,
            offset=offset,
        )
        if selection:
            return result
        out: dict[str, Any] = {
            "total": result["total"],
            "grouped": bool(result.get("grouped", grouped)),
            "sort": sort_clean,
            "limit": limit,
            "offset": offset,
            "items": result["items"],
        }
        if result.get("seed") is not None:
            out["seed"] = result["seed"]
        return out

    @fastapi_app.post("/api/sets/favorite")
    async def set_group_favorite_by_body(payload: SetFavoriteByKeyRequest) -> dict[str, Any]:
        updated = database.set_group_favorite(payload.set_group_key, payload.is_favorite)
        if not updated:
            raise HTTPException(status_code=404, detail="Archive set group not found.")
        return updated

    @fastapi_app.patch("/api/sets/metadata")
    async def update_group_metadata_by_body(payload: SetMetadataByKeyRequest) -> dict[str, Any]:
        if payload.creator_name is None and payload.caption is None and payload.all_tags is None:
            raise HTTPException(status_code=400, detail="At least one metadata field must be provided.")
        updated = database.update_group_metadata(
            payload.set_group_key,
            creator_name=payload.creator_name,
            caption=payload.caption,
            all_tags=payload.all_tags,
        )
        if not updated:
            raise HTTPException(status_code=404, detail="Archive set group not found.")
        await asyncio.to_thread(export_master_index_csv, database, cfg.index_csv_path)
        return updated

    @fastapi_app.post("/api/sets/bulk-update")
    async def bulk_update_sets_endpoint(payload: SetsBulkUpdateRequest) -> dict[str, Any]:
        if (
            payload.is_favorite is None
            and payload.creator_name is None
            and payload.caption is None
            and payload.all_tags is None
            and payload.add_tags is None
        ):
            raise HTTPException(status_code=400, detail="Provide at least one field to update.")
        res = database.bulk_update_groups(
            payload.set_group_keys,
            is_favorite=payload.is_favorite,
            creator_name=payload.creator_name,
            caption=payload.caption,
            all_tags=payload.all_tags,
            add_tags=payload.add_tags,
        )
        if any(v is not None for v in (payload.creator_name, payload.caption, payload.all_tags, payload.add_tags)):
            if res.get("updated_rows", 0) > 0:
                await asyncio.to_thread(export_master_index_csv, database, cfg.index_csv_path)
        return res

    @fastapi_app.post("/api/sets/{group_key:path}/favorite")
    async def set_group_favorite_by_path(group_key: str, payload: SetFavoriteRequest) -> dict[str, Any]:
        updated = database.set_group_favorite(group_key, payload.is_favorite)
        if not updated:
            raise HTTPException(status_code=404, detail="Archive set group not found.")
        return updated

    @fastapi_app.patch("/api/sets/{group_key:path}/metadata")
    async def update_group_metadata_by_path(group_key: str, payload: SetMetadataUpdateRequest) -> dict[str, Any]:
        if payload.creator_name is None and payload.caption is None and payload.all_tags is None:
            raise HTTPException(status_code=400, detail="At least one metadata field must be provided.")
        updated = database.update_group_metadata(
            group_key,
            creator_name=payload.creator_name,
            caption=payload.caption,
            all_tags=payload.all_tags,
        )
        if not updated:
            raise HTTPException(status_code=404, detail="Archive set group not found.")
        await asyncio.to_thread(export_master_index_csv, database, cfg.index_csv_path)
        return updated

    def _serve_cached_thumb(request: Request, thumb_path: Path, cache_control: str) -> Response:
        st = thumb_path.stat()
        etag = f'"{st.st_mtime_ns:x}-{st.st_size:x}"'
        inm = request.headers.get("if-none-match") or ""
        if inm:
            candidates = [c.strip() for c in inm.split(",")]
            if "*" in candidates or any(
                (c[2:] if c.startswith("W/") else c) == etag for c in candidates
            ):
                return Response(
                    status_code=304,
                    headers={"ETag": etag, "Cache-Control": cache_control},
                )
        return FileResponse(
            thumb_path,
            media_type="image/webp",
            headers={"Cache-Control": cache_control, "ETag": etag},
        )

    @fastapi_app.api_route("/api/thumbs/{thumb_id}", methods=["GET", "HEAD"])
    async def get_media_thumb(thumb_id: int, request: Request) -> Response:
        t = database.get_thumb_by_id(thumb_id)
        if not t:
            raise HTTPException(status_code=404, detail="Thumbnail not found.")
        thumb_path = resolve_thumb_path(cfg, t.get("relpath"))
        if not thumb_path:
            raise HTTPException(status_code=404, detail="Thumbnail file not found.")
        return _serve_cached_thumb(request, thumb_path, "private, max-age=604800, immutable")

    @fastapi_app.api_route("/api/sets/{set_id}/thumb", methods=["GET", "HEAD"])
    async def get_archive_set_thumb(set_id: int, request: Request) -> Response:
        row = database.get_archive_set(set_id)
        if not row:
            raise HTTPException(status_code=404, detail="Archive set not found.")
        thumb_path = resolve_thumb_path(cfg, row.get("thumb_relpath"))
        if not thumb_path:
            for t in database.list_set_thumbs(set_id):
                thumb_path = resolve_thumb_path(cfg, t.get("relpath"))
                if thumb_path:
                    break
        if not thumb_path:
            raise HTTPException(status_code=404, detail="Thumbnail not found.")
        return _serve_cached_thumb(request, thumb_path, "private, max-age=86400")

    @fastapi_app.delete("/api/sets/{set_id}")
    async def delete_archive_set_endpoint(set_id: int) -> dict[str, Any]:
        deleted = database.delete_archive_set(set_id)
        if not deleted:
            raise HTTPException(status_code=404, detail="Archive set not found.")
        delete_thumb_dir_for_set(cfg, set_id)
        delete_thumb_file(cfg, deleted.get("thumb_relpath"))
        for rel in deleted.get("thumb_relpaths") or []:
            delete_thumb_file(cfg, rel)
        return {"deleted": True, "id": set_id}

    @fastapi_app.get("/api/facets")
    async def get_facets(top_n: int = Query(default=24, ge=5, le=100)) -> dict[str, Any]:
        return database.facets(top_n=top_n)

    @fastapi_app.get("/api/secrets/zip-password")
    async def get_zip_password() -> dict[str, str]:
        return {"zip_password": cfg.zip_password}

    @fastapi_app.post("/api/export-csv")
    async def trigger_export_csv() -> dict[str, Any]:
        count = await asyncio.to_thread(export_master_index_csv, database, cfg.index_csv_path)
        return {"exported_rows": count, "filename": cfg.index_csv_path.name}

    @fastapi_app.post("/api/backfill-links")
    async def trigger_backfill_links(payload: BackfillRequest) -> dict[str, Any]:
        try:
            async with session_mgr.acquire() as client:
                report = await backfill_backup_links(
                    client, database, cfg.backup_channel, dry_run=payload.dry_run
                )
            return asdict(report)
        except RuntimeError as exc:
            raise HTTPException(status_code=503, detail=str(exc)) from exc
        except Exception as exc:
            raise HTTPException(
                status_code=500, detail=f"Backfill failed: {type(exc).__name__}: {exc}"
            ) from exc

    @fastapi_app.post("/api/backfill-thumbs")
    async def trigger_backfill_thumbs(
        payload: dict[str, Any] | None = Body(default=None),
    ) -> dict[str, Any]:
        force = bool((payload or {}).get("force", False))
        job = await worker.enqueue_job(
            site_key="telegram",
            mode="standard",
            destination="local",
            params={"action": "backfill_thumbs", "force": force},
        )
        return {"job": job}

    @fastapi_app.post("/api/normalize-creators")
    async def trigger_normalize_creators(
        payload: CreatorCleanupRequest | None = Body(default=None),
    ) -> dict[str, Any]:
        req = payload or CreatorCleanupRequest()
        res = await cleanup_existing_creator_tags(
            cfg,
            database,
            channel_id=req.channel_id,
            dry_run=req.dry_run,
            use_ai=req.use_ai,
            ai_client=ai_client,
        )
        if not req.dry_run and res.get("updated", 0) > 0:
            await asyncio.to_thread(export_master_index_csv, database, cfg.index_csv_path)
        return res

    @fastapi_app.get("/api/mirror/settings")
    async def get_mirror_settings_endpoint() -> dict[str, Any]:
        return _build_mirror_summary()

    @fastapi_app.put("/api/mirror/settings")
    async def update_mirror_settings_endpoint(payload: MirrorSettingsUpdate) -> dict[str, Any]:
        ch_clean = (payload.channel_id or "").strip()
        if payload.enabled and not ch_clean:
            raise HTTPException(
                status_code=400,
                detail="Mirror Channel ID or @username is required when mirror backup is enabled.",
            )
        parsed_int = database._parse_int_channel(ch_clean)
        if parsed_int is not None and parsed_int == int(cfg.backup_channel):
            raise HTTPException(
                status_code=400,
                detail="Mirror channel cannot be the same as the primary backup channel.",
            )
        database.save_mirror_settings(enabled=payload.enabled, channel_id=ch_clean)
        return _build_mirror_summary()

    @fastapi_app.post("/api/mirror/test")
    async def test_mirror_channel_endpoint(
        payload: dict[str, Any] | None = Body(default=None),
    ) -> dict[str, Any]:
        raw_target = str(
            (payload or {}).get("channel_id")
            or database.get_mirror_settings(cfg).get("channel_id")
            or ""
        ).strip()
        if not raw_target:
            raise HTTPException(status_code=400, detail="Enter a Mirror Channel ID or @username to test.")
        try:
            async with session_mgr.acquire() as client:
                res = await test_mirror_channel(
                    client,
                    raw_target,
                    primary_backup_channel=cfg.backup_channel,
                )
            cur = database.get_mirror_settings(cfg)
            if cur["channel_id"] == raw_target:
                database.save_mirror_settings(
                    enabled=bool(cur["enabled"]),
                    channel_id=raw_target,
                    resolved_channel_id=res.get("channel_id"),
                    channel_title=res.get("title") or "",
                )
            return res
        except ValueError as exc:
            raise HTTPException(status_code=400, detail=str(exc)) from exc
        except PermissionError as exc:
            raise HTTPException(status_code=403, detail=str(exc)) from exc
        except Exception as exc:
            raise HTTPException(
                status_code=503,
                detail=f"Mirror channel test failed: {type(exc).__name__}: {exc}",
            ) from exc

    @fastapi_app.post("/api/mirror/backfill")
    async def trigger_mirror_backfill() -> dict[str, Any]:
        m_cfg = database.get_mirror_settings(cfg)
        if not m_cfg["enabled"] or not m_cfg["channel_id"]:
            raise HTTPException(
                status_code=400,
                detail="Enable Mirror Backup and save a target channel ID first.",
            )
        job = await worker.enqueue_job(
            site_key="telegram",
            mode="standard",
            destination="local",
            params={"action": "mirror_backfill"},
        )
        return {"job": job}

    async def _serve_volume_download(vol: dict[str, Any]) -> FileResponse:
        free_gb = get_free_disk_gb(cfg.base_dir)
        if free_gb < cfg.disk_guard_min_free_gb:
            raise HTTPException(
                status_code=507,
                detail=f"Disk guard active: {free_gb:.2f} GB free < {cfg.disk_guard_min_free_gb:g} GB.",
            )
        tmp_dir = Path(tempfile.mkdtemp(prefix="tg_vol_dl_"))
        dest = tmp_dir / str(vol["volume_name"])
        try:
            with DiskReservation(cfg, get_free_disk_gb) as claim:
                claim.resize(vol.get("size_bytes") or 0)
                async with session_mgr.acquire() as client:
                    res = await download_archived_volume_from_telegram(client, vol, dest)
        except DiskSpaceGuardTriggered as exc:
            shutil.rmtree(tmp_dir, ignore_errors=True)
            raise await upload_disk_error(exc) from exc
        except asyncio.CancelledError:
            shutil.rmtree(tmp_dir, ignore_errors=True)
            raise
        except Exception as exc:
            shutil.rmtree(tmp_dir, ignore_errors=True)
            raise HTTPException(
                status_code=502,
                detail=f"Failed to download {vol['volume_name']}: {exc}",
            ) from exc
        return FileResponse(
            dest,
            filename=str(vol["volume_name"]),
            media_type="application/octet-stream",
            headers={
                "X-Archive-Volume-Source": str(res["source"]),
                "X-Archive-Fallback-Used": "true" if res["fallback_used"] else "false",
            },
            background=BackgroundTask(shutil.rmtree, tmp_dir, ignore_errors=True),
        )

    @fastapi_app.get("/api/volumes/{volume_id}/download")
    async def download_volume_by_id(volume_id: int) -> FileResponse:
        vol = database.get_volume_record(volume_id=volume_id)
        if not vol:
            raise HTTPException(status_code=404, detail="Archive volume not found.")
        return await _serve_volume_download(vol)

    @fastapi_app.get("/api/volumes/by-name/{volume_name}/download")
    async def download_volume_by_name(volume_name: str) -> FileResponse:
        vol = database.get_volume_record(volume_name=volume_name)
        if not vol:
            raise HTTPException(status_code=404, detail="Archive volume not found.")
        return await _serve_volume_download(vol)

    # ---------- Providers, Custom Sites & Encrypted Credentials (Phase 3) ----------

    @fastapi_app.get("/api/providers")
    async def list_providers() -> dict[str, Any]:
        return {"providers": registry.list_schemas_with_auth()}

    @fastapi_app.post("/api/providers/custom")
    async def create_custom_provider(payload: CustomSiteCreate) -> dict[str, Any]:
        try:
            schema = registry.register_custom_site(
                display_name=payload.display_name,
                base_url=payload.base_url,
                default_engine=payload.default_engine,
                request_delay_sec=payload.request_delay_sec,
                default_destination=payload.default_destination,
                css_selector=payload.css_selector,
                icon=payload.icon,
            )
            return {"provider": schema}
        except ValueError as exc:
            raise HTTPException(status_code=400, detail=str(exc)) from exc

    @fastapi_app.delete("/api/providers/custom/{site_key}")
    async def remove_custom_provider(site_key: str) -> dict[str, bool]:
        deleted = database.delete_custom_source(site_key)
        if not deleted:
            raise HTTPException(status_code=404, detail="Custom site not found.")
        return {"deleted": True}

    @fastapi_app.get("/api/providers/{site_key}/credentials")
    async def get_provider_credentials(site_key: str) -> dict[str, Any]:
        try:
            provider = registry.get_provider(site_key)
        except KeyError as exc:
            raise HTTPException(status_code=404, detail=str(exc)) from exc
        creds = database.get_site_credentials(site_key)
        return {
            "site_key": site_key,
            "auth_status": provider.validate_auth(creds),
            "credentials": _mask_credentials(creds),
        }

    @fastapi_app.put("/api/providers/{site_key}/credentials")
    async def save_provider_credentials(site_key: str, payload: CredentialsUpdate) -> dict[str, Any]:
        try:
            provider = registry.get_provider(site_key)
        except KeyError as exc:
            raise HTTPException(status_code=404, detail=str(exc)) from exc

        existing = database.get_site_credentials(site_key)
        merged_creds = dict(existing.get("credentials") or {}) if existing else {}
        if payload.credentials is not None:
            for k, v in payload.credentials.items():
                if v == "••••••••":
                    continue
                merged_creds[k] = v

        cookies_raw = payload.cookies_raw
        cookies_fmt = ""
        cookies_meta = None
        if cookies_raw is not None:
            req_names = set(provider.get_schema().auth.required_cookie_names)
            parsed = parse_cookies(cookies_raw)
            cookies_fmt = parsed.format
            cookies_meta = parsed.to_metadata(required_names=req_names or None)

        database.save_site_credentials(
            site_key,
            auth_type="mixed",
            cookies_raw=cookies_raw,
            cookies_format=cookies_fmt,
            cookies_meta=cookies_meta,
            credentials=merged_creds,
        )
        updated = database.get_site_credentials(site_key)
        return {
            "site_key": site_key,
            "auth_status": provider.validate_auth(updated),
            "credentials": _mask_credentials(updated),
        }

    @fastapi_app.post("/api/providers/{site_key}/test-auth")
    async def test_provider_auth(site_key: str) -> dict[str, Any]:
        try:
            provider = registry.get_provider(site_key)
        except KeyError as exc:
            raise HTTPException(status_code=404, detail=str(exc)) from exc
        if site_key == "telegram":
            try:
                async with session_mgr.acquire():
                    return {"ok": True, "message": "Connected to Telegram."}
            except Exception:
                return {"ok": False, "message": "Check your connection or use Connect Telegram."}
        creds = database.get_site_credentials(site_key)
        async with httpx.AsyncClient() as client:
            result = await provider.test_login(creds, client)
        return result

    # ---------- Telegram Multi-Channel Management ----------

    telegram_setup.register_setup(fastapi_app, cfg, database, session_mgr)
    telegram_panel.register_routes(fastapi_app, cfg, database, worker, session_mgr)

    @fastapi_app.get("/api/telegram/dialogs")
    async def list_tg_dialogs() -> dict[str, Any]:
        return {**database.list_telegram_dialogs(), "dc": telegram_panel.dc_snapshot(database)}

    @fastapi_app.post("/api/telegram/dialogs/refresh")
    async def refresh_tg_dialogs() -> dict[str, Any]:
        from telethon.utils import get_peer_id

        discovered: list[dict[str, Any]] = []
        try:
            async with session_mgr.acquire() as client:
                home = get_session_dc_id(client)
                samples = {}
                async for dialog in client.iter_dialogs():
                    if not (
                        getattr(dialog, "is_channel", False)
                        or getattr(dialog, "is_group", False)
                    ):
                        continue
                    entity = getattr(dialog, "entity", None)
                    if entity is None:
                        continue
                    try:
                        peer_id = int(get_peer_id(entity))
                    except Exception:
                        raw_id = getattr(dialog, "id", getattr(entity, "id", None))
                        if raw_id is None:
                            continue
                        peer_id = int(raw_id)
                    if getattr(dialog, "is_channel", False):
                        entity_type = (
                            "supergroup" if getattr(entity, "megagroup", False) else "channel"
                        )
                    else:
                        entity_type = "group"
                    title = (
                        getattr(dialog, "name", None)
                        or getattr(entity, "title", None)
                        or str(peer_id)
                    )
                    dc = get_msg_media_dc_id(getattr(dialog, "message", None))
                    if dc:
                        samples[peer_id] = [dc]
                    discovered.append(
                        {
                            "channel_id": peer_id,
                            "title": str(title).strip(),
                            "username": str(getattr(entity, "username", None) or "").strip(),
                            "entity_type": entity_type,
                            "participants_count": getattr(entity, "participants_count", None),
                        }
                    )
        except Exception as exc:
            raise HTTPException(
                status_code=503,
                detail=f"Telegram dialog refresh failed: {type(exc).__name__}: {exc}",
            ) from exc

        refreshed_at = database.replace_telegram_dialogs(discovered)
        telegram_panel.save_dcs(database, home, samples, "latest post")
        payload = await list_tg_dialogs()
        payload["count"] = len(payload["dialogs"])
        payload["refreshed_at"] = refreshed_at
        return payload

    @fastapi_app.get("/api/telegram/channels")
    async def list_tg_channels() -> dict[str, Any]:
        return {"channels": database.list_telegram_channels()}

    @fastapi_app.post("/api/telegram/channels")
    async def upsert_tg_channel(payload: TelegramChannelUpsert) -> dict[str, Any]:
        database.upsert_telegram_channel(
            channel_id=payload.channel_id,
            title=payload.title,
            role=payload.role,
            last_msg_id=payload.last_msg_id,
            caption_at_end=payload.caption_at_end,
            fetch_comments=payload.fetch_comments,
            concurrent_downloads=payload.concurrent_downloads,
            catalog_channel_id=payload.catalog_channel_id,
            smart_ai_assist=payload.smart_ai_assist,
            skip_promo_chatter=payload.skip_promo_chatter,
        )
        return {"channel": database.get_telegram_channel(payload.channel_id)}

    @fastapi_app.post("/api/telegram/channels/{channel_id}/analyze")
    async def analyze_tg_channel(
        channel_id: int,
        payload: dict[str, Any] | None = Body(default=None),
    ) -> dict[str, Any]:
        use_ai = bool((payload or {}).get("use_ai", True))
        ch_cfg = database.get_telegram_channel(channel_id)
        title = str((ch_cfg or {}).get("title") or "").strip()
        uname = str((ch_cfg or {}).get("username") or "").strip()
        if not title or not uname:
            for dlg in database.list_telegram_dialogs().get("dialogs", []):
                if int(dlg.get("channel_id") or 0) == channel_id:
                    title = title or str(dlg.get("title") or "").strip()
                    uname = uname or str(dlg.get("username") or "").strip()
                    break
        try:
            async with session_mgr.acquire() as client:
                try:
                    entity = await asyncio.wait_for(client.get_input_entity(channel_id), timeout=25.0)
                except ValueError:
                    await asyncio.wait_for(client.get_dialogs(), timeout=25.0)
                    entity = await asyncio.wait_for(client.get_input_entity(channel_id), timeout=25.0)
                if hasattr(client, "get_entity"):
                    try:
                        full = await asyncio.wait_for(client.get_entity(channel_id), timeout=15.0)
                        title = str(getattr(full, "title", None) or title or "").strip()
                        uname = str(getattr(full, "username", None) or uname or "").strip().lstrip("@")
                    except Exception:
                        pass
                profile = await sample_and_profile_channel(
                    client,
                    entity,
                    channel_id,
                    db=database,
                    settings=cfg,
                    title=title,
                    username=uname or None,
                    ai_client=ai_client,
                    use_ai=use_ai,
                )
        except asyncio.CancelledError:
            raise
        except Exception as exc:
            raise HTTPException(
                status_code=503,
                detail=f"Channel analysis failed: {type(exc).__name__}: {exc}",
            ) from exc

        return {
            "channel": database.get_telegram_channel(channel_id),
            "profile": profile,
        }

    async def _collect_channel_text_samples(
        channel_id: int,
        *,
        sample_source: str = "auto",
        limit: int = 25,
    ) -> dict[str, Any]:
        src_mode = (sample_source or "auto").strip().lower()
        ch_cfg = database.get_telegram_channel(channel_id)
        title = str((ch_cfg or {}).get("title") or "").strip()
        uname = str((ch_cfg or {}).get("username") or "").strip()
        if not title or not uname:
            for dlg in database.list_telegram_dialogs().get("dialogs", []):
                if int(dlg.get("channel_id") or 0) == channel_id:
                    title = title or str(dlg.get("title") or "").strip()
                    uname = uname or str(dlg.get("username") or "").strip()
                    break

        archived_samples = database.get_archived_captions_for_channel(channel_id, limit=limit)
        if src_mode == "archive":
            return {
                "channel_id": channel_id,
                "title": title,
                "username": uname,
                "sample_source": "archive",
                "samples": archived_samples,
            }
        if src_mode == "auto" and len(archived_samples) >= min(15, limit):
            return {
                "channel_id": channel_id,
                "title": title,
                "username": uname,
                "sample_source": "archive",
                "samples": archived_samples,
            }

        tg_samples: list[dict[str, Any]] = []
        try:
            async with session_mgr.acquire() as client:
                try:
                    entity = await asyncio.wait_for(client.get_input_entity(channel_id), timeout=25.0)
                except ValueError:
                    await asyncio.wait_for(client.get_dialogs(), timeout=25.0)
                    entity = await asyncio.wait_for(client.get_input_entity(channel_id), timeout=25.0)
                if hasattr(client, "get_entity"):
                    try:
                        full = await asyncio.wait_for(client.get_entity(channel_id), timeout=15.0)
                        title = str(getattr(full, "title", None) or title or "").strip()
                        uname = str(getattr(full, "username", None) or uname or "").strip().lstrip("@")
                    except Exception:
                        pass
                linked = await resolve_linked_chat_id(client, entity)
                raw_posts = await _iter_messages_safe(client, entity, limit=max(limit * 2, 40))
                text_by_id = {
                    int(getattr(m, "id", 0) or 0): (getattr(m, "raw_text", None) or "").strip()
                    for m in raw_posts
                    if int(getattr(m, "id", 0) or 0) > 0
                }
                for m in raw_posts:
                    if getattr(m, "action", None) is not None:
                        continue
                    txt = (getattr(m, "raw_text", None) or "").strip()
                    if not txt:
                        continue
                    rep_to = getattr(getattr(m, "reply_to", None), "reply_to_top_id", None) or getattr(
                        getattr(m, "reply_to", None), "reply_to_msg_id", None
                    )
                    parent_ctx = text_by_id.get(int(rep_to), "") if rep_to else ""
                    if parent_ctx and txt != parent_ctx:
                        full_txt = f"[Reply#{int(rep_to)}: {parent_ctx[:140]}] | {txt}"
                    else:
                        full_txt = txt
                    tg_samples.append(
                        {
                            "msg_id": int(getattr(m, "id", 0) or 0),
                            "is_comment": False,
                            "parent_msg_id": int(rep_to) if rep_to else None,
                            "text": full_txt[:600],
                            "existing_creator": "",
                            "existing_tags": "",
                        }
                    )
                    if len(tg_samples) >= limit:
                        break
                if title or uname or linked:
                    database.upsert_telegram_channel(
                        channel_id=channel_id,
                        title=title,
                        role=str((ch_cfg or {}).get("role") or "source"),
                        username=uname or None,
                        linked_chat_id=linked,
                    )
            if tg_samples or src_mode == "telegram":
                return {
                    "channel_id": channel_id,
                    "title": title,
                    "username": uname,
                    "sample_source": "telegram",
                    "samples": tg_samples,
                }
        except Exception as exc:
            if src_mode == "telegram" and not archived_samples:
                raise HTTPException(
                    status_code=503,
                    detail=f"Telegram text sampling failed: {type(exc).__name__}: {exc}",
                ) from exc

        return {
            "channel_id": channel_id,
            "title": title,
            "username": uname,
            "sample_source": "archive",
            "samples": archived_samples,
        }

    @fastapi_app.get("/api/telegram/channels/{channel_id}/samples")
    async def get_tg_channel_text_samples(
        channel_id: int,
        sample_source: str = Query(default="auto"),
        limit: int = Query(default=25, ge=5, le=50),
    ) -> dict[str, Any]:
        return await _collect_channel_text_samples(
            channel_id, sample_source=sample_source, limit=limit
        )

    @fastapi_app.get("/api/telegram/channels/{channel_id}/rules")
    async def get_tg_channel_rules(channel_id: int) -> dict[str, Any]:
        ch = database.get_telegram_channel(channel_id)
        rp = (ch or {}).get("rule_profile")
        if rp is None:
            rp = default_channel_rule_profile()
            ai_prof = (ch or {}).get("ai_profile") or {}
            if ai_prof.get("generic_tags"):
                rp["generic_tags"] = list(ai_prof["generic_tags"])
            if ai_prof.get("promo_keywords"):
                rp["promo_skip_keywords"] = list(ai_prof["promo_keywords"])
            if ai_prof.get("summary"):
                rp["summary"] = str(ai_prof["summary"])
        return {"channel": ch, "rule_profile": rp}

    @fastapi_app.put("/api/telegram/channels/{channel_id}/rules")
    async def save_tg_channel_rules(
        channel_id: int,
        payload: dict[str, Any] = Body(...),
    ) -> dict[str, Any]:
        raw_rules = payload.get("rule_profile") if isinstance(payload.get("rule_profile"), dict) else payload
        norm_rules, errors = normalize_channel_rule_profile(raw_rules, strict=True)
        if errors:
            raise HTTPException(status_code=400, detail="; ".join(errors))
        updated_ch = database.save_telegram_channel_rule_profile(channel_id, norm_rules)
        return {"channel": updated_ch, "rule_profile": norm_rules}

    @fastapi_app.delete("/api/telegram/channels/{channel_id}/rules")
    async def delete_tg_channel_rules(channel_id: int) -> dict[str, Any]:
        updated_ch = database.save_telegram_channel_rule_profile(channel_id, None)
        return {"channel": updated_ch, "rule_profile": None}

    @fastapi_app.post("/api/telegram/channels/{channel_id}/rules/preview")
    async def preview_tg_channel_rules(
        channel_id: int,
        payload: ChannelRulePreviewRequest,
    ) -> dict[str, Any]:
        samples = payload.samples
        sample_source = payload.sample_source
        if samples is None:
            sampled = await _collect_channel_text_samples(
                channel_id, sample_source=payload.sample_source, limit=payload.limit
            )
            samples = sampled["samples"]
            sample_source = sampled["sample_source"]
        ch = database.get_telegram_channel(channel_id)
        alias_map = database.load_creator_alias_map()
        preview = preview_channel_rules_on_samples(
            samples or [],
            rule_profile=payload.rule_profile,
            ai_profile=(ch or {}).get("ai_profile"),
            alias_map=alias_map,
        )
        preview["sample_source"] = sample_source
        return preview

    @fastapi_app.post("/api/telegram/channels/{channel_id}/analyze-rules")
    async def analyze_tg_channel_rules(
        channel_id: int,
        payload: ChannelRuleAnalyzeRequest | None = Body(default=None),
    ) -> dict[str, Any]:
        req = payload or ChannelRuleAnalyzeRequest()
        sampled = await _collect_channel_text_samples(
            channel_id, sample_source=req.sample_source, limit=req.limit
        )
        samples = sampled["samples"]
        if not samples:
            raise HTTPException(
                status_code=400,
                detail="No non-empty captions found for this channel to analyze.",
            )
        ch = database.get_telegram_channel(channel_id)
        try:
            proposal = await propose_channel_rules_with_ai(
                channel_id=channel_id,
                title=sampled["title"],
                username=sampled["username"],
                samples=samples,
                settings=cfg,
                db=database,
                ai_client=ai_client,
                existing_rule_profile=(ch or {}).get("rule_profile"),
            )
        except AIRateLimitError as exc:
            raise HTTPException(status_code=429, detail=str(exc)) from exc
        except Exception as exc:
            raise HTTPException(
                status_code=400 if "No API key" in str(exc) else 502,
                detail=f"Channel rule generation failed: {exc}",
            ) from exc

        if req.save:
            database.save_telegram_channel_rule_profile(
                channel_id,
                proposal["proposed_rules"],
                title=sampled["title"],
                username=sampled["username"] or None,
            )
            ch = database.get_telegram_channel(channel_id)

        return {
            "channel": ch,
            "channel_id": channel_id,
            "title": sampled["title"],
            "username": sampled["username"],
            "sample_source": sampled["sample_source"],
            "samples": samples,
            "proposed_rules": proposal["proposed_rules"],
            "channel_pattern": proposal["channel_pattern"],
            "validation_errors": proposal["validation_errors"],
            "preview": proposal["preview"],
            "usage": proposal["usage"],
            "provider": proposal["provider"],
            "model": proposal["model"],
        }

    # ---------- Creator Aliases & Batched AI Organizer ----------

    @fastapi_app.get("/api/aliases")
    async def list_creator_aliases_endpoint() -> dict[str, Any]:
        aliases = database.list_creator_aliases()
        return {"aliases": aliases, "count": len(aliases)}

    @fastapi_app.post("/api/aliases")
    async def upsert_creator_alias_endpoint(payload: CreatorAliasCreateRequest) -> dict[str, Any]:
        try:
            created = database.upsert_creator_alias(payload.alias, payload.canonical_name)
        except ValueError as exc:
            raise HTTPException(status_code=400, detail=str(exc)) from exc
        return {"alias": created, "aliases": database.list_creator_aliases()}

    @fastapi_app.delete("/api/aliases/{alias_identifier:path}")
    async def delete_creator_alias_endpoint(alias_identifier: str) -> dict[str, Any]:
        if not database.delete_creator_alias(alias_identifier):
            raise HTTPException(status_code=404, detail="Creator alias not found.")
        return {"deleted": True, "aliases": database.list_creator_aliases()}

    @fastapi_app.post("/api/aliases/apply")
    async def apply_creator_aliases_endpoint(
        payload: AliasApplyRequest | None = Body(default=None),
    ) -> dict[str, Any]:
        dry = bool(payload and payload.dry_run)
        res = database.apply_aliases_to_existing_archive(dry_run=dry)
        if not dry and res.get("updated_rows", 0) > 0:
            await asyncio.to_thread(export_master_index_csv, database, cfg.index_csv_path)
        return res

    @fastapi_app.post("/api/ai/organize/estimate")
    async def ai_organize_estimate_endpoint(
        payload: AIOrganizeScopeRequest | None = Body(default=None),
    ) -> dict[str, Any]:
        req = payload or AIOrganizeScopeRequest()
        est = estimate_uncategorized_cleanup(
            cfg,
            database,
            source_site=req.source_site,
            source_channel_id=req.source_channel_id,
            set_group_keys=req.set_group_keys,
            uncategorized_only=req.uncategorized_only,
            batch_size=req.batch_size,
            limit=req.limit,
        )
        est["recent_batches"] = database.list_ai_cleanup_batches(limit=5)
        return est

    @fastapi_app.post("/api/ai/organize/preview")
    async def ai_organize_preview_endpoint(
        payload: AIOrganizeScopeRequest | None = Body(default=None),
    ) -> dict[str, Any]:
        req = payload or AIOrganizeScopeRequest()
        groups = database.list_uncategorized_groups(
            source_site=req.source_site,
            source_channel_id=req.source_channel_id,
            set_group_keys=req.set_group_keys,
            uncategorized_only=req.uncategorized_only,
            limit=req.limit or req.batch_size,
        )
        if not groups:
            return {
                "suggestions": [],
                "usage": {"input_tokens": 0, "output_tokens": 0, "thinking_tokens": 0, "total_tokens": 0},
                "estimated_cost_usd": 0.0,
                "provider": "",
                "model": "",
                "dry_run": True,
            }
        known = database.list_canonical_creators_for_ai(limit=100)
        amap = database.load_creator_alias_map()
        suggestions: list[dict[str, Any]] = []
        tot_usage = {"input_tokens": 0, "output_tokens": 0, "thinking_tokens": 0, "total_tokens": 0}
        tot_cost = 0.0
        prov = ""
        mod = ""
        for off in range(0, len(groups), req.batch_size):
            chunk = groups[off : off + req.batch_size]
            try:
                res = await analyze_uncategorized_batch(
                    chunk,
                    settings=cfg,
                    db=database,
                    ai_client=ai_client,
                    known_creators=known,
                    alias_map=amap,
                )
            except AIRateLimitError as exc:
                raise HTTPException(status_code=429, detail=str(exc)) from exc
            except Exception as exc:
                raise HTTPException(
                    status_code=400 if "No API key" in str(exc) else 502,
                    detail=f"AI organizer preview failed: {exc}",
                ) from exc
            suggestions.extend(res["suggestions"])
            for k in tot_usage:
                tot_usage[k] += int((res.get("usage") or {}).get(k) or 0)
            tot_cost += float(res.get("cost_usd") or 0.0)
            prov = res.get("provider") or prov
            mod = res.get("model") or mod
        return {
            "suggestions": suggestions,
            "usage": tot_usage,
            "estimated_cost_usd": round(tot_cost, 6),
            "provider": prov,
            "model": mod,
            "dry_run": True,
        }

    @fastapi_app.post("/api/ai/organize/runs")
    async def ai_organize_start_run(
        payload: AIOrganizeScopeRequest | None = Body(default=None),
    ) -> dict[str, Any]:
        req = payload or AIOrganizeScopeRequest()
        run = fastapi_app.state.ai_organizer.start_run(
            source_site=req.source_site,
            source_channel_id=req.source_channel_id,
            set_group_keys=req.set_group_keys,
            uncategorized_only=req.uncategorized_only,
            batch_size=req.batch_size,
            limit=req.limit,
        )
        return {"run": run}

    @fastapi_app.get("/api/ai/organize/runs/{run_id}")
    async def ai_organize_get_run(run_id: str) -> dict[str, Any]:
        run = fastapi_app.state.ai_organizer.get_run(run_id)
        if not run:
            raise HTTPException(status_code=404, detail="Organizer run not found.")
        return {"run": run}

    @fastapi_app.post("/api/ai/organize/runs/{run_id}/pause")
    async def ai_organize_pause_run(run_id: str) -> dict[str, Any]:
        run = fastapi_app.state.ai_organizer.pause_run(run_id)
        if not run:
            raise HTTPException(status_code=404, detail="Organizer run not found.")
        return {"run": run}

    @fastapi_app.post("/api/ai/organize/runs/{run_id}/resume")
    async def ai_organize_resume_run(run_id: str) -> dict[str, Any]:
        run = fastapi_app.state.ai_organizer.resume_run(run_id)
        if not run:
            raise HTTPException(status_code=404, detail="Organizer run not found.")
        return {"run": run}

    @fastapi_app.post("/api/ai/organize/runs/{run_id}/stop")
    async def ai_organize_stop_run(run_id: str) -> dict[str, Any]:
        run = fastapi_app.state.ai_organizer.stop_run(run_id)
        if not run:
            raise HTTPException(status_code=404, detail="Organizer run not found.")
        return {"run": run}

    @fastapi_app.post("/api/ai/organize/commit")
    async def ai_organize_commit_endpoint(payload: AIOrganizeCommitRequest) -> dict[str, Any]:
        items_dicts = [it.model_dump() for it in payload.items]
        res = database.commit_ai_cleanup_batch(
            items_dicts,
            provider=payload.provider,
            model=payload.model,
            input_tokens=payload.input_tokens,
            output_tokens=payload.output_tokens,
            estimated_cost_usd=payload.estimated_cost_usd,
        )
        if res.get("updated_rows", 0) > 0:
            await asyncio.to_thread(export_master_index_csv, database, cfg.index_csv_path)
        return res

    @fastapi_app.get("/api/ai/organize/batches")
    async def ai_organize_list_batches() -> dict[str, Any]:
        return {"batches": database.list_ai_cleanup_batches(limit=10)}

    @fastapi_app.post("/api/ai/organize/revert")
    async def ai_organize_revert_endpoint(
        payload: AIOrganizeRevertRequest | None = Body(default=None),
    ) -> dict[str, Any]:
        bid = payload.batch_id if payload else None
        try:
            res = database.revert_ai_cleanup_batch(bid)
        except ValueError as exc:
            raise HTTPException(status_code=400, detail=str(exc)) from exc
        if not res:
            raise HTTPException(status_code=404, detail="No AI cleanup batch available to revert.")
        await asyncio.to_thread(export_master_index_csv, database, cfg.index_csv_path)
        return res

    @fastapi_app.delete("/api/telegram/channels/{channel_id}")
    async def delete_tg_channel(channel_id: int) -> dict[str, bool]:
        if not database.delete_telegram_channel(channel_id):
            raise HTTPException(status_code=404, detail="Telegram channel not found.")
        return {"deleted": True}

    # ---------- Job Queue & WebSocket Live Stream ----------

    @fastapi_app.get("/api/worker/concurrency")
    async def get_worker_concurrency() -> dict[str, Any]:
        return worker.get_lane_status()

    @fastapi_app.put("/api/worker/concurrency")
    async def set_worker_concurrency(payload: WorkerConcurrencyUpdate) -> dict[str, Any]:
        return await worker.set_parallel_external_lane(bool(payload.parallel_external_lane))

    @fastapi_app.get("/api/jobs")
    async def list_jobs(limit: int = Query(default=50, ge=1, le=200)) -> dict[str, Any]:
        return {"jobs": worker.list_jobs(limit=limit), "lanes": worker.get_lane_status()}

    @fastapi_app.get("/api/jobs/{job_id}")
    async def get_job_detail(job_id: int) -> dict[str, Any]:
        job = worker.get_job(job_id)
        if not job:
            raise HTTPException(status_code=404, detail="Job not found.")
        return {"job": job}

    @fastapi_app.get("/api/jobs/{job_id}/activity")
    async def get_job_activity(
        job_id: int,
        limit: int = Query(default=20, ge=1, le=50),
    ) -> dict[str, Any]:
        job = worker.get_job(job_id)
        if not job:
            raise HTTPException(status_code=404, detail="Job not found.")
        return await asyncio.to_thread(worker.inspect_job_activity, job_id, limit)

    @fastapi_app.post("/api/jobs")
    async def enqueue_job(payload: JobCreateRequest) -> dict[str, Any]:
        if payload.site_key == "upload" and "bulk_id" in payload.params:
            raise HTTPException(400, "Use the bulk folder endpoint.")
        if payload.mode not in {"standard", "ai"}:
            raise HTTPException(status_code=400, detail="mode must be 'standard' or 'ai'.")
        if payload.destination not in {"telegram", "local"}:
            raise HTTPException(status_code=400, detail="destination must be 'telegram' or 'local'.")
        try:
            job = await worker.enqueue_job(
                site_key=payload.site_key,
                mode=payload.mode,
                destination=payload.destination,
                params=payload.params,
            )
            return {"job": job}
        except ValueError as exc:
            raise HTTPException(status_code=400, detail=str(exc)) from exc
        except KeyError as exc:
            raise HTTPException(status_code=404, detail=str(exc)) from exc

    @fastapi_app.post("/api/jobs/{job_id}/pause")
    async def pause_job(job_id: int) -> dict[str, Any]:
        job = await worker.pause_job(job_id)
        if not job:
            raise HTTPException(status_code=404, detail="Job not found.")
        return {"job": job}

    @fastapi_app.post("/api/jobs/{job_id}/resume")
    async def resume_job(job_id: int) -> dict[str, Any]:
        job = await worker.resume_job(job_id)
        if not job:
            raise HTTPException(status_code=404, detail="Job not found.")
        return {"job": job}

    @fastapi_app.post("/api/jobs/{job_id}/cancel")
    async def cancel_job(job_id: int) -> dict[str, Any]:
        job = await worker.cancel_job(job_id)
        if not job:
            raise HTTPException(status_code=404, detail="Job not found.")
        return {"job": job}

    @fastapi_app.post("/api/jobs/{job_id}/retry")
    async def retry_job_endpoint(
        job_id: int,
        payload: JobRetryRequest | None = Body(default=None),
        reset_checkpoint: bool = Query(default=False),
    ) -> dict[str, Any]:
        eff_reset = bool(reset_checkpoint or (payload and payload.reset_checkpoint))
        try:
            job = await worker.retry_job(job_id, reset_checkpoint=eff_reset)
        except ValueError as exc:
            raise HTTPException(status_code=409, detail=str(exc)) from exc
        if not job:
            raise HTTPException(status_code=404, detail="Job not found.")
        return {"job": job}

    @fastapi_app.get("/api/maintenance/storage")
    async def maintenance_storage_inspector() -> dict[str, Any]:
        return inspect_storage_health(cfg, database)

    @fastapi_app.post("/api/maintenance/cleanup-orphans")
    async def maintenance_cleanup_orphans() -> dict[str, Any]:
        return cleanup_orphan_temp_dirs_detailed(cfg, database)

    @fastapi_app.post("/api/maintenance/backup-db")
    async def maintenance_backup_db() -> dict[str, Any]:
        try:
            return await backup_database_to_telegram(
                cfg,
                database,
                session_mgr,
                upload_lock=get_telegram_upload_lock(),
            )
        except RuntimeError as exc:
            msg = str(exc)
            if "disk space guard" in msg.lower():
                raise HTTPException(status_code=507, detail=msg) from exc
            if "required" in msg.lower() or "not configured" in msg.lower():
                raise HTTPException(status_code=400, detail=msg) from exc
            raise HTTPException(status_code=500, detail=msg) from exc
        except Exception as exc:
            raise HTTPException(
                status_code=503,
                detail=f"Database backup failed: {type(exc).__name__}: {exc}",
            ) from exc

    # ---------- Chunked File Drop & Media Host (Phase 3.5) ----------

    async def _background_transcode_embed(
        short_id: str,
        input_path: Path,
        orig_size: int,
        video_meta: dict[str, Any],
    ) -> None:
        embed_path = cfg.hosted_media_dir / short_id / f"{short_id}_embed.mp4"
        try:
            if get_free_disk_gb(cfg.base_dir) < cfg.disk_guard_min_free_gb:
                database.update_hosted_media(short_id, embed_status="failed")
                return
            ok = await asyncio.to_thread(
                transcode_discord_embed,
                input_path,
                embed_path,
                size_bytes=orig_size,
                meta=video_meta,
            )
            if not ok or not embed_path.exists():
                embed_path.unlink(missing_ok=True)
                database.update_hosted_media(short_id, embed_status="failed")
                return

            # If item was deleted/expired while encoding, clean up preview
            if database.get_hosted_media(short_id) is None:
                embed_path.unlink(missing_ok=True)
                return

            embed_bytes = embed_path.stat().st_size
            used_bytes = database.get_hosted_media_usage_bytes()
            max_bytes = int(cfg.hosted_media_max_gb * (1024 ** 3))
            if (used_bytes + embed_bytes) > max_bytes or get_free_disk_gb(cfg.base_dir) < cfg.disk_guard_min_free_gb:
                embed_path.unlink(missing_ok=True)
                database.update_hosted_media(short_id, embed_status="failed")
                return

            database.update_hosted_media(
                short_id,
                embed_relpath=f"{short_id}/{short_id}_embed.mp4",
                embed_size_bytes=embed_bytes,
                embed_status="ready",
            )
            await worker.broadcast({"type": "hosted_media_updated", "short_id": short_id})
        except asyncio.CancelledError:
            embed_path.with_name(f"{embed_path.stem}.tmp.mp4").unlink(missing_ok=True)
            raise
        except Exception:
            embed_path.unlink(missing_ok=True)
            try:
                database.update_hosted_media(short_id, embed_status="failed")
                await worker.broadcast({"type": "hosted_media_updated", "short_id": short_id})
            except Exception:
                pass

    def _schedule_video_embed_task(
        short_id: str,
        file_path: Path,
        size_bytes: int,
        video_meta: dict[str, Any],
    ) -> None:
        task = asyncio.create_task(
            _background_transcode_embed(short_id, file_path, size_bytes, video_meta),
            name=f"embed_transcode_{short_id}",
        )
        bg_tasks.add(task)
        task.add_done_callback(bg_tasks.discard)

    def _enrich_hosted_item(item: dict[str, Any], request: Request) -> dict[str, Any]:
        base = cfg.public_share_base_url or f"http://127.0.0.1:{cfg.share_port}"
        sid = item["short_id"]
        has_embed = bool(item.get("embed_relpath")) and int(item.get("embed_size_bytes") or 0) > 0
        eff_embed_bytes = int(item["embed_size_bytes"]) if has_embed else int(item["size_bytes"])
        exceeds = (
            not item["is_bundle"]
            and (item.get("mime_type") or "").startswith("video/")
            and eff_embed_bytes > cfg.discord_embed_max_mb * 1024 * 1024
        )
        return {
            **item,
            "is_public": bool(item["is_public"]),
            "is_bundle": bool(item["is_bundle"]),
            "share_url": f"{base}/m/{sid}",
            "public_raw_url": f"{base}/m/{sid}/raw",
            "public_download_url": f"{base}/m/{sid}/download",
            "public_embed_url": f"{base}/m/{sid}/{sid}_embed.mp4" if has_embed else "",
            "dashboard_raw_url": f"/api/hosted/{sid}/raw",
            "dashboard_download_url": f"/api/hosted/{sid}/download",
            "exceeds_discord_embed": exceeds,
        }

    def release_upload(upload_id: str) -> None:
        session = uploads.pop(upload_id, None)
        if session:
            session.claim.close()

    def idle_upload(upload_id: str) -> UploadSession:
        directory = cfg.staging_dir / f"upload_{upload_id}"
        if not (directory / ".manifest.json").is_file():
            raise HTTPException(404, "Upload session not found.")
        session = uploads.get(upload_id)
        if session is None:
            session = uploads[upload_id] = UploadSession(cfg, directory, get_free_disk_gb)
        if session.busy:
            raise HTTPException(409, "Upload still in progress.")
        return session

    async def upload_disk_error(exc: DiskSpaceGuardTriggered) -> HTTPException:
        if exc.free_gb < exc.min_free_gb:
            await worker.pause_for_low_disk(exc)
        return HTTPException(507, f"Disk guard active. {exc}")

    @fastapi_app.post("/api/bulk")
    async def bulk_start(payload: bulk_upload.Selection):
        try:
            with DiskReservation(cfg, get_free_disk_gb) as claim:
                claim.resize(4096 + 8 * len(payload.model_dump_json().encode()))
                doc = await asyncio.to_thread(bulk_upload.create_inventory, cfg, payload)
        except DiskSpaceGuardTriggered as exc:
            raise await upload_disk_error(exc) from exc
        return {"id": doc["id"], "count": len(doc["batches"])}

    @fastapi_app.get("/api/bulk")
    async def bulk_history():
        def history():
            result = []
            for path in sorted((cfg.base_dir / "folder_inventories").glob("*.json"),
                               key=lambda p: p.stat().st_mtime, reverse=True):
                doc = bulk_upload.read_inventory(cfg, path.stem)
                jobs = bulk_upload.jobs_for(database, path.stem)
                result.append({"id": path.stem, "root": doc["root"], "created_at": doc["created_at"],
                               "count": len(doc["batches"]),
                               "completed": sum(j["status"] == "completed" for j in jobs.values())})
            return result
        return await asyncio.to_thread(history)

    @fastapi_app.get("/api/bulk/{key}/inventory")
    async def bulk_inventory(key: str):
        path = bulk_upload.inventory_path(cfg, key)
        if not path.is_file():
            raise HTTPException(404, "Inventory missing.")
        return FileResponse(path, filename=f"folders-{key[:12]}.json", media_type="application/json")

    def clean_bulk_inbox(key: str, index: int, job_id: int) -> None:
        # A process exit after job completion can precede inbox cleanup.
        inbox = cfg.base_dir / "upload_inbox" / f"upload_{bulk_upload.batch_id(key, index)}"
        if not inbox.exists():
            return
        saved = database.get_job(job_id)["params"]
        if (not saved.get("bulk_receipt") or saved.get("cleanup_parent_dir") != str(inbox)
                or saved.get("source_dir") != str(inbox / "files") or inbox.is_symlink()):
            raise HTTPException(409, f"Check retained inbox for job #{job_id}.")
        shutil.rmtree(inbox)

    def check_bulk_predecessor(manifest: dict, *, enqueue: bool = False) -> None:
        # Only a session admitted ahead of its predecessor has this dependency.
        job_id = manifest.get("previous_job_id")
        if not job_id or not manifest.get("bulk_id"):
            return
        job = database.get_job(job_id)
        key, index = manifest["bulk_id"], manifest["bulk_index"] - 1
        if (not job or job["params"].get("bulk_id") != key or job["params"].get("bulk_index") != index):
            raise HTTPException(409, "Previous folder job does not match this batch.")
        if job["status"] == "completed":
            if enqueue:
                clean_bulk_inbox(key, index, job_id)
            return
        if enqueue or not bulk_upload.can_overlap(job):
            raise HTTPException(409, f"Previous job #{job_id} is {job['status']}. Check Live Queue before continuing.")

    async def read_upload_status(session: UploadSession) -> dict[str, Any]:
        session.busy = True
        try:
            check_bulk_predecessor(session.manifest)
            session.reserve()
            return await asyncio.to_thread(session.status)
        finally:
            session.busy = False

    @fastapi_app.post("/api/bulk/{key}/next")
    async def bulk_next(key: str, overlap: bool = False):
        doc = await asyncio.to_thread(bulk_upload.read_inventory, cfg, key)
        jobs = bulk_upload.jobs_for(database, key)
        done = 0
        previous = None
        for index, batch in enumerate(doc["batches"]):
            if index in jobs:
                job = jobs[index]
                if job["status"] == "completed":
                    clean_bulk_inbox(key, index, job["id"])
                    done += batch["bytes"]
                    continue
                waiting = {"index": index, "done": done, "bytes": batch["bytes"], "job": job}
                if (not overlap or index + 1 >= len(doc["batches"]) or index + 1 in jobs
                        or not bulk_upload.can_overlap(job)):
                    return waiting
                # A single extra File Drop session, never a second queued job.
                previous = waiting
                continue

            uid = bulk_upload.batch_id(key, index)
            inbox = cfg.base_dir / "upload_inbox" / f"upload_{uid}"
            # No await between checking the queue and opening the session. A
            # crash between rename and enqueue leaves an intact, owned inbox.
            directory = cfg.staging_dir / f"upload_{uid}"
            if inbox.exists() and not directory.exists():
                directory.parent.mkdir(parents=True, exist_ok=True)
                inbox.rename(directory)
            try:
                if not directory.exists():
                    manifest = bulk_upload.batch_manifest(doc, index)
                    if previous:
                        manifest["previous_job_id"] = previous["job"]["id"]
                    with DiskReservation(cfg, get_free_disk_gb) as claim:
                        claim.resize(manifest["total_bytes"])
                        directory.parent.mkdir(parents=True, exist_ok=True)
                        with tempfile.TemporaryDirectory(dir=directory.parent) as tmp:
                            draft = Path(tmp) / "draft"
                            (draft / "files").mkdir(parents=True)
                            (draft / ".manifest.json").write_text(json.dumps(manifest), encoding="utf-8")
                            draft.rename(directory)
                session = idle_upload(uid)
                if session.manifest.get("bulk_id") != key or session.manifest.get("bulk_index") != index:
                    raise HTTPException(409, "Conflicting upload session.")
                status = await read_upload_status(session)
            except DiskSpaceGuardTriggered as exc:
                # An optional lookahead must not block the job that frees the space.
                if previous and exc.free_gb >= exc.min_free_gb:
                    return {**previous, "wait_for_space": True}
                raise await upload_disk_error(exc) from exc
            return {"index": index, "done": done, "bytes": batch["bytes"], "upload_id": uid,
                    "paths": batch["paths"], "session": status, "previous": previous}
        return {"complete": True, "done": done}

    @fastapi_app.post("/api/uploads/init")
    async def upload_init(payload: UploadInitRequest) -> dict[str, Any]:
        if payload.upload_mode not in {"host", "telegram", "local"}:
            raise HTTPException(status_code=400, detail="upload_mode must be host, telegram, or local.")

        for uid, session in list(uploads.items()):
            if not session.busy and session.claim.expires <= time.monotonic():
                release_upload(uid)

        # Reject an oversized declaration before creating even a session directory.
        try:
            with DiskReservation(cfg, get_free_disk_gb) as preflight:
                preflight.resize(payload.total_bytes)
        except DiskSpaceGuardTriggered as exc:
            raise await upload_disk_error(exc) from exc

        upload_id = secrets.token_hex(8)
        upload_dir = cfg.staging_dir / f"upload_{upload_id}"
        (upload_dir / "files").mkdir(parents=True, exist_ok=True)
        (upload_dir / ".manifest.json").write_text(
            payload.model_dump_json(), encoding="utf-8"
        )
        try:
            idle_upload(upload_id).reserve()
        except DiskSpaceGuardTriggered as exc:
            release_upload(upload_id)
            shutil.rmtree(upload_dir, ignore_errors=True)
            raise await upload_disk_error(exc) from exc
        if payload.upload_mode == "host":
            used_bytes = database.get_hosted_media_usage_bytes() + sum(
                max(u.manifest["total_bytes"], u.received) for u in uploads.values()
                if u.manifest["upload_mode"] == "host"
            )
            max_bytes = int(cfg.hosted_media_max_gb * (1024 ** 3))
            if used_bytes > max_bytes:
                release_upload(upload_id)
                shutil.rmtree(upload_dir, ignore_errors=True)
                raise HTTPException(
                    status_code=400,
                    detail=(
                        f"Hosted Media quota exceeded: {used_bytes / (1024**3):.2f} GB "
                        f"> {cfg.hosted_media_max_gb:g} GB limit."
                    ),
                )

        return {"upload_id": upload_id, "chunk_size_bytes": CHUNK_BYTES}

    @fastapi_app.get("/api/uploads/{upload_id}/status")
    async def upload_status(upload_id: str) -> dict[str, Any]:
        try:
            return await read_upload_status(idle_upload(upload_id))
        except DiskSpaceGuardTriggered as exc:
            raise await upload_disk_error(exc) from exc

    @fastapi_app.put("/api/uploads/{upload_id}/chunk")
    async def upload_chunk(
        upload_id: str,
        request: Request,
        relpath: str = Query(..., min_length=1),
        offset: int = Query(default=0, ge=0),
    ) -> dict[str, Any]:
        session = idle_upload(upload_id)
        try:
            if session.manifest.get("bulk_id"):
                check_bulk_predecessor(session.manifest)
                if relpath not in session.manifest["expected"]:
                    raise HTTPException(400, "File outside current batch.")
                safe_rel = Path(relpath)
            else:
                safe_rel = sanitize_relpath(relpath)
        except ValueError as exc:
            raise HTTPException(400, str(exc)) from exc
        session.busy = True
        try:
            return await session.append(safe_rel, offset, request)
        except DiskSpaceGuardTriggered as exc:
            raise await upload_disk_error(exc) from exc
        finally:
            session.busy = False

    @fastapi_app.post("/api/uploads/{upload_id}/complete")
    async def upload_complete(upload_id: str, request: Request) -> dict[str, Any]:
        upload_dir = cfg.staging_dir / f"upload_{upload_id}"
        manifest_path = upload_dir / ".manifest.json"
        if not manifest_path.exists():
            raise HTTPException(status_code=404, detail="Upload session not found.")

        manifest = json.loads(manifest_path.read_text(encoding="utf-8"))
        idle_upload(upload_id)
        check_bulk_predecessor(manifest, enqueue=True)
        files_dir = upload_dir / "files"
        uploaded_files = sorted(p for p in files_dir.rglob("*") if p.is_file())
        if not uploaded_files:
            raise HTTPException(status_code=400, detail="No uploaded files found.")

        actual_bytes = sum(p.stat().st_size for p in uploaded_files)
        if len(uploaded_files) != manifest["file_count"] or (
            manifest["total_bytes"] and actual_bytes != manifest["total_bytes"]
        ):
            raise HTTPException(status_code=409, detail="File count or byte count differs from upload manifest.")
        bulk_params = {}
        if manifest.get("bulk_id"):
            if {p.relative_to(files_dir).as_posix(): p.stat().st_size for p in uploaded_files} != manifest["expected"]:
                raise HTTPException(409, "Files differ from the selected folder.")
            bulk_params = {k: manifest[k] for k in ("bulk_id", "bulk_index")}
        mode = manifest.get("upload_mode", "host")

        if mode == "host":
            if database.get_hosted_media_usage_bytes() + actual_bytes > int(cfg.hosted_media_max_gb * 1024**3):
                raise HTTPException(400, "Hosted Media quota exceeded.")
            release_upload(upload_id)
            short_id = generate_short_id(8)
            while database.get_hosted_media(short_id) is not None:
                short_id = generate_short_id(8)

            dest_root = cfg.hosted_media_dir / short_id
            dest_root.mkdir(parents=True, exist_ok=True)

            is_bundle = bool(manifest.get("is_folder") or len(uploaded_files) > 1)
            need_transcode = False
            video_meta: dict[str, Any] = {}
            dest_file: Path | None = None
            if not is_bundle:
                src_file = uploaded_files[0]
                dest_file = dest_root / src_file.name
                shutil.move(str(src_file), str(dest_file))
                shutil.rmtree(upload_dir, ignore_errors=True)
                mime_type, width, height = detect_media_info(dest_file)
                if mime_type.startswith("video/"):
                    await asyncio.to_thread(extract_video_thumbnail, dest_file, dest_root / "thumb.jpg")
                    video_meta = await asyncio.to_thread(probe_video_metadata, dest_file)
                    need_transcode = needs_discord_embed_transcode(
                        dest_file,
                        mime_type,
                        actual_bytes,
                        meta=video_meta,
                        discord_embed_max_mb=cfg.discord_embed_max_mb,
                    )
                orig_name = src_file.name
                relpath = f"{short_id}/{src_file.name}"
            else:
                bundle_dir = dest_root / "bundle"
                shutil.move(str(files_dir), str(bundle_dir))
                shutil.rmtree(upload_dir, ignore_errors=True)
                mime_type, width, height = "application/zip", None, None
                first_rel = uploaded_files[0].relative_to(files_dir).parts[0] if uploaded_files else short_id
                orig_name = (manifest.get("bundle_name") or first_rel or f"bundle_{short_id}").strip()
                relpath = f"{short_id}/bundle"

            item = database.create_hosted_media(
                short_id=short_id,
                original_filename=orig_name,
                storage_relpath=relpath,
                is_bundle=is_bundle,
                file_count=len(uploaded_files),
                mime_type=mime_type,
                size_bytes=actual_bytes,
                width=width,
                height=height,
                is_public=bool(manifest.get("is_public", False)),
                expires_at=compute_expiry_iso(manifest.get("expiry_choice")),
                embed_status="pending" if need_transcode else "",
            )
            if need_transcode and dest_file is not None:
                _schedule_video_embed_task(short_id, dest_file, actual_bytes, video_meta)
            await worker.broadcast({"type": "hosted_media_updated", "short_id": short_id})
            return {"mode": "host", "item": _enrich_hosted_item(item, request)}

        # mode == 'telegram' or 'local' -> queue job via JobQueueManager + UploadProvider
        folder_name = (
            manifest.get("bundle_name")
            or (uploaded_files[0].stem if len(uploaded_files) == 1 else f"upload_{upload_id}")
        )
        inbox = cfg.base_dir / "upload_inbox" / upload_dir.name
        inbox.parent.mkdir(mode=0o700, exist_ok=True)
        upload_dir.rename(inbox)
        try:
            job = await worker.enqueue_job(
                site_key="upload",
                mode="standard",
                destination=mode,
                params={
                    **bulk_params,
                    "source_dir": str(inbox / "files"),
                    "cleanup_parent_dir": str(inbox),
                    "move_source": True,
                    "folder_name": folder_name,
                    "original_filename": folder_name,
                    "creator_name": manifest.get("creator_name") or "",
                    "all_tags": manifest.get("all_tags") or "",
                    "caption": manifest.get("caption") or "",
                },
            )
        except Exception:
            if bulk_params and bulk_params["bulk_index"] in bulk_upload.jobs_for(database, bulk_params["bulk_id"]):
                release_upload(upload_id)
            else:
                inbox.rename(upload_dir)
            raise
        release_upload(upload_id)
        return {"mode": mode, "job": job}

    @fastapi_app.delete("/api/uploads/{upload_id}")
    async def upload_cancel(upload_id: str) -> dict[str, bool]:
        upload_dir = cfg.staging_dir / f"upload_{upload_id}"
        if (upload_dir / ".manifest.json").is_file():
            idle_upload(upload_id)
            release_upload(upload_id)
            shutil.rmtree(upload_dir, ignore_errors=True)
            return {"cancelled": True}
        return {"cancelled": False}

    @fastapi_app.get("/api/hosted")
    async def list_hosted(request: Request, q: str = Query(default="")) -> dict[str, Any]:
        items = [_enrich_hosted_item(i, request) for i in database.list_hosted_media(query=q)]
        usage_bytes = database.get_hosted_media_usage_bytes()
        return {
            "items": items,
            "usage_bytes": usage_bytes,
            "max_bytes": int(cfg.hosted_media_max_gb * (1024 ** 3)),
            "max_gb": cfg.hosted_media_max_gb,
            "discord_embed_max_mb": cfg.discord_embed_max_mb,
            "public_share_base_url": cfg.public_share_base_url,
            "share_port": cfg.share_port,
        }

    @fastapi_app.get("/api/hosted/{short_id}/raw")
    async def dashboard_hosted_raw(short_id: str, request: Request) -> StreamingResponse:
        item = database.get_hosted_media(short_id)
        if not item:
            raise HTTPException(status_code=404, detail="Hosted item not found.")
        return build_media_response(item, resolve_hosted_path(cfg, item), request, as_attachment=False)

    @fastapi_app.get("/api/hosted/{short_id}/download")
    async def dashboard_hosted_download(short_id: str, request: Request) -> StreamingResponse:
        item = database.get_hosted_media(short_id)
        if not item:
            raise HTTPException(status_code=404, detail="Hosted item not found.")
        return build_media_response(item, resolve_hosted_path(cfg, item), request, as_attachment=True)

    @fastapi_app.patch("/api/hosted/{short_id}")
    async def patch_hosted(short_id: str, payload: HostedPatchRequest, request: Request) -> dict[str, Any]:
        kwargs: dict[str, Any] = {}
        if payload.is_public is not None:
            kwargs["is_public"] = payload.is_public
        if payload.expiry_choice is not None:
            kwargs["expires_at"] = compute_expiry_iso(payload.expiry_choice)
        updated = database.update_hosted_media(short_id, **kwargs)
        if not updated:
            raise HTTPException(status_code=404, detail="Hosted item not found.")
        await worker.broadcast({"type": "hosted_media_updated", "short_id": short_id})
        return {"item": _enrich_hosted_item(updated, request)}

    @fastapi_app.post("/api/hosted/{short_id}/archive")
    async def archive_hosted(short_id: str, payload: HostedArchiveRequest) -> dict[str, Any]:
        if payload.destination not in {"telegram", "local"}:
            raise HTTPException(status_code=400, detail="destination must be telegram or local.")
        item = database.get_hosted_media(short_id)
        if not item:
            raise HTTPException(status_code=404, detail="Hosted item not found.")
        target_path = resolve_hosted_path(cfg, item)
        if not target_path.exists():
            raise HTTPException(status_code=404, detail="Hosted file missing from disk.")

        job = await worker.enqueue_job(
            site_key="upload",
            mode="standard",
            destination=payload.destination,
            params={
                "source_dir": str(target_path),
                "move_source": False,
                "folder_name": Path(item["original_filename"]).stem if not item["is_bundle"] else item["original_filename"],
                "original_filename": item["original_filename"],
                "creator_name": payload.creator_name,
                "all_tags": payload.all_tags,
                "caption": payload.caption or item["original_filename"],
                "hosted_short_id": short_id,
                "delete_local_after": payload.delete_local_after,
            },
        )
        return {"job": job}

    @fastapi_app.delete("/api/hosted/{short_id}")
    async def remove_hosted(short_id: str) -> dict[str, bool]:
        if not delete_hosted_item_and_files(cfg, database, short_id):
            raise HTTPException(status_code=404, detail="Hosted item not found.")
        await worker.broadcast({"type": "hosted_media_updated", "short_id": short_id, "deleted": True})
        return {"deleted": True}

    @fastapi_app.post("/api/hosted/purge-expired")
    async def purge_expired_hosted() -> dict[str, int]:
        count = purge_expired_hosted_media(cfg, database)
        if count > 0:
            await worker.broadcast({"type": "hosted_media_purged", "count": count})
        return {"purged": count}

    # ---------- AI Scraper Engine, Settings & Domain Recipes (Phase 4) ----------

    @fastapi_app.get("/api/ai/settings")
    async def get_ai_settings_endpoint() -> dict[str, Any]:
        return get_masked_ai_settings(cfg, database)

    @fastapi_app.put("/api/ai/settings")
    async def update_ai_settings_endpoint(payload: AISettingsUpdate) -> dict[str, Any]:
        existing = database.get_ai_settings()
        merged_keys = dict(existing.get("api_keys") or {})
        for k, v in payload.api_keys.items():
            cleaned = (v or "").strip()
            if cleaned and cleaned != "••••••••":
                merged_keys[k] = cleaned

        merged_models = dict(existing.get("models") or {})
        for k, v in payload.models.items():
            if (v or "").strip():
                merged_models[k] = v.strip()

        database.save_ai_settings(
            {
                "provider": payload.provider.strip().lower(),
                "models": merged_models,
                "api_keys": merged_keys,
                "ollama_base_url": payload.ollama_base_url.strip().rstrip("/"),
                "vision_enabled": payload.vision_enabled,
            }
        )
        return get_masked_ai_settings(cfg, database)

    @fastapi_app.post("/api/ai/test")
    async def test_ai_connection_endpoint(
        payload: AITestRequest | None = Body(default=None),
    ) -> dict[str, Any]:
        has_override = payload is not None and any(
            v is not None
            for v in (
                payload.provider,
                payload.model,
                payload.api_key,
                payload.ollama_base_url,
                payload.vision_enabled,
            )
        )
        if not has_override:
            client = ai_client or MultiProviderAIClient(resolve_ai_config(cfg, database))
            return await client.test_connection()

        assert payload is not None
        raw_provider = (payload.provider or "").strip().lower()
        if raw_provider and raw_provider not in SUPPORTED_AI_PROVIDERS:
            raise HTTPException(
                status_code=400, detail=f"Unsupported AI provider: {raw_provider}"
            )

        api_key_override = None
        if payload.api_key is not None:
            stripped_key = payload.api_key.strip()
            if stripped_key and stripped_key != "••••••••":
                api_key_override = stripped_key

        override_cfg = resolve_ai_config(
            cfg,
            database,
            provider_override=raw_provider or None,
            model_override=(payload.model or "").strip() or None,
            api_key_override=api_key_override,
            ollama_base_url_override=(payload.ollama_base_url or "").strip().rstrip("/") or None,
            vision_override=payload.vision_enabled,
        )
        client = ai_client or MultiProviderAIClient(override_cfg)
        if ai_client is not None and hasattr(ai_client, "test_connection_with_config"):
            return await ai_client.test_connection_with_config(override_cfg)
        if ai_client is None:
            return await client.test_connection()
        # Fallback when an injected mock ai_client only implements test_connection()
        return await MultiProviderAIClient(override_cfg).test_connection()

    @fastapi_app.post("/api/ai/analyze")
    async def ai_analyze_endpoint(payload: AIAnalyzeRequest) -> dict[str, Any]:
        urls = parse_lines(payload.urls)
        if not urls:
            raise HTTPException(status_code=400, detail="Provide at least one target URL.")
        engine = AIScraperEngine(cfg, database, ai_client=ai_client)
        results = []
        for url in urls:
            if payload.site_key in {"auto", "mega"} and is_mega_url(url):
                try:
                    info = parse_mega_url(url)
                except ValueError as exc:
                    raise HTTPException(status_code=400, detail=str(exc)) from exc
                results.append(
                    AIScrapeResult(
                        url=info.normalized_url,
                        normalized_url=info.normalized_url,
                        domain="mega.nz",
                        set_title=f"MEGA {info.kind} ({info.node_id})",
                        tags=["#mega"],
                        media_items=[],
                        direct_provider="mega",
                        fetch_method="mega_provider",
                    ).model_dump()
                )
                continue
            try:
                res = await engine.analyze_url(
                    url,
                    prompt=payload.prompt,
                    site_key=payload.site_key,
                    fetch_strategy=payload.fetch_strategy,
                    force_ai=payload.force_ai,
                    crawl_mode=payload.crawl_mode,
                    max_steps=payload.max_steps,
                )
                results.append(res.model_dump())
            except Exception as exc:
                raise HTTPException(
                    status_code=400,
                    detail=f"AI analysis failed for {url}: {type(exc).__name__}: {exc}",
                ) from exc
        return {"results": results}

    @fastapi_app.post("/api/ai/download")
    async def ai_download_endpoint(payload: AIDownloadRequest, request: Request) -> dict[str, Any]:
        if payload.destination not in {"telegram", "local", "host"}:
            raise HTTPException(status_code=400, detail="destination must be telegram, local, or host.")

        if payload.destination == "host":
            free_gb = get_free_disk_gb(cfg.base_dir)
            if free_gb < cfg.disk_guard_min_free_gb:
                raise HTTPException(status_code=507, detail="Disk space guard active (<15 GB free).")

            _, creds = resolve_creds_for_url(database, payload.source_url, explicit_site_key=payload.site_key)
            short_id = generate_short_id(8)
            dest_root = cfg.hosted_media_dir / short_id
            bundle_dir = dest_root / "bundle"
            logs: list[str] = []

            async def _log(m: str) -> None:
                logs.append(m)

            try:
                count = await download_ai_scraped_media(
                    settings=cfg,
                    urls=payload.selected_urls,
                    dest_dir=bundle_dir,
                    creds=creds,
                    log_cb=_log,
                    referer=payload.referer or payload.source_url,
                    user_agent=payload.user_agent,
                )
            except DiskSpaceGuardTriggered as exc:
                shutil.rmtree(dest_root, ignore_errors=True)
                raise await upload_disk_error(exc) from exc
            files = [p for p in bundle_dir.rglob("*") if p.is_file()]
            if not files:
                shutil.rmtree(dest_root, ignore_errors=True)
                raise HTTPException(status_code=400, detail="No media files could be downloaded.")

            total_bytes = sum(p.stat().st_size for p in files)
            if len(files) == 1:
                only = files[0]
                single_dest = dest_root / only.name
                shutil.move(str(only), str(single_dest))
                shutil.rmtree(bundle_dir, ignore_errors=True)
                mime, w, h = detect_media_info(single_dest)
                need_transcode = False
                video_meta: dict[str, Any] = {}
                if mime.startswith("video/"):
                    await asyncio.to_thread(extract_video_thumbnail, single_dest, dest_root / "thumb.jpg")
                    video_meta = await asyncio.to_thread(probe_video_metadata, single_dest)
                    need_transcode = needs_discord_embed_transcode(
                        single_dest,
                        mime,
                        total_bytes,
                        meta=video_meta,
                        discord_embed_max_mb=cfg.discord_embed_max_mb,
                    )
                item = database.create_hosted_media(
                    short_id=short_id,
                    original_filename=only.name,
                    storage_relpath=f"{short_id}/{only.name}",
                    is_bundle=False,
                    file_count=1,
                    mime_type=mime,
                    size_bytes=total_bytes,
                    width=w,
                    height=h,
                    is_public=payload.is_public,
                    expires_at=compute_expiry_iso(payload.expiry_choice),
                    embed_status="pending" if need_transcode else "",
                )
                if need_transcode:
                    _schedule_video_embed_task(short_id, single_dest, total_bytes, video_meta)
            else:
                item = database.create_hosted_media(
                    short_id=short_id,
                    original_filename=payload.set_title or f"ai_{short_id}",
                    storage_relpath=f"{short_id}/bundle",
                    is_bundle=True,
                    file_count=len(files),
                    mime_type="application/zip",
                    size_bytes=total_bytes,
                    is_public=payload.is_public,
                    expires_at=compute_expiry_iso(payload.expiry_choice),
                )
            await worker.broadcast({"type": "hosted_media_updated", "short_id": short_id})
            return {"mode": "host", "item": _enrich_hosted_item(item, request)}

        target_site = payload.site_key if payload.site_key and payload.site_key != "auto" else "ai_importer"
        job = await worker.enqueue_job(
            site_key=target_site,
            mode="ai",
            destination=payload.destination,
            params={
                "direct_media_urls": payload.selected_urls,
                "source_url": payload.source_url,
                "referer": payload.referer or payload.source_url,
                "user_agent": payload.user_agent,
                "creator_name": payload.creator_name,
                "all_tags": payload.all_tags,
                "set_title": payload.set_title,
            },
        )
        return {"mode": payload.destination, "job": job}

    @fastapi_app.get("/api/ai/recipes")
    async def list_ai_recipes() -> dict[str, Any]:
        return {"recipes": database.list_domain_recipes()}

    @fastapi_app.post("/api/ai/recipes")
    async def save_ai_recipe(payload: DomainRecipeSave) -> dict[str, Any]:
        media_sel = str((payload.recipe or {}).get("media_selector") or "").strip()
        if payload.item_count is not None and payload.item_count <= 0:
            raise HTTPException(
                status_code=400,
                detail="Cannot save a domain recipe with 0 matched media items.",
            )
        if not media_sel:
            raise HTTPException(
                status_code=400,
                detail="Domain recipe must include a non-empty media_selector.",
            )
        saved = database.save_domain_recipe(payload.domain, payload.recipe)
        return {"recipe": saved}

    @fastapi_app.delete("/api/ai/recipes/{domain}")
    async def delete_ai_recipe(domain: str) -> dict[str, bool]:
        if not database.delete_domain_recipe(domain):
            raise HTTPException(status_code=404, detail="Domain recipe not found.")
        return {"deleted": True}

    @fastapi_app.websocket("/ws/jobs")
    async def ws_jobs(websocket: WebSocket) -> None:
        if auth_enabled:
            token = websocket.cookies.get(SESSION_COOKIE_NAME, "")
            if not verify_session_token(
                token,
                expected_username=cfg.dashboard_user,
                secret=cfg.session_secret,
            ):
                await websocket.close(code=4401)
                return
        await websocket.accept()
        sub_q = worker.subscribe()
        sampler: NetworkTrafficSampler = getattr(
            fastapi_app.state, "telemetry_sampler", telemetry_sampler
        )
        try:
            init_snap = sampler.snapshot()
            await websocket.send_json(
                {
                    "type": "init",
                    "jobs": worker.list_jobs(limit=50),
                    "disk": get_disk_status(cfg.base_dir, cfg.disk_guard_min_free_gb),
                    "stats": database.stats(),
                    "concurrency": worker.get_lane_status(),
                    "telemetry": init_snap,
                    "jobs_live": worker.get_all_live_states(),
                }
            )
            last_telem_push = time.monotonic()
            last_hb_push = last_telem_push

            def _next_tick_interval(snap_latest: dict[str, Any]) -> float:
                has_active = bool(getattr(worker, "_active_tasks", None))
                has_traffic = (
                    float(snap_latest.get("rx_mb_s") or 0.0) >= 0.02
                    or float(snap_latest.get("tx_mb_s") or 0.0) >= 0.02
                )
                return 1.0 if (has_active or has_traffic) else 2.0

            async def _send_telemetry_tick() -> None:
                nonlocal last_telem_push
                cur_snap = sampler.snapshot()
                last_telem_push = time.monotonic()
                await websocket.send_json(
                    {
                        "type": "telemetry",
                        "latest": cur_snap["latest"],
                        "iface": cur_snap["iface"],
                        "jobs_live": worker.get_all_live_states(),
                    }
                )

            while True:
                cur_latest = sampler.snapshot()["latest"]
                tick_interval = _next_tick_interval(cur_latest)
                wait_for = max(0.05, tick_interval - (time.monotonic() - last_telem_push))
                try:
                    event = await asyncio.wait_for(sub_q.get(), timeout=wait_for)
                    await websocket.send_json(event)
                    if (time.monotonic() - last_telem_push) >= tick_interval:
                        await _send_telemetry_tick()
                except asyncio.TimeoutError:
                    await _send_telemetry_tick()
                    now_hb = time.monotonic()
                    if (now_hb - last_hb_push) >= 15.0:
                        last_hb_push = now_hb
                        await websocket.send_json(
                            {
                                "type": "heartbeat",
                                "disk": get_disk_status(cfg.base_dir, cfg.disk_guard_min_free_gb),
                            }
                        )
        except WebSocketDisconnect:
            pass
        finally:
            worker.unsubscribe(sub_q)

    return fastapi_app


def get_default_app() -> FastAPI:
    return create_app()


@cache
def __getattr__(name: str) -> FastAPI:
    """Keep the app.server:app entry point without opening SQLite on import."""
    if name == "app":
        return get_default_app()
    raise AttributeError(name)


def main() -> None:
    cfg = load_settings()
    if not all((cfg.dashboard_user, cfg.dashboard_password_hash, cfg.session_secret, cfg.app_encryption_key)):
        raise SystemExit("Run python -m app.setup to configure dashboard credentials and encryption.")
    uvicorn.run(
        "app.server:app",
        host=cfg.host,
        port=cfg.port,
        reload=False,
        log_level="info",
    )


if __name__ == "__main__":
    main()
