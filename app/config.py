"""Centralized configuration loaded from .env."""

from __future__ import annotations

import os
import shutil
from dataclasses import dataclass
from pathlib import Path

from dotenv import load_dotenv

BASE_DIR = Path(__file__).resolve().parent.parent


def _parse_bool(val: str | None, default: bool = False) -> bool:
    if val is None or val == "":
        return default
    return val.strip().lower() in {"1", "true", "yes", "on"}


def _parse_int(val: str | None, default: int) -> int:
    if val is None or val.strip() == "":
        return default
    return int(val.strip())


def _parse_float(val: str | None, default: float) -> float:
    if val is None or val.strip() == "":
        return default
    return float(val.strip())


@dataclass(frozen=True)
class Settings:
    """Application settings loaded from environment variables / .env."""

    base_dir: Path
    db_path: Path
    session_path: Path
    staging_dir: Path
    archive_dir: Path
    hosted_media_dir: Path
    index_csv_path: Path
    progress_json_path: Path
    parent_cache_json_path: Path

    api_id: int
    api_hash: str
    source_channel: int
    backup_channel: int
    catalog_channel: int

    zip_password: str
    app_encryption_key: str
    discord_webhook_url: str

    disk_guard_min_free_gb: float
    max_bundle_mb: int
    max_batch_mb: int
    split_volume_mb: int
    wave_target_mb: int
    wave_max_files: int
    bundle_window_sec: int
    max_bundle_msgs: int
    concurrent_downloads: int
    stall_timeout_sec: int
    caption_at_end: bool
    fetch_channel_comments: bool

    host: str
    port: int
    share_host: str
    share_port: int
    public_share_base_url: str
    archive_volume_size_mb: int | None = None
    hosted_media_max_gb: float = 15.0
    discord_embed_max_mb: float = 80.0
    thumbnails_dir: Path = BASE_DIR / "thumbnails"
    thumb_max_side: int = 320
    thumb_webp_quality: int = 70
    dashboard_user: str = ""
    dashboard_password_hash: str = ""
    session_secret: str = ""
    ai_provider: str = "gemini"
    gemini_api_key: str = ""
    gemini_model: str = "gemini-3.5-flash-lite"
    anthropic_api_key: str = ""
    anthropic_model: str = "claude-3-5-sonnet-latest"
    openai_api_key: str = ""
    openai_model: str = "gpt-4o-mini"
    openrouter_api_key: str = ""
    openrouter_model: str = "google/gemini-2.5-flash"
    ollama_base_url: str = "http://127.0.0.1:11434"
    ollama_model: str = "qwen2.5:7b"
    reading_auto_covers: bool = True
    ai_vision_enabled: bool = False
    playwright_chromium_path: str = ""
    megatools_path: str = ""
    mega_email: str = ""
    mega_password: str = ""
    mega_proxy: str = ""
    mega_quota_retry_minutes: int = 30
    mega_quota_max_wait_hours: int = 24
    mega_max_thumbs_per_set: int = 100
    mega_skip_mac_mismatch: bool = True
    mega_mac_mismatch_retries: int = 1
    mediafire_proxy_url: str = ""
    mediafire_proxy_html_only: bool = False
    mirror_backup_enabled: bool = False
    mirror_backup_channel: str = ""
    tg_fast_download_connections: int = 4
    tg_fast_download_min_mb: float = 5.0
    tg_fast_upload_connections: int = 4
    tg_fast_upload_min_mb: float = 10.0
    parallel_external_lane: bool = True

    @property
    def effective_volume_size_mb(self) -> int:
        """Return 7-Zip split volume size in MB (clamped 100..1900)."""
        raw = self.archive_volume_size_mb if self.archive_volume_size_mb is not None else self.split_volume_mb
        return max(100, min(1900, int(raw or 1000)))


def load_settings(env_path: Path | None = None) -> Settings:
    """Load settings from `.env` and current environment variables."""
    target_env = env_path or (BASE_DIR / ".env")
    if target_env.exists():
        load_dotenv(target_env, override=False)

    data_dir = Path(os.getenv("DATA_DIR") or BASE_DIR).expanduser().resolve()
    data_dir.mkdir(mode=0o700, parents=True, exist_ok=True)
    db_path = Path(os.getenv("DB_PATH") or (data_dir / "archiver.db"))
    session_path = Path(os.getenv("SESSION_PATH") or (data_dir / "archiver_session"))
    hosted_dir = Path(os.getenv("HOSTED_MEDIA_DIR") or (data_dir / "temp_hosted_media"))
    thumbs_dir = Path(os.getenv("THUMBNAILS_DIR") or (data_dir / "thumbnails"))
    megatools_bin = (os.getenv("MEGATOOLS_PATH") or "").strip()
    if not megatools_bin:
        megatools_bin = shutil.which("megatools") or (
            "/usr/local/bin/megatools" if Path("/usr/local/bin/megatools").exists() else ""
        )

    return Settings(
        base_dir=data_dir,
        db_path=db_path,
        session_path=session_path,
        staging_dir=data_dir / "temp_staging",
        archive_dir=data_dir / "temp_archives",
        hosted_media_dir=hosted_dir,
        thumbnails_dir=thumbs_dir,
        index_csv_path=data_dir / "master_index.csv",
        progress_json_path=data_dir / "progress.json",
        parent_cache_json_path=data_dir / "parent_cache.json",
        api_id=_parse_int(os.getenv("API_ID"), 0),
        api_hash=(os.getenv("API_HASH") or "").strip(),
        source_channel=_parse_int(os.getenv("SOURCE_CHANNEL"), 0),
        backup_channel=_parse_int(os.getenv("BACKUP_CHANNEL"), 0),
        catalog_channel=_parse_int(os.getenv("CATALOG_CHANNEL"), 0),
        zip_password=os.getenv("ZIP_PASSWORD") or "",
        app_encryption_key=os.getenv("APP_ENCRYPTION_KEY") or "",
        discord_webhook_url=(os.getenv("DISCORD_WEBHOOK_URL") or "").strip(),
        disk_guard_min_free_gb=_parse_float(os.getenv("DISK_GUARD_MIN_FREE_GB"), 15.0),
        max_bundle_mb=_parse_int(os.getenv("MAX_BUNDLE_MB"), 11000),
        max_batch_mb=_parse_int(os.getenv("MAX_BATCH_MB"), 1750),
        split_volume_mb=_parse_int(os.getenv("SPLIT_VOLUME_MB"), 1000),
        archive_volume_size_mb=max(
            100,
            min(
                1900,
                _parse_int(
                    os.getenv("ARCHIVE_VOLUME_SIZE_MB") or os.getenv("SPLIT_VOLUME_MB"),
                    1000,
                ),
            ),
        ),
        wave_target_mb=_parse_int(os.getenv("WAVE_TARGET_MB"), 250),
        wave_max_files=_parse_int(os.getenv("WAVE_MAX_FILES"), 120),
        bundle_window_sec=_parse_int(os.getenv("BUNDLE_WINDOW_SEC"), 120),
        max_bundle_msgs=_parse_int(os.getenv("MAX_BUNDLE_MSGS"), 120),
        concurrent_downloads=_parse_int(os.getenv("CONCURRENT_DOWNLOADS"), 4),
        stall_timeout_sec=_parse_int(os.getenv("STALL_TIMEOUT_SEC"), 60),
        tg_fast_download_connections=max(1, min(8, _parse_int(os.getenv("TG_FAST_DOWNLOAD_CONNECTIONS"), 4))),
        tg_fast_download_min_mb=max(0.5, _parse_float(os.getenv("TG_FAST_DOWNLOAD_MIN_MB"), 5.0)),
        tg_fast_upload_connections=max(1, min(8, _parse_int(os.getenv("TG_FAST_UPLOAD_CONNECTIONS"), 4))),
        tg_fast_upload_min_mb=max(10.0, _parse_float(os.getenv("TG_FAST_UPLOAD_MIN_MB"), 10.0)),
        parallel_external_lane=_parse_bool(os.getenv("PARALLEL_EXTERNAL_LANE"), True),
        caption_at_end=_parse_bool(os.getenv("CAPTION_AT_END"), True),
        fetch_channel_comments=_parse_bool(os.getenv("FETCH_CHANNEL_COMMENTS"), True),
        host=(os.getenv("HOST") or "127.0.0.1").strip(),
        port=_parse_int(os.getenv("PORT"), 8000),
        share_host=(os.getenv("SHARE_HOST") or "127.0.0.1").strip(),
        share_port=_parse_int(os.getenv("SHARE_PORT"), 8001),
        public_share_base_url=(os.getenv("PUBLIC_URL") or os.getenv("PUBLIC_SHARE_BASE_URL") or "").strip().rstrip("/"),
        hosted_media_max_gb=_parse_float(os.getenv("HOSTED_MEDIA_MAX_GB"), 15.0),
        discord_embed_max_mb=_parse_float(os.getenv("DISCORD_EMBED_MAX_MB"), 80.0),
        thumb_max_side=max(64, _parse_int(os.getenv("THUMB_MAX_SIDE"), 320)),
        thumb_webp_quality=max(1, min(100, _parse_int(os.getenv("THUMB_WEBP_QUALITY"), 70))),
        dashboard_user=(os.getenv("DASHBOARD_USER") or "").strip(),
        dashboard_password_hash=(os.getenv("DASHBOARD_PASSWORD_HASH") or "").strip(),
        session_secret=(os.getenv("SESSION_SECRET") or "").strip(),
        ai_provider=(os.getenv("AI_PROVIDER") or "gemini").strip().lower(),
        gemini_api_key=(os.getenv("GEMINI_API_KEY") or "").strip(),
        gemini_model=(os.getenv("GEMINI_MODEL") or "gemini-3.5-flash-lite").strip(),
        anthropic_api_key=(os.getenv("ANTHROPIC_API_KEY") or "").strip(),
        anthropic_model=(os.getenv("ANTHROPIC_MODEL") or "claude-3-5-sonnet-latest").strip(),
        openai_api_key=(os.getenv("OPENAI_API_KEY") or "").strip(),
        openai_model=(os.getenv("OPENAI_MODEL") or "gpt-4o-mini").strip(),
        openrouter_api_key=(os.getenv("OPENROUTER_API_KEY") or "").strip(),
        openrouter_model=(os.getenv("OPENROUTER_MODEL") or "google/gemini-2.5-flash").strip(),
        ollama_base_url=(os.getenv("OLLAMA_BASE_URL") or "http://127.0.0.1:11434").strip().rstrip("/"),
        ollama_model=(os.getenv("OLLAMA_MODEL") or "qwen2.5:7b").strip(),
        reading_auto_covers=_parse_bool(os.getenv("READING_AUTO_COVERS"), True),
        ai_vision_enabled=_parse_bool(os.getenv("AI_VISION_ENABLED"), False),
        playwright_chromium_path=(os.getenv("PLAYWRIGHT_CHROMIUM_PATH") or "").strip(),
        megatools_path=megatools_bin,
        mega_email=(os.getenv("MEGA_EMAIL") or "").strip(),
        mega_password=os.getenv("MEGA_PASSWORD") or "",
        mega_proxy=(os.getenv("MEGA_PROXY") or "").strip(),
        mega_quota_retry_minutes=max(5, min(360, _parse_int(os.getenv("MEGA_QUOTA_RETRY_MINUTES"), 30))),
        mega_quota_max_wait_hours=max(1, min(72, _parse_int(os.getenv("MEGA_QUOTA_MAX_WAIT_HOURS"), 24))),
        mega_max_thumbs_per_set=max(0, min(5000, _parse_int(os.getenv("MEGA_MAX_THUMBS_PER_SET"), 100))),
        mega_skip_mac_mismatch=_parse_bool(os.getenv("MEGA_SKIP_MAC_MISMATCH"), True),
        mega_mac_mismatch_retries=max(0, min(3, _parse_int(os.getenv("MEGA_MAC_MISMATCH_RETRIES"), 1))),
        mediafire_proxy_url=(os.getenv("MEDIAFIRE_PROXY_URL") or "").strip(),
        mediafire_proxy_html_only=_parse_bool(os.getenv("MEDIAFIRE_PROXY_HTML_ONLY"), False),
        mirror_backup_enabled=_parse_bool(os.getenv("MIRROR_BACKUP_ENABLED"), False),
        mirror_backup_channel=(os.getenv("MIRROR_BACKUP_CHANNEL_ID") or "").strip(),
    )
