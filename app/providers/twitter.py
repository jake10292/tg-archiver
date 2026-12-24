"""Twitter / X provider: Netscape cookies.txt primary auth, orig images & videos via gallery-dl/yt-dlp."""

from __future__ import annotations

import asyncio
from datetime import datetime, timezone
from typing import Any

from app.archiver_core import StagedBundle, ensure_bundle_info_txt, reserve_bundle_dir
from app.providers.base import (
    AuthSchema,
    BaseSiteProvider,
    FieldSchema,
    JobContext,
    ProviderSchema,
    parse_lines,
    sanitize_folder_name,
)
from app.providers.cli_runner import run_gallery_dl, run_yt_dlp


def normalize_twitter_target(target: str) -> str:
    t = target.strip()
    if t.startswith("http://") or t.startswith("https://"):
        return t
    handle = t.lstrip("@")
    return f"https://x.com/{handle}/media"


class TwitterProvider(BaseSiteProvider):
    """Built-in Twitter / X downloader with Netscape cookies.txt as primary authentication."""

    def get_schema(self) -> ProviderSchema:
        return ProviderSchema(
            site_key="twitter",
            display_name="Twitter / X",
            icon="𝕏",
            description="Download original-quality photos, videos, and GIFs from X/Twitter accounts or post links.",
            provider_type="builtin",
            base_url="https://x.com",
            auth=AuthSchema(
                supports_cookies=True,
                cookies_primary=True,
                cookies_help="Required for X/Twitter: paste or upload cookies exported from your logged-in browser (needs auth_token and ct0).",
                required_cookie_names=["auth_token", "ct0"],
                login_fields=[
                    FieldSchema(key="user_agent", label="Custom User-Agent (Optional)", type="text", help="Optional browser name matching the browser you copied cookies from."),
                    FieldSchema(key="username", label="Account Handle / Email (Optional backup)", type="text", help="Optional backup account name saved encrypted on your server."),
                    FieldSchema(key="password", label="Account Password (Optional backup)", type="password", help="Saved encrypted on your server."),
                ],
                supports_test_login=True,
            ),
            params=[
                FieldSchema(
                    key="targets",
                    label="Handles (@user) or Tweet / Media URLs (one per line)",
                    type="textarea",
                    required=True,
                    placeholder="@creator_handle\nhttps://x.com/user/status/1234567890",
                    help="Type @handles to grab someone's media tab, or paste links to individual posts.",
                ),
                FieldSchema(
                    key="media_filter",
                    label="Media Filter",
                    type="select",
                    default="all",
                    help="Pick whether to save all media, photos only, or videos only (always full original quality).",
                    options=[
                        {"value": "all", "label": "All Media (orig photos + videos + GIFs)"},
                        {"value": "images_orig", "label": "Photos Only (orig quality)"},
                        {"value": "videos_gifs", "label": "Videos & GIFs Only"},
                    ],
                ),
                FieldSchema(key="creator_override", label="Creator Tag Override (Optional)", type="text", help="Optional #name to save in your Archive Browser so it's easy to find later."),
                FieldSchema(key="include_retweets", label="Include Retweets", type="boolean", default=False, advanced=True, help="Also save photos and videos the person reposted."),
                FieldSchema(key="include_replies", label="Include Replies", type="boolean", default=False, advanced=True, help="Also check replies instead of just main posts."),
                FieldSchema(key="date_from", label="Date Cutoff (From)", type="date", default="", advanced=True, help="Skip anything posted older than this date."),
                FieldSchema(key="incremental_checkpoint", label="Remember Already-Downloaded Posts", type="boolean", default=True, advanced=True, help="Skips posts you already downloaded before so repeat runs only grab new ones."),
                FieldSchema(key="max_items", label="Max Items per Target", type="number", default=100, advanced=True, help="Stop after grabbing this many posts per account in one run."),
                FieldSchema(key="request_delay_sec", label="Request Delay (seconds)", type="number", default=2.5, advanced=True, help="Seconds to wait between requests so X doesn't temporarily block your account."),
                FieldSchema(key="rate_limit_backoff_sec", label="Cooldown After Slow-Down Warning (seconds)", type="number", default=60, advanced=True, help="How long to pause before retrying if X asks us to slow down."),
            ],
            supports_ai_mode=True,
            default_destination="telegram",
        )

    async def run_job(
        self,
        ctx: JobContext,
        params: dict[str, Any],
        creds: dict[str, Any] | None,
    ) -> list[StagedBundle]:
        targets = parse_lines(params.get("targets"))
        if not targets:
            raise ValueError("Twitter/X requires at least one @handle or tweet URL.")

        auth_check = self.validate_auth(creds)
        cookies_raw = (creds or {}).get("cookies_raw") or ""
        if not auth_check["valid"]:
            await ctx.log(
                f"[Twitter/X Warning] Primary cookies check: {auth_check['summary']}. Proceeding carefully."
            )

        media_filter = str(params.get("media_filter") or "all")
        include_retweets = bool(params.get("include_retweets", False))
        include_replies = bool(params.get("include_replies", False))
        date_from = str(params.get("date_from") or "").strip()
        incremental = bool(params.get("incremental_checkpoint", True))
        max_items = max(1, int(params.get("max_items") or 100))
        delay_sec = max(0.5, float(params.get("request_delay_sec") or 2.5))
        backoff_sec = max(10, int(params.get("rate_limit_backoff_sec") or 60))
        creator_tag_override = str(params.get("creator_override") or "").strip()

        archive_dir_ckpt = ctx.settings.base_dir / "checkpoints"
        archive_dir_ckpt.mkdir(parents=True, exist_ok=True)
        archive_db_file = archive_dir_ckpt / "twitter_gallery_dl.sqlite3"

        bundles: list[StagedBundle] = []
        for raw_target in targets:
            await ctx.check_control()
            url = normalize_twitter_target(raw_target)
            handle = raw_target.lstrip("@").split("/")[0] if not raw_target.startswith("http") else raw_target.split("/")[3] if len(raw_target.split("/")) > 3 else "twitter"
            creator = creator_tag_override or f"#{handle}"
            if not creator.startswith("#"):
                creator = f"#{creator}"

            folder_name = sanitize_folder_name(
                f"{datetime.now(timezone.utc).strftime('%Y-%m-%d')}_{creator.lstrip('#')}_x"
            )
            bundle_dir = reserve_bundle_dir(ctx.staging_dir, folder_name)
            folder_name = bundle_dir.name

            x_cfg: dict[str, Any] = {
                "extractor": {
                    "twitter": {
                        "retweets": include_retweets,
                        "replies": include_replies,
                        "size": ["orig", "4096x4096", "large"],
                        "videos": media_filter != "images_orig",
                        "sleep-request": delay_sec,
                        "retries": 4,
                        "ratelimit": f"wait:{backoff_sec}",
                    }
                }
            }
            if media_filter == "images_orig":
                x_cfg["extractor"]["twitter"]["image-filter"] = "extension not in ('mp4', 'm4v', 'webm')"
            elif media_filter == "videos_gifs":
                x_cfg["extractor"]["twitter"]["image-filter"] = "extension in ('mp4', 'm4v', 'webm', 'gif')"
            if date_from:
                x_cfg["extractor"]["twitter"]["date-min"] = date_from

            extra_args = ["--range", f"1-{max_items}"]
            if incremental:
                extra_args.extend(["--download-archive", str(archive_db_file)])

            await ctx.log(f"[Twitter/X] Downloading {url} (filter={media_filter}, delay={delay_sec}s)...")
            rc = await run_gallery_dl(
                urls=[url],
                dest_dir=bundle_dir,
                cookies_raw=cookies_raw,
                extra_args=extra_args,
                config_dict=x_cfg,
                log_cb=ctx.log,
                check_control=ctx.check_control,
            )
            if rc != 0 and media_filter != "images_orig" and "/status/" in url:
                await ctx.log("[Twitter/X] gallery-dl exited non-zero; trying yt-dlp fallback for tweet video...")
                await run_yt_dlp(
                    urls=[url],
                    dest_dir=bundle_dir,
                    cookies_raw=cookies_raw,
                    log_cb=ctx.log,
                    check_control=ctx.check_control,
                )

            files = [p for p in bundle_dir.rglob("*") if p.is_file() and p.name != "info.txt"]
            bundle = StagedBundle(
                folder_name=folder_name,
                staging_path=bundle_dir,
                source_site="twitter",
                source_url=url,
                post_date=datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M:%S"),
                file_count=len(files),
                caption=f"Twitter/X sync: {raw_target}",
                creator_name=creator,
                all_tags=f"{creator} #twitter",
                set_group_key=f"twitter:{handle.lower()}:{datetime.now(timezone.utc).strftime('%Y%m%d%H%M')}",
            )
            ensure_bundle_info_txt(bundle)
            bundles.append(bundle)
            await asyncio.sleep(delay_sec)

        return bundles
