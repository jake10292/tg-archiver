"""Dynamic Custom Site provider instantiated from SQLite `sources` rows."""

from __future__ import annotations

import asyncio
import json
import re
from datetime import datetime, timezone
from typing import Any
from urllib.parse import urljoin

import httpx
from bs4 import BeautifulSoup

from app.archiver_core import StagedBundle, ensure_bundle_info_txt, reserve_bundle_dir
from app.providers.base import (
    AuthSchema,
    BaseSiteProvider,
    FieldSchema,
    JobContext,
    ProviderSchema,
    build_httpx_headers_and_cookies,
    parse_lines,
    sanitize_folder_name,
)
from app.providers.cli_runner import download_direct_urls, run_gallery_dl, run_yt_dlp


def slugify_site_key(name: str) -> str:
    slug = re.sub(r"[^a-z0-9]+", "_", name.lower()).strip("_")
    return f"custom_{slug or 'site'}"


class CustomSiteProvider(BaseSiteProvider):
    """Schema-driven provider for user-registered custom domains/sites."""

    def __init__(self, source_row: dict[str, Any]):
        self.source_row = source_row
        self.config = json.loads(source_row.get("config_json") or "{}")

    def get_schema(self) -> ProviderSchema:
        default_engine = self.config.get("default_engine") or "gallery-dl"
        default_delay = float(self.config.get("request_delay_sec") or 1.5)
        return ProviderSchema(
            site_key=self.source_row["site_key"],
            display_name=self.source_row["display_name"],
            icon=self.config.get("icon") or "🌐",
            description=f"Custom downloader tab for {self.source_row.get('base_url') or self.source_row['display_name']}.",
            provider_type="custom",
            base_url=self.source_row.get("base_url") or "",
            auth=AuthSchema(
                supports_cookies=True,
                cookies_primary=False,
                cookies_help="Optional: paste browser cookies here if this website requires a login.",
                login_fields=[
                    FieldSchema(key="user_agent", label="User-Agent", type="text", help="Optional browser name sent along with requests."),
                    FieldSchema(key="custom_headers", label="Custom HTTP Headers (Key: Value per line)", type="textarea", help="Optional extra headers if the site expects them."),
                    FieldSchema(key="username", label="Username / Email", type="text", help="Optional site login saved encrypted on your server."),
                    FieldSchema(key="password", label="Password", type="password", help="Saved encrypted on your server."),
                    FieldSchema(key="api_token", label="API / OAuth Token", type="password", help="Optional access token saved encrypted on your server."),
                ],
                supports_test_login=True,
            ),
            params=[
                FieldSchema(
                    key="urls",
                    label="Target URLs (one per line)",
                    type="textarea",
                    required=True,
                    placeholder=self.source_row.get("base_url") or "https://example.com/gallery/123",
                    help="Paste one or more page, gallery, or video links from this site.",
                ),
                FieldSchema(
                    key="engine",
                    label="Downloader Engine",
                    type="select",
                    default=default_engine,
                    help="Pick Image Galleries for photo sets, Videos for clips, Element Filter for custom page rules, or AI Scraper to let AI find the media.",
                    options=[
                        {"value": "gallery-dl", "label": "Image Galleries (Standard)"},
                        {"value": "yt-dlp", "label": "Videos & Streams"},
                        {"value": "css_regex", "label": "Page Element Filter"},
                        {"value": "ai_scraper", "label": "AI Scraper"},
                    ],
                ),
                FieldSchema(key="creator_override", label="Creator Tag Override (Optional)", type="text", help="Optional #name to save in your Archive Browser so it's easy to find later."),
                FieldSchema(key="css_selector", label="Page Element Rule (when using Element Filter)", type="text", default=self.config.get("css_selector") or "img, video source", advanced=True, help="Which images or videos on the page to grab when using Page Element Filter."),
                FieldSchema(key="request_delay_sec", label="Request Delay (seconds)", type="number", default=default_delay, advanced=True, help="Seconds to pause between downloads so the site doesn't block you."),
            ],
            supports_ai_mode=True,
            default_destination=self.config.get("default_destination") or "telegram",
        )

    async def run_job(
        self,
        ctx: JobContext,
        params: dict[str, Any],
        creds: dict[str, Any] | None,
    ) -> list[StagedBundle]:
        urls = parse_lines(params.get("urls"))
        if not urls:
            raise ValueError(f"{self.source_row['display_name']} requires at least one URL.")

        engine = str(params.get("engine") or self.config.get("default_engine") or "gallery-dl")
        delay_sec = max(0.2, float(params.get("request_delay_sec") or self.config.get("request_delay_sec") or 1.5))
        creator_tag_override = str(params.get("creator_override") or "").strip()
        css_selector = str(params.get("css_selector") or "img, video source")
        cookies_raw = (creds or {}).get("cookies_raw") or ""
        headers, cookies = build_httpx_headers_and_cookies(creds)

        bundles: list[StagedBundle] = []
        for url in urls:
            await ctx.check_control()
            creator = creator_tag_override or f"#{self.source_row['display_name'].replace(' ', '')}"
            if not creator.startswith("#"):
                creator = f"#{creator}"
            folder_name = sanitize_folder_name(
                f"{datetime.now(timezone.utc).strftime('%Y-%m-%d')}_{creator.lstrip('#')}_{self.source_row['site_key']}"
            )
            bundle_dir = reserve_bundle_dir(ctx.staging_dir, folder_name)
            folder_name = bundle_dir.name

            if engine == "yt-dlp":
                await run_yt_dlp(
                    urls=[url],
                    dest_dir=bundle_dir,
                    cookies_raw=cookies_raw,
                    log_cb=ctx.log,
                    check_control=ctx.check_control,
                )
            elif engine == "css_regex":
                async with httpx.AsyncClient(headers=headers, cookies=cookies, follow_redirects=True, timeout=30.0) as client:
                    resp = await client.get(url)
                    resp.raise_for_status()
                soup = BeautifulSoup(resp.text, "html.parser")
                media_urls: list[str] = []
                for el in soup.select(css_selector):
                    src = el.get("src") or el.get("href") or el.get("data-src") or ""
                    full = urljoin(url, src.strip())
                    if full.startswith("http") and full not in media_urls:
                        media_urls.append(full)
                if media_urls:
                    await download_direct_urls(
                        settings=ctx.settings,
                        urls=media_urls,
                        dest_dir=bundle_dir,
                        headers=headers,
                        cookies=cookies,
                        delay_sec=delay_sec,
                        log_cb=ctx.log,
                        check_control=ctx.check_control,
                    )
            else:
                await run_gallery_dl(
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
                source_site=self.source_row["site_key"],
                source_url=url,
                post_date=datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M:%S"),
                file_count=len(files),
                caption=f"{self.source_row['display_name']}: {url}",
                creator_name=creator,
                all_tags=f"{creator} #{self.source_row['site_key']}",
                set_group_key=f"{self.source_row['site_key']}:{datetime.now(timezone.utc).strftime('%Y%m%d%H%M%S')}",
            )
            ensure_bundle_info_txt(bundle)
            bundles.append(bundle)
            await asyncio.sleep(delay_sec)

        return bundles
