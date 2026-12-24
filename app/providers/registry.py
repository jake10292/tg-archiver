"""Schema-driven ProviderRegistry combining built-in and SQLite custom site providers."""

from __future__ import annotations

from typing import Any

from app.db import Database
from app.providers.ai_importer import AIImporterProvider
from app.providers.base import BaseSiteProvider
from app.providers.custom import CustomSiteProvider, slugify_site_key
from app.providers.mediafire import MediaFireProvider
from app.providers.mega import MegaProvider
from app.providers.reddit import RedditProvider
from app.providers.telegram import TelegramProvider
from app.providers.twitter import TwitterProvider
from app.providers.upload import UploadProvider


class ProviderRegistry:
    """Central registry of built-in and dynamic custom site providers."""

    def __init__(self, db: Database):
        self.db = db
        self._builtins: dict[str, BaseSiteProvider] = {
            "telegram": TelegramProvider(),
            "twitter": TwitterProvider(),
            "reddit": RedditProvider(),
            "mega": MegaProvider(),
            "mediafire": MediaFireProvider(),
            "upload": UploadProvider(),
            "ai_importer": AIImporterProvider(),
        }

    def list_providers(self) -> list[BaseSiteProvider]:
        providers: list[BaseSiteProvider] = list(self._builtins.values())
        for row in self.db.list_sources(provider_type="custom"):
            providers.append(CustomSiteProvider(row))
        return providers

    def get_provider(self, site_key: str) -> BaseSiteProvider:
        if site_key in self._builtins:
            return self._builtins[site_key]
        for row in self.db.list_sources(provider_type="custom"):
            if row["site_key"] == site_key:
                return CustomSiteProvider(row)
        raise KeyError(f"Unknown site provider: {site_key}")

    def list_schemas_with_auth(self, include_hidden: bool = False) -> list[dict[str, Any]]:
        items: list[dict[str, Any]] = []
        for provider in self.list_providers():
            schema = provider.get_schema().to_dict()
            if not include_hidden and not schema.get("show_as_site_tab", True):
                continue
            creds = self.db.get_site_credentials(schema["site_key"])
            schema["auth_status"] = provider.validate_auth(creds)
            items.append(schema)
        return items

    def register_custom_site(
        self,
        *,
        display_name: str,
        base_url: str,
        default_engine: str = "gallery-dl",
        request_delay_sec: float = 1.5,
        default_destination: str = "telegram",
        css_selector: str = "",
        icon: str = "🌐",
        site_key: str | None = None,
    ) -> dict[str, Any]:
        key = site_key.strip().lower() if site_key else slugify_site_key(display_name)
        if key in self._builtins:
            raise ValueError(f"Cannot overwrite built-in provider '{key}'.")
        row = self.db.upsert_source(
            site_key=key,
            display_name=display_name.strip(),
            provider_type="custom",
            base_url=base_url.strip(),
            is_builtin=False,
            enabled=True,
            config={
                "default_engine": default_engine,
                "request_delay_sec": request_delay_sec,
                "default_destination": default_destination,
                "css_selector": css_selector,
                "icon": icon,
            },
        )
        return CustomSiteProvider(row).get_schema().to_dict()
