"""AI Importer provider for standalone AI Scraper downloads."""

from __future__ import annotations

from app.archiver_core import StagedBundle
from app.providers.base import AuthSchema, BaseSiteProvider, JobContext, ProviderSchema


class AIImporterProvider(BaseSiteProvider):
    """Internal provider entry for standalone AI Importer jobs."""

    def get_schema(self) -> ProviderSchema:
        return ProviderSchema(
            site_key="ai_importer",
            display_name="AI Importer",
            icon="✨",
            description="Standalone AI Scraper Engine downloads.",
            provider_type="builtin",
            auth=AuthSchema(supports_cookies=False, supports_test_login=False),
            params=[],
            supports_ai_mode=True,
            default_destination="telegram",
            show_as_site_tab=False,
        )

    def validate_auth(self, creds: dict | None) -> dict:
        return {"configured": True, "valid": True, "summary": "Uses AI Settings & domain auth", "cookie_meta": {}}

    async def run_job(self, ctx: JobContext, params: dict, creds: dict | None) -> list[StagedBundle]:
        # Handled by JobQueueManager AI mode execution path
        return []
