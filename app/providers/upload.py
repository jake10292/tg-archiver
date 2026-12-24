"""Upload / File Drop provider for archiving uploaded files or promoting hosted_media."""

from __future__ import annotations

import asyncio
import os
import re
import shutil
from collections import Counter
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

from app import bulk_upload
from app.archiver_core import StagedBundle, ensure_bundle_info_txt, folder_size_bytes
from app.disk_reservations import DiskReservation
from app.config import Settings
from app.providers.base import (
    AuthSchema,
    BaseSiteProvider,
    JobContext,
    ProviderSchema,
    sanitize_folder_name,
)


def owned_upload_dir(settings: Settings, params: dict[str, Any]) -> Path | None:
    """Only completed File Drop sessions may be removed by the worker."""
    if not params.get("move_source") or params.get("hosted_short_id"):
        return None
    root = Path(params.get("cleanup_parent_dir") or "")
    if not re.fullmatch(r"upload_[0-9a-f]{16}", root.name):
        return None
    files = root / "files"
    if root.is_symlink() or files.is_symlink() or str(files) != params.get("source_dir"):
        return None
    if root.parent == settings.base_dir / "upload_inbox":
        return root
    # Queued before the inbox migration, after the old API consumed the manifest.
    if root.parent == settings.staging_dir and not (root / ".manifest.json").exists():
        return root
    return None


def stage_bulk(ctx: JobContext, params: dict[str, Any], src: Path,
               creator: str, tags: str) -> list[StagedBundle]:
    """Stage only original relative paths. Each folder owns its direct files."""
    key, index = params["bulk_id"], params["bulk_index"]
    inbox = owned_upload_dir(ctx.settings, params)
    if (ctx.destination != "telegram" or not inbox
            or inbox.name != f"upload_{bulk_upload.batch_id(key, index)}"):
        raise ValueError("Invalid bulk upload source")
    doc = bulk_upload.read_inventory(ctx.settings, key)
    manifest = bulk_upload.batch_manifest(doc, index)
    actual = {p.relative_to(src).as_posix(): p.stat().st_size for p in src.rglob("*") if p.is_file()}
    if actual != manifest["expected"]:
        raise ValueError("Bulk inbox files changed. Cannot archive incomplete data.")

    first_batch = {}
    for number, batch in enumerate(doc["batches"]):
        for name in batch["paths"]:
            first_batch.setdefault(name.rsplit("/", 1)[0], number)
    folders = set(doc["directories"])
    if index == 0:
        # Include empty branches even though they have no browser media.
        for folder in folders - first_batch.keys():
            (ctx.staging_dir / folder).mkdir(parents=True, exist_ok=True)

    counts = Counter()
    for name in actual:
        dest = ctx.staging_dir / name
        dest.parent.mkdir(parents=True, exist_ok=True)
        os.link(src / name, dest)
        counts[name.rsplit("/", 1)[0]] += 1

    bundles = []
    date = datetime.fromtimestamp(inbox.stat().st_mtime, timezone.utc).strftime("%Y-%m-%d %H:%M:%S")
    reserved_names = {name.casefold() for name in folders.union(doc["files"])}
    for folder, count in sorted(counts.items()):
        # Never overwrite an original info.txt, even if it belongs to another batch.
        info = f"{folder}/info.txt"
        bundle = StagedBundle(
            folder_name=folder, staging_path=ctx.staging_dir / folder, source_site="upload",
            post_date=date, file_count=count, caption=params.get("caption") or folder,
            creator_name=creator, all_tags=tags, set_group_key=f"bulk:{key}:{folder}",
            bulk_folder=True,
            write_info=first_batch[folder] == index and info.casefold() not in reserved_names,
        )
        ensure_bundle_info_txt(bundle)
        bundles.append(bundle)
    return bundles


class UploadProvider(BaseSiteProvider):
    """Internal provider for user-uploaded File Drop bundles & hosted_media promotions."""

    def get_schema(self) -> ProviderSchema:
        return ProviderSchema(
            site_key="upload",
            display_name="File Drop",
            icon="📤",
            description="User-uploaded files, folders, and hosted media promoted to archive.",
            provider_type="builtin",
            auth=AuthSchema(supports_cookies=False, supports_test_login=False),
            params=[],
            supports_ai_mode=False,
            default_destination="telegram",
            show_as_site_tab=False,
        )

    def validate_auth(self, creds: dict[str, Any] | None) -> dict[str, Any]:
        return {"configured": True, "valid": True, "summary": "Local upload", "cookie_meta": {}}

    async def run_job(
        self,
        ctx: JobContext,
        params: dict[str, Any],
        creds: dict[str, Any] | None,
    ) -> list[StagedBundle]:
        src_dir = Path(str(params.get("source_dir") or ""))
        if not params.get("source_dir") or not src_dir.exists():
            raise FileNotFoundError(f"Upload source path does not exist: {src_dir}")

        folder_name = sanitize_folder_name(
            str(params.get("folder_name") or f"{datetime.now(timezone.utc).strftime('%Y-%m-%d_%H-%M-%S')}_upload")
        )
        creator = str(params.get("creator_name") or "").strip()
        if creator and not creator.startswith("#"):
            creator = f"#{creator}"
        all_tags = str(params.get("all_tags") or "").strip()
        if creator and creator.lower() not in all_tags.lower():
            all_tags = f"{creator} {all_tags}".strip()
        caption = str(params.get("caption") or params.get("original_filename") or folder_name).strip()

        if params.get("bulk_id"):
            await ctx.check_control()
            staging = asyncio.create_task(asyncio.to_thread(stage_bulk, ctx, params, src_dir, creator, all_tags))
            try:
                bundles = await asyncio.shield(staging)
            except asyncio.CancelledError:
                # Drain the writer before the worker cleans disposable staging.
                await staging
                raise
            await ctx.log(f"[Bulk] {folder_name}: staged {len(bundles)} folder(s).")
            return bundles

        dest_bundle_dir = ctx.staging_dir / folder_name
        dest_bundle_dir.parent.mkdir(parents=True, exist_ok=True)

        if params.get("move_source"):
            if owned_upload_dir(ctx.settings, params) is None:
                raise ValueError("Invalid File Drop inbox")
            # Only staging links are removed by packing or failed job cleanup.
            shutil.copytree(src_dir, dest_bundle_dir, copy_function=os.link)
        else:
            with DiskReservation(ctx.settings) as claim:
                if src_dir.is_file():
                    claim.resize(src_dir.stat().st_size)
                    dest_bundle_dir.mkdir()
                    shutil.copy2(src_dir, dest_bundle_dir / src_dir.name)
                else:
                    claim.resize(folder_size_bytes(src_dir))
                    shutil.copytree(src_dir, dest_bundle_dir)

        info = dest_bundle_dir / "info.txt"
        if info.exists():
            n = 1
            while (dest_bundle_dir / f"info ({n}).txt").exists():
                n += 1
            info.rename(dest_bundle_dir / f"info ({n}).txt")
        file_count = sum(1 for p in dest_bundle_dir.rglob("*") if p.is_file())
        if not file_count:
            raise ValueError("Empty upload source")
        await ctx.log(f"[File Drop] Staged {file_count} file(s) in '{folder_name}'.")

        identity = params.get("hosted_short_id") or f"job:{ctx.job_id}"
        group_key = f"upload:{identity}"
        bundle = StagedBundle(
            folder_name=folder_name,
            staging_path=dest_bundle_dir,
            source_site="upload",
            source_url=str(params.get("source_url") or ""),
            post_date=datetime.fromtimestamp(src_dir.stat().st_mtime, timezone.utc).strftime("%Y-%m-%d %H:%M:%S"),
            file_count=file_count,
            caption=caption,
            creator_name=creator,
            all_tags=all_tags,
            set_group_key=group_key,
        )
        ensure_bundle_info_txt(bundle)
        return [bundle]
