"""Public media share routes (/m/{short_id}, /raw, /raw.{ext}, /thumb, /download) shared by dashboard & share_server."""

from __future__ import annotations

from fastapi import APIRouter, HTTPException, Request
from fastapi.responses import FileResponse, HTMLResponse, Response

from app.config import Settings
from app.db import Database
from app.media_host import (
    build_media_response,
    build_opengraph_html,
    get_video_thumbnail_info,
    is_hosted_item_expired,
    resolve_embed_path,
    resolve_hosted_path,
)


def _get_public_item_or_404(db: Database, short_id: str) -> dict:
    item = db.get_hosted_media(short_id)
    if not item or not item.get("is_public") or is_hosted_item_expired(item):
        raise HTTPException(status_code=404, detail="Shared media not found or private.")
    return item


def create_share_router(settings: Settings, db: Database) -> APIRouter:
    """Create the public-only `/m/{short_id}` router."""
    router = APIRouter(tags=["public-share"])

    @router.api_route("/m/{short_id}", methods=["GET", "HEAD"], response_class=HTMLResponse)
    async def share_preview(short_id: str, request: Request) -> Response:
        item = _get_public_item_or_404(db, short_id)
        if request.method.upper() == "HEAD":
            return Response(status_code=200, media_type="text/html; charset=utf-8")
        base_url = settings.public_share_base_url or str(request.base_url).rstrip("/")
        thumb_info = get_video_thumbnail_info(settings, item)
        html_doc = build_opengraph_html(
            item,
            base_url,
            settings.discord_embed_max_mb,
            has_thumb=thumb_info is not None,
            thumb_dims=(thumb_info[1], thumb_info[2]) if thumb_info else None,
        )
        return HTMLResponse(content=html_doc)

    @router.api_route("/m/{short_id}/thumb", methods=["GET", "HEAD"])
    async def share_thumb(short_id: str, request: Request) -> Response:
        item = _get_public_item_or_404(db, short_id)
        thumb_info = get_video_thumbnail_info(settings, item)
        if thumb_info is None:
            raise HTTPException(status_code=404, detail="Thumbnail not available.")
        thumb_path = thumb_info[0]
        headers = {"Cache-Control": "public, max-age=86400", "Content-Length": str(thumb_path.stat().st_size)}
        if request.method.upper() == "HEAD":
            return Response(status_code=200, media_type="image/jpeg", headers=headers)
        return FileResponse(thumb_path, media_type="image/jpeg", headers=headers)

    @router.api_route("/m/{short_id}/raw", methods=["GET", "HEAD"])
    async def share_raw(short_id: str, request: Request) -> Response:
        item = _get_public_item_or_404(db, short_id)
        target_path = resolve_hosted_path(settings, item)
        return build_media_response(item, target_path, request, as_attachment=False)

    @router.api_route("/m/{short_id}/raw.{ext}", methods=["GET", "HEAD"])
    async def share_raw_with_ext(short_id: str, ext: str, request: Request) -> Response:
        item = _get_public_item_or_404(db, short_id)
        target_path = resolve_hosted_path(settings, item)
        return build_media_response(item, target_path, request, as_attachment=False)

    @router.api_route("/m/{short_id}/download", methods=["GET", "HEAD"])
    async def share_download(short_id: str, request: Request) -> Response:
        item = _get_public_item_or_404(db, short_id)
        target_path = resolve_hosted_path(settings, item)
        return build_media_response(item, target_path, request, as_attachment=True)

    @router.api_route("/m/{short_id}/{filename}", methods=["GET", "HEAD"])
    async def share_embed_preview(short_id: str, filename: str, request: Request) -> Response:
        item = _get_public_item_or_404(db, short_id)
        if filename != f"{short_id}_embed.mp4":
            raise HTTPException(status_code=404, detail="Shared media asset not found.")
        embed_path = resolve_embed_path(settings, item)
        if embed_path is None:
            raise HTTPException(status_code=404, detail="Embed preview not available.")
        return build_media_response(
            item,
            embed_path,
            request,
            as_attachment=False,
            mime_override="video/mp4",
            force_single_file=True,
        )

    return router
