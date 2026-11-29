"""Authenticated, read-only endpoints for sharing library metadata."""

import hmac
import os
from typing import Literal

from fastapi import APIRouter, Depends, Header, HTTPException, Query, Request

from ..models.database import db_call

ALBUM_FIELDS = (
    "source",
    "source_album_id",
    "title",
    "artist",
    "release_date",
    "label",
    "genre",
    "track_count",
    "duration_seconds",
    "cover_url",
    "quality",
    "bit_depth",
    "sample_rate",
    "added_to_library_at",
)
TRACK_FIELDS = (
    "source_track_id",
    "title",
    "artist",
    "track_number",
    "disc_number",
    "duration_seconds",
    "explicit",
    "isrc",
    "format",
    "bit_depth",
    "sample_rate",
)


def require_share_token(authorization: str | None = Header(default=None)) -> None:
    """Require the configured bearer token without exposing it in app responses."""
    expected = os.environ.get("LIBSYNC_SHARE_API_TOKEN")
    if not expected:
        raise HTTPException(
            status_code=503,
            detail="The metadata sharing API has not been configured.",
        )

    scheme, separator, supplied = (authorization or "").partition(" ")
    if (
        not separator
        or scheme.lower() != "bearer"
        or not supplied
        or not hmac.compare_digest(supplied, expected)
    ):
        raise HTTPException(
            status_code=401,
            detail="A valid bearer token is required.",
            headers={"WWW-Authenticate": "Bearer"},
        )


def _select_fields(record: dict, fields: tuple[str, ...]) -> dict:
    return {field: record.get(field) for field in fields}


router = APIRouter(
    prefix="/api/share/v1",
    tags=["sharing"],
    dependencies=[Depends(require_share_token)],
)


@router.get("/albums")
async def list_shared_albums(
    request: Request,
    source: Literal["qobuz", "tidal"],
    page: int = Query(default=1, ge=1),
    page_size: int = Query(default=50, ge=1, le=100),
    search: str | None = Query(default=None, max_length=200),
):
    """List cached albums from one source, with bounded pagination."""
    db = request.app.state.db
    albums = await db_call(
        db,
        "get_albums",
        source,
        search=search,
        sort_by="added_to_library_at",
        sort_dir="DESC",
        limit=page_size,
        offset=(page - 1) * page_size,
    )
    total = await db_call(db, "count_albums", source=source, search=search)
    return {
        "source": source,
        "page": page,
        "page_size": page_size,
        "total": total,
        "albums": [_select_fields(album, ALBUM_FIELDS) for album in albums],
    }


@router.get("/albums/{source}/{source_album_id}")
async def get_shared_album(
    request: Request,
    source: Literal["qobuz", "tidal"],
    source_album_id: str,
):
    """Return cached album and track metadata without local file details."""
    db = request.app.state.db
    album = await db_call(db, "get_album_by_source_id", source, source_album_id)
    if album is None:
        raise HTTPException(status_code=404, detail="Album not found.")

    tracks = await db_call(db, "get_tracks", album["id"])
    return {
        "album": _select_fields(album, ALBUM_FIELDS),
        "tracks": [_select_fields(track, TRACK_FIELDS) for track in tracks],
    }
