"""Tests for the authenticated read-only metadata sharing API."""

import pytest
from httpx import ASGITransport, AsyncClient

from backend.main import create_app


@pytest.fixture
async def app_client():
    app = create_app(db_path=":memory:")
    async with AsyncClient(
        transport=ASGITransport(app=app), base_url="http://test"
    ) as client:
        yield app, client


@pytest.mark.parametrize("source", ["qobuz", "tidal"])
async def test_list_shared_albums_is_authenticated_and_source_scoped(
    app_client, monkeypatch, source
):
    app, client = app_client
    monkeypatch.setenv("LIBSYNC_SHARE_API_TOKEN", "test-share-token")
    app.state.db.upsert_album(source, "album-1", "Shared Album", "Artist")
    other_source = "tidal" if source == "qobuz" else "qobuz"
    app.state.db.upsert_album(other_source, "album-2", "Other Album", "Artist")

    response = await client.get(
        "/api/share/v1/albums",
        params={"source": source},
        headers={"Authorization": "Bearer test-share-token"},
    )

    assert response.status_code == 200
    body = response.json()
    assert body["source"] == source
    assert body["total"] == 1
    assert [album["source_album_id"] for album in body["albums"]] == ["album-1"]
    assert "download_status" not in body["albums"][0]
    assert "local_folder_path" not in body["albums"][0]


async def test_share_api_rejects_missing_and_invalid_tokens(app_client, monkeypatch):
    _, client = app_client
    monkeypatch.setenv("LIBSYNC_SHARE_API_TOKEN", "test-share-token")

    missing = await client.get("/api/share/v1/albums", params={"source": "qobuz"})
    invalid = await client.get(
        "/api/share/v1/albums",
        params={"source": "qobuz"},
        headers={"Authorization": "Bearer wrong-token"},
    )

    assert missing.status_code == 401
    assert missing.headers["www-authenticate"] == "Bearer"
    assert invalid.status_code == 401


async def test_share_api_fails_closed_when_token_is_not_configured(
    app_client, monkeypatch
):
    _, client = app_client
    monkeypatch.delenv("LIBSYNC_SHARE_API_TOKEN", raising=False)

    response = await client.get(
        "/api/share/v1/albums",
        params={"source": "qobuz"},
        headers={"Authorization": "Bearer anything"},
    )

    assert response.status_code == 503


async def test_shared_album_detail_only_returns_catalog_metadata(
    app_client, monkeypatch
):
    app, client = app_client
    monkeypatch.setenv("LIBSYNC_SHARE_API_TOKEN", "test-share-token")
    album_id = app.state.db.upsert_album("qobuz", "q-album-1", "Album", "Artist")
    track_id = app.state.db.upsert_track(
        album_id, "q-track-1", "Track", "Artist", track_number=1
    )
    app.state.db.update_track_status(
        track_id,
        "complete",
        file_path="/private/music/track.flac",
        format="flac",
        bit_depth=24,
        sample_rate=96000,
    )

    response = await client.get(
        "/api/share/v1/albums/qobuz/q-album-1",
        headers={"Authorization": "Bearer test-share-token"},
    )

    assert response.status_code == 200
    body = response.json()
    assert body["album"]["source_album_id"] == "q-album-1"
    assert body["tracks"][0]["source_track_id"] == "q-track-1"
    assert body["tracks"][0]["bit_depth"] == 24
    assert "file_path" not in body["tracks"][0]
    assert "download_status" not in body["tracks"][0]
    assert "id" not in body["album"]


async def test_shared_album_detail_returns_not_found(app_client, monkeypatch):
    _, client = app_client
    monkeypatch.setenv("LIBSYNC_SHARE_API_TOKEN", "test-share-token")

    response = await client.get(
        "/api/share/v1/albums/tidal/missing",
        headers={"Authorization": "Bearer test-share-token"},
    )

    assert response.status_code == 404
