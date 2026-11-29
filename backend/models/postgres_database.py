"""Async PostgreSQL persistence for the Libsync web application."""

from __future__ import annotations

import os
import sqlite3
from datetime import datetime
from pathlib import Path
from typing import Any

import asyncpg

from .database import (
    SCHEMA_VERSION,
    AlbumDownloadStateConflictError,
    AlbumNotFoundError,
)


class PostgresDatabase:
    """Async database interface backed by the connected Neon PostgreSQL pool."""

    def __init__(self, dsn: str, *, legacy_path: str | None = None):
        if not dsn:
            raise ValueError("DATABASE_URL is required for PostgreSQL storage")
        self.dsn = dsn
        self.path = legacy_path or ""
        self.pool: asyncpg.Pool | None = None

    async def connect(self) -> None:
        if self.pool is not None:
            return
        self.pool = await asyncpg.create_pool(self.dsn, min_size=1, max_size=8)
        try:
            async with self.pool.acquire() as conn:
                await conn.execute(
                    "INSERT INTO public.schema_version(version) "
                    "SELECT $1 WHERE NOT EXISTS "
                    "(SELECT 1 FROM public.schema_version)",
                    SCHEMA_VERSION,
                )
            await self.import_legacy_sqlite(self.path)
        except BaseException:
            await self.close()
            raise

    async def close(self) -> None:
        if self.pool is not None:
            await self.pool.close()
            self.pool = None

    def _pool(self) -> asyncpg.Pool:
        if self.pool is None:
            raise RuntimeError("PostgreSQL database has not been connected")
        return self.pool

    async def import_legacy_sqlite(self, path: str | None) -> int:
        """Idempotently import an existing local SQLite database without replacing Neon rows."""
        if not path or path == ":memory:" or not os.path.isfile(path):  # noqa: ASYNC240
            return 0
        legacy = sqlite3.connect(f"file:{Path(path).resolve()}?mode=ro", uri=True)  # noqa: ASYNC240
        legacy.row_factory = sqlite3.Row
        imported = 0
        try:
            names = {
                row[0]
                for row in legacy.execute(
                    "SELECT name FROM sqlite_master WHERE type='table'"
                )
            }
            async with self._pool().acquire() as conn:
                async with conn.transaction():
                    if "albums" in names:
                        cols = {
                            row[1]
                            for row in legacy.execute("PRAGMA table_info(albums)")
                        }
                        for row in legacy.execute("SELECT * FROM albums"):
                            item = dict(row)
                            keys = (
                                "id", "source", "source_album_id", "title", "artist",
                                "release_date", "label", "genre", "track_count",
                                "duration_seconds", "cover_url", "cover_path", "quality",
                                "bit_depth", "sample_rate", "local_folder_path",
                                "file_size_bytes", "download_status", "downloaded_at",
                                "added_to_library_at", "user_id",
                            )
                            vals = [item.get(k) for k in keys]
                            if "user_id" not in cols:
                                vals[-1] = 1
                            result = await conn.execute(
                                "INSERT INTO public.albums (" + ", ".join(keys) + ") "
                                "VALUES (" + ", ".join(f"${i}" for i in range(1, len(keys) + 1)) + ") "
                                "ON CONFLICT(source, source_album_id, user_id) DO NOTHING",
                                *vals,
                            )
                            imported += int(result.split()[-1])
                    if "tracks" in names:
                        for row in legacy.execute("SELECT * FROM tracks"):
                            item = dict(row)
                            keys = (
                                "id", "album_id", "source_track_id", "title", "artist",
                                "track_number", "disc_number", "duration_seconds", "explicit",
                                "isrc", "format", "bit_depth", "sample_rate", "file_path",
                                "download_status",
                            )
                            result = await conn.execute(
                                "INSERT INTO public.tracks (" + ", ".join(keys) + ") "
                                "VALUES (" + ", ".join(f"${i}" for i in range(1, len(keys) + 1)) + ") "
                                "ON CONFLICT(album_id, source_track_id) DO NOTHING",
                                *(item.get(k) for k in keys),
                            )
                            imported += int(result.split()[-1])
                    if "sync_runs" in names:
                        for row in legacy.execute("SELECT * FROM sync_runs"):
                            item = dict(row)
                            keys = (
                                "id", "source", "started_at", "completed_at", "albums_found",
                                "albums_new", "albums_removed", "albums_downloaded", "status",
                            )
                            result = await conn.execute(
                                "INSERT INTO public.sync_runs (" + ", ".join(keys) + ") "
                                "VALUES (" + ", ".join(f"${i}" for i in range(1, len(keys) + 1)) + ") "
                                "ON CONFLICT(id) DO NOTHING",
                                *(item.get(k) for k in keys),
                            )
                            imported += int(result.split()[-1])
                    if "config" in names:
                        for row in legacy.execute("SELECT key, value, updated_at FROM config"):
                            result = await conn.execute(
                                "INSERT INTO public.config(key, value, updated_at) "
                                "VALUES ($1, $2, $3) ON CONFLICT(key) DO NOTHING",
                                row["key"], row["value"], row["updated_at"],
                            )
                            imported += int(result.split()[-1])
                    for table in ("albums", "tracks", "sync_runs"):
                        await conn.execute(
                            f"SELECT setval(pg_get_serial_sequence('public.{table}', 'id'), "
                            f"GREATEST(COALESCE((SELECT MAX(id) FROM public.{table}), 1), 1), "
                            f"EXISTS(SELECT 1 FROM public.{table}))"
                        )
                    for source, filename in (
                        ("qobuz", "downloads.db"),
                        ("tidal", "downloads-tidal.db"),
                    ):
                        dedup_path = Path(path).resolve().parent / filename  # noqa: ASYNC240
                        if not dedup_path.is_file():
                            continue
                        try:
                            dedup = sqlite3.connect(
                                f"file:{dedup_path}?mode=ro", uri=True
                            )
                            try:
                                for identity in dedup.execute(
                                    "SELECT id FROM downloads"
                                ):
                                    result = await conn.execute(
                                        "INSERT INTO public.download_state_dedup(source, track_id) "
                                        "VALUES ($1, $2) ON CONFLICT DO NOTHING",
                                        source, str(identity[0]),
                                    )
                                    imported += int(result.split()[-1])
                            finally:
                                dedup.close()
                        except sqlite3.Error:
                            # Legacy files without the expected schema are left untouched.
                            continue
        finally:
            legacy.close()
        return imported

    async def get_albums(self, source: str, user_id: int = 1, status: str | None = None,
                         search: str | None = None, sort_by: str = "added_to_library_at",
                         sort_dir: str = "DESC", limit: int = 50, offset: int = 0) -> list[dict]:
        conditions = ["source = $1", "user_id = $2"]
        args: list[Any] = [source, user_id]
        if status and status != "all":
            args.append(status)
            conditions.append(f"download_status = ${len(args)}")
        if search:
            args.append(f"%{search}%")
            conditions.append(f"(title ILIKE ${len(args)} OR artist ILIKE ${len(args)})")
        allowed = {"added_to_library_at", "title", "artist", "release_date", "downloaded_at"}
        if sort_by not in allowed:
            sort_by = "added_to_library_at"
        if sort_dir not in {"ASC", "DESC"}:
            sort_dir = "DESC"
        args.extend([limit, offset])
        query = (f"SELECT * FROM public.albums WHERE {' AND '.join(conditions)} "
                 f"ORDER BY {sort_by} {sort_dir} NULLS {'LAST' if sort_dir == 'DESC' else 'FIRST'} "
                 f"LIMIT ${len(args)-1} OFFSET ${len(args)}")
        async with self._pool().acquire() as conn:
            return [dict(row) for row in await conn.fetch(query, *args)]

    async def get_album(self, album_id: int) -> dict | None:
        async with self._pool().acquire() as conn:
            row = await conn.fetchrow("SELECT * FROM public.albums WHERE id=$1", album_id)
            return dict(row) if row else None

    async def get_album_by_source_id(self, source: str, source_album_id: str, user_id: int = 1) -> dict | None:
        async with self._pool().acquire() as conn:
            row = await conn.fetchrow(
                "SELECT * FROM public.albums WHERE source=$1 AND source_album_id=$2 AND user_id=$3",
                source, source_album_id, user_id,
            )
            return dict(row) if row else None

    async def get_recent_downloads(self, limit: int = 50) -> list[dict]:
        async with self._pool().acquire() as conn:
            rows = await conn.fetch(
                "SELECT * FROM public.albums WHERE download_status IN ('complete','failed') "
                "AND downloaded_at IS NOT NULL ORDER BY downloaded_at DESC LIMIT $1", limit,
            )
            return [dict(row) for row in rows]

    async def upsert_album(self, source: str, source_album_id: str, title: str, artist: str,
                           release_date: str | None = None, label: str | None = None,
                           genre: str | None = None, track_count: int | None = None,
                           duration_seconds: int | None = None, cover_url: str | None = None,
                           quality: str | None = None, bit_depth: int | None = None,
                           sample_rate: float | None = None, added_to_library_at: str | None = None,
                           user_id: int = 1) -> int:
        async with self._pool().acquire() as conn:
            row = await conn.fetchrow(
                """INSERT INTO public.albums(source,source_album_id,title,artist,release_date,label,
                genre,track_count,duration_seconds,cover_url,quality,bit_depth,sample_rate,
                added_to_library_at,user_id) VALUES($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13,$14,$15)
                ON CONFLICT(source,source_album_id,user_id) DO UPDATE SET title=EXCLUDED.title,
                artist=EXCLUDED.artist,release_date=EXCLUDED.release_date,label=EXCLUDED.label,
                genre=EXCLUDED.genre,track_count=EXCLUDED.track_count,duration_seconds=EXCLUDED.duration_seconds,
                cover_url=EXCLUDED.cover_url,quality=EXCLUDED.quality,
                bit_depth=COALESCE(EXCLUDED.bit_depth,albums.bit_depth),
                sample_rate=COALESCE(EXCLUDED.sample_rate,albums.sample_rate),
                added_to_library_at=COALESCE(EXCLUDED.added_to_library_at,albums.added_to_library_at)
                RETURNING id""",
                source, source_album_id, title, artist, release_date, label, genre, track_count,
                duration_seconds, cover_url, quality, bit_depth, sample_rate, added_to_library_at, user_id,
            )
            return row["id"]

    async def upsert_albums(self, rows: list[dict]) -> None:
        if not rows:
            return
        async with self._pool().acquire() as conn:
            async with conn.transaction():
                for row in rows:
                    await self.upsert_album(**row)

    async def count_albums(self, source: str, user_id: int = 1, status: str | None = None,
                           search: str | None = None) -> int:
        args: list[Any] = [source, user_id]
        conditions = ["source=$1", "user_id=$2"]
        if status and status != "all":
            args.append(status)
            conditions.append(f"download_status=${len(args)}")
        if search:
            args.append(f"%{search}%")
            conditions.append(f"(title ILIKE ${len(args)} OR artist ILIKE ${len(args)})")
        async with self._pool().acquire() as conn:
            return await conn.fetchval(f"SELECT COUNT(*) FROM public.albums WHERE {' AND '.join(conditions)}", *args)

    async def update_album_status(self, album_id: int, status: str, downloaded_at: str | None = None) -> None:
        async with self._pool().acquire() as conn:
            if downloaded_at:
                await conn.execute("UPDATE public.albums SET download_status=$1, downloaded_at=$2 WHERE id=$3", status, downloaded_at, album_id)
            else:
                await conn.execute("UPDATE public.albums SET download_status=$1 WHERE id=$2", status, album_id)

    async def reset_transient_download_statuses(self) -> int:
        async with self._pool().acquire() as conn:
            result = await conn.execute("UPDATE public.albums SET download_status='not_downloaded' WHERE download_status IN ('queued','downloading')")
            return int(result.split()[-1])

    async def update_album_resolved_metadata(self, album_id: int, title: str, artist: str, track_count: int | None = None) -> None:
        async with self._pool().acquire() as conn:
            await conn.execute("UPDATE public.albums SET title=$1, artist=$2, track_count=COALESCE($3,track_count) WHERE id=$4", title, artist, track_count, album_id)

    async def get_all_albums_for_index(self, user_id: int = 1) -> list[dict]:
        async with self._pool().acquire() as conn:
            rows = await conn.fetch("SELECT id,source,source_album_id,artist,title,bit_depth,sample_rate,track_count,download_status FROM public.albums WHERE user_id=$1", user_id)
            return [dict(row) for row in rows]

    async def set_album_download_state(self, album_id: int, *, downloaded_at: str, local_folder_path: str | None = None) -> None:
        async with self._pool().acquire() as conn:
            await conn.execute("UPDATE public.albums SET download_status='complete',downloaded_at=$1,local_folder_path=COALESCE($2,local_folder_path) WHERE id=$3", downloaded_at, local_folder_path, album_id)

    async def clear_album_download_state(self, album_id: int) -> None:
        async with self._pool().acquire() as conn:
            await conn.execute("UPDATE public.albums SET download_status='not_downloaded',downloaded_at=NULL,local_folder_path=NULL WHERE id=$1", album_id)

    async def apply_album_download_state(self, album_id: int, downloaded: bool, track_ids: tuple[str, ...],
                                         dedup_db_path: str, downloaded_at: str | None,
                                         local_folder_path: str | None) -> dict:
        if not track_ids:
            raise ValueError("A complete non-empty track identity set is required")
        if downloaded and not downloaded_at:
            raise ValueError("downloaded_at is required when marking an album")
        async with self._pool().acquire() as conn:
            async with conn.transaction():
                row = await conn.fetchrow("SELECT * FROM public.albums WHERE id=$1 FOR UPDATE", album_id)
                if row is None:
                    raise AlbumNotFoundError(f"Album {album_id} not found")
                album = dict(row)
                if album["download_status"] in {"queued", "downloading"}:
                    raise AlbumDownloadStateConflictError(f"Album {album_id} is currently {album['download_status']}")
                expected = "downloads.db" if album["source"] == "qobuz" else f"downloads-{album['source']}.db"
                if not dedup_db_path or os.path.basename(dedup_db_path) != expected:
                    raise ValueError(f"Expected {expected} for {album['source']} dedup state")
                ids = list(dict.fromkeys(str(track_id) for track_id in track_ids))
                if not downloaded:
                    history = await conn.fetch("SELECT source_track_id FROM public.tracks WHERE album_id=$1", album_id)
                    ids = list(dict.fromkeys((*ids, *(r["source_track_id"] for r in history))))
                if downloaded:
                    await conn.executemany(
                        "INSERT INTO public.download_state_dedup(source,track_id) VALUES($1,$2) ON CONFLICT DO NOTHING",
                        [(album["source"], track_id) for track_id in ids],
                    )
                    result = await conn.execute(
                        "UPDATE public.albums SET download_status='complete',downloaded_at=$1,local_folder_path=COALESCE($2,local_folder_path) WHERE id=$3",
                        downloaded_at, local_folder_path, album_id,
                    )
                else:
                    await conn.executemany(
                        "DELETE FROM public.download_state_dedup WHERE source=$1 AND track_id=$2",
                        [(album["source"], track_id) for track_id in ids],
                    )
                    result = await conn.execute(
                        "UPDATE public.albums SET download_status='not_downloaded',downloaded_at=NULL,local_folder_path=NULL WHERE id=$1",
                        album_id,
                    )
                if result.endswith("0"):
                    raise AlbumNotFoundError(f"Album {album_id} not found")
                return album

    async def upsert_track(self, album_id: int, source_track_id: str, title: str, artist: str,
                           track_number: int | None = None, disc_number: int = 1,
                           duration_seconds: int | None = None, explicit: bool = False,
                           isrc: str | None = None) -> int:
        async with self._pool().acquire() as conn:
            row = await conn.fetchrow(
                """INSERT INTO public.tracks(album_id,source_track_id,title,artist,track_number,disc_number,duration_seconds,explicit,isrc)
                VALUES($1,$2,$3,$4,$5,$6,$7,$8,$9) ON CONFLICT(album_id,source_track_id) DO UPDATE SET
                title=EXCLUDED.title,artist=EXCLUDED.artist,track_number=EXCLUDED.track_number,disc_number=EXCLUDED.disc_number,
                duration_seconds=EXCLUDED.duration_seconds,explicit=EXCLUDED.explicit,isrc=EXCLUDED.isrc RETURNING id""",
                album_id, source_track_id, title, artist, track_number, disc_number, duration_seconds, explicit, isrc,
            )
            return row["id"]

    async def cache_album_tracks(self, album_id: int, tracks: list[dict], *, authoritative_count: int) -> None:
        async with self._pool().acquire() as conn:
            async with conn.transaction():
                await conn.execute("UPDATE public.albums SET track_count=$1 WHERE id=$2", authoritative_count, album_id)
                await conn.executemany(
                    """INSERT INTO public.tracks(album_id,source_track_id,title,artist,track_number,disc_number,duration_seconds,explicit,isrc)
                    VALUES($1,$2,$3,$4,$5,$6,$7,$8,$9) ON CONFLICT(album_id,source_track_id) DO UPDATE SET
                    title=EXCLUDED.title,artist=EXCLUDED.artist,track_number=EXCLUDED.track_number,disc_number=EXCLUDED.disc_number,
                    duration_seconds=EXCLUDED.duration_seconds,explicit=EXCLUDED.explicit,isrc=EXCLUDED.isrc""",
                    [(album_id, t["source_track_id"], t["title"], t["artist"], t.get("track_number"), t.get("disc_number", 1), t.get("duration_seconds"), t.get("explicit", False), t.get("isrc")) for t in tracks],
                )

    async def get_tracks(self, album_id: int) -> list[dict]:
        async with self._pool().acquire() as conn:
            rows = await conn.fetch("SELECT * FROM public.tracks WHERE album_id=$1 ORDER BY disc_number,track_number", album_id)
            return [dict(row) for row in rows]

    async def update_track_status(self, track_id: int, status: str, file_path: str | None = None,
                                  format: str | None = None, bit_depth: int | None = None,
                                  sample_rate: int | None = None) -> None:
        async with self._pool().acquire() as conn:
            await conn.execute("UPDATE public.tracks SET download_status=$1,file_path=COALESCE($2,file_path),format=COALESCE($3,format),bit_depth=COALESCE($4,bit_depth),sample_rate=COALESCE($5,sample_rate) WHERE id=$6", status, file_path, format, bit_depth, sample_rate, track_id)

    async def create_sync_run(self, source: str) -> int:
        async with self._pool().acquire() as conn:
            return await conn.fetchval("INSERT INTO public.sync_runs(source,started_at) VALUES($1,$2) RETURNING id", source, datetime.now().isoformat())

    async def complete_sync_run(self, run_id: int, albums_found: int, albums_new: int, albums_removed: int, albums_downloaded: int) -> None:
        async with self._pool().acquire() as conn:
            await conn.execute("UPDATE public.sync_runs SET completed_at=$1,albums_found=$2,albums_new=$3,albums_removed=$4,albums_downloaded=$5,status='complete' WHERE id=$6", datetime.now().isoformat(), albums_found, albums_new, albums_removed, albums_downloaded, run_id)

    async def fail_sync_run(self, run_id: int) -> None:
        async with self._pool().acquire() as conn:
            await conn.execute("UPDATE public.sync_runs SET completed_at=$1,status='failed' WHERE id=$2 AND status='running'", datetime.now().isoformat(), run_id)

    async def interrupt_sync_run(self, run_id: int) -> bool:
        async with self._pool().acquire() as conn:
            result = await conn.execute("UPDATE public.sync_runs SET completed_at=$1,status='interrupted' WHERE id=$2 AND status='running'", datetime.now().isoformat(), run_id)
            return int(result.split()[-1]) > 0

    async def interrupt_running_sync_runs(self) -> int:
        async with self._pool().acquire() as conn:
            result = await conn.execute("UPDATE public.sync_runs SET completed_at=$1,status='interrupted' WHERE status='running'", datetime.now().isoformat())
            return int(result.split()[-1])

    async def get_sync_history(self, source: str, limit: int = 10) -> list[dict]:
        async with self._pool().acquire() as conn:
            rows = await conn.fetch("SELECT * FROM public.sync_runs WHERE source=$1 ORDER BY started_at DESC LIMIT $2", source, limit)
            return [dict(row) for row in rows]

    async def reset_library(self) -> None:
        async with self._pool().acquire() as conn:
            async with conn.transaction():
                await conn.execute("DELETE FROM public.tracks")
                await conn.execute("DELETE FROM public.albums")
                await conn.execute("DELETE FROM public.sync_runs")

    async def get_config(self, key: str) -> str | None:
        async with self._pool().acquire() as conn:
            return await conn.fetchval("SELECT value FROM public.config WHERE key=$1", key)

    async def set_config(self, key: str, value: str) -> None:
        await self.set_config_batch({key: value})

    async def set_config_batch(self, updates: dict[str, str]) -> None:
        if not updates:
            return
        now = datetime.now().isoformat()
        async with self._pool().acquire() as conn:
            async with conn.transaction():
                await conn.executemany(
                    "INSERT INTO public.config(key,value,updated_at) VALUES($1,$2,$3) ON CONFLICT(key) DO UPDATE SET value=EXCLUDED.value,updated_at=EXCLUDED.updated_at",
                    [(key, str(value), now) for key, value in updates.items()],
                )

    async def get_all_config(self) -> dict[str, str]:
        async with self._pool().acquire() as conn:
            rows = await conn.fetch("SELECT key,value FROM public.config")
            return {row["key"]: row["value"] for row in rows}
