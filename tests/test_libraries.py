"""Tests for API-managed libraries, path mappings, arr clients, and refresh retries."""

import json
from datetime import UTC, datetime, timedelta
from pathlib import Path

import httpx
from sqlalchemy import select

from compactarr.arr import ArrClient
from compactarr.config import AppConfig, PathMapping
from compactarr.db.models import EncodeHistory, FileStatus, MediaFile
from compactarr.db.session import create_db_engine, create_session_factory, init_db
from compactarr.libraries import (
    LibraryRegistry,
    map_local_to_remote,
    map_remote_to_local,
    reconcile_library_records,
)
from compactarr.pipeline.arr_refresh import process_due_arr_refreshes


def _config(lib_dir: Path) -> AppConfig:
    return AppConfig.model_validate(
        {
            "sonarr": [
                {
                    "name": "main",
                    "url": "http://sonarr:8989",
                    "api-key": "sonarr-key",
                    "path-mappings": [{"remote": "/tv", "local": str(lib_dir)}],
                    "profile": {"vid": "v1", "snd": "s1", "sub": "sub1"},
                    "root-folders": [
                        {"path": "/tv", "name": "tv", "profile": {"vid": ["v1"]}}
                    ],
                }
            ],
            "radarr": [
                {
                    "name": "main",
                    "url": "http://radarr:7878",
                    "api-key": "radarr-key",
                    "path-mappings": [{"remote": "/movies", "local": str(lib_dir)}],
                    "profile": {"vid": "v1", "snd": "s1", "sub": "sub1"},
                    "root-folders": [{"path": "/movies", "name": "movies"}],
                }
            ],
            "video-profile": [
                {
                    "name": "v1",
                    "max-height": 1080,
                    "max-width": 1920,
                    "target-kbps": 3000,
                    "kbps-type": "vbr",
                    "framerate": 24,
                    "vid-codec": "hevc",
                    "vid-ext": "mkv",
                }
            ],
            "audio-profile": [{"name": "s1"}],
            "subtitle-profile": [{"name": "sub1"}],
        }
    )


def test_path_mappings_longest_prefix_and_reverse(tmp_path: Path):
    mappings = [
        PathMapping(remote="/tv", local=str(tmp_path / "tv")),
        PathMapping(remote="/tv/kids", local=str(tmp_path / "kids")),
    ]
    assert map_remote_to_local("/tv/Show/ep.mkv", mappings) == tmp_path / "tv" / "Show" / "ep.mkv"
    assert map_remote_to_local("/tv/kids/Show/ep.mkv", mappings) == (
        tmp_path / "kids" / "Show" / "ep.mkv"
    )
    assert map_remote_to_local("/other/file.mkv", mappings) == Path("/other/file.mkv")

    remote = map_local_to_remote(
        tmp_path / "tv",
        "/tv",
        mappings,
        tmp_path / "tv" / "Show" / "ep.mkv",
    )
    assert remote == "/tv/Show/ep.mkv"


def _rootfolder_transport(roots_by_host: dict[str, list[dict]] | None = None, fail=False):
    def handler(request: httpx.Request) -> httpx.Response:
        if fail:
            return httpx.Response(500, json={"message": "offline"})
        if request.url.path == "/api/v3/rootfolder":
            host = request.url.host
            return httpx.Response(200, json=(roots_by_host or {}).get(host, []))
        return httpx.Response(404)

    return httpx.MockTransport(handler)


async def test_registry_refresh_cache_and_failure_fallback(tmp_path: Path):
    tv_dir = tmp_path / "tv"
    movies_dir = tmp_path / "movies"
    tv_dir.mkdir()
    movies_dir.mkdir()
    config = _config(tv_dir)
    # Radarr mapping points at the same local dir for test simplicity.
    config.radarr[0].path_mappings[0].local = str(movies_dir)
    transport = _rootfolder_transport(
        {
            "sonarr": [{"id": 1, "path": "/tv"}],
            "radarr": [{"id": 2, "path": "/movies"}],
        }
    )
    engine = create_db_engine(":memory:")
    await init_db(engine)
    session_factory = create_session_factory(engine)
    registry = LibraryRegistry(config, session_factory, transport=transport)
    await registry.refresh()
    names = {lib.name for lib in registry.list()}
    assert names == {"tv", "movies"}
    tv_lib = registry.get("tv")
    assert tv_lib is not None
    assert tv_lib.profiles.vid == ["v1"]
    assert tv_lib.local_root == tv_dir

    # New registry can load cache without network; failed refresh keeps cached libraries.
    cached = LibraryRegistry(config, session_factory, transport=_rootfolder_transport(fail=True))
    await cached.load_cached()
    assert {lib.name for lib in cached.list()} == names
    await cached.refresh()
    assert {lib.name for lib in cached.list()} == names
    assert cached.last_sync_error and "sonarr/main" in cached.last_sync_error

    # Missing local mapped directory produces a visible error.
    config.radarr[0].path_mappings[0].local = str(tmp_path / "missing")
    await registry.refresh()
    assert any("missing local directory" in err for err in registry.errors)
    await engine.dispose()


async def test_reconcile_rekeys_and_ignores_removed_library_rows(tmp_path: Path):
    tv_dir = tmp_path / "tv"
    tv_dir.mkdir()
    config = _config(tv_dir)
    transport = _rootfolder_transport({"sonarr": [{"id": 1, "path": "/tv"}]})
    engine = create_db_engine(":memory:")
    await init_db(engine)
    session_factory = create_session_factory(engine)
    registry = LibraryRegistry(config, session_factory, transport=transport)
    await registry.refresh()

    inside = tv_dir / "Show" / "ep.mkv"
    outside = tmp_path / "elsewhere" / "old.mkv"
    async with session_factory() as session:
        row = MediaFile(
            library_name="oldlib",
            file_path=str(inside),
            file_size=10,
            mtime_ns=1,
            status=FileStatus.COMPLETED.value,
        )
        gone = MediaFile(
            library_name="oldlib",
            file_path=str(outside),
            file_size=10,
            mtime_ns=1,
            status=FileStatus.ENCODE_PENDING.value,
        )
        session.add_all([row, gone])
        await session.flush()
        session.add(
            EncodeHistory(
                media_file_id=row.id,
                library_name="oldlib",
                original_path=str(inside),
                output_path=str(inside),
                video_profile="v1",
                original_size_bytes=10,
                new_size_bytes=10,
                space_saved_bytes=0,
                duration_seconds=1.0,
                encoder_used="test",
            )
        )
        await session.commit()
        gone_id = gone.id

    updated = await reconcile_library_records(registry, session_factory)
    assert updated == 1
    async with session_factory() as session:
        rows = (await session.execute(select(MediaFile))).scalars().all()
        inside_row = next(r for r in rows if r.file_path == str(inside))
        assert inside_row.library_name == "tv"
        history = (await session.execute(select(EncodeHistory))).scalar_one()
        assert history.library_name == "tv"
        gone_row = await session.get(MediaFile, gone_id)
        assert gone_row.status == FileStatus.IGNORED.value
    await engine.dispose()


def _rescan_transport(seen: list[tuple[str, str, dict | None]]) -> httpx.MockTransport:
    def handler(request: httpx.Request) -> httpx.Response:
        body = None
        if request.content:
            body = json.loads(request.content)
        seen.append((request.url.host, request.url.path, body))
        if request.url.path == "/api/v3/movie":
            return httpx.Response(200, json=[{"id": 4, "path": "/movies/A"}])
        if request.url.path == "/api/v3/moviefile":
            # Current Radarr rejects an unfiltered request.
            if request.url.params.get("movieId") != "4":
                return httpx.Response(
                    400, json={"message": "movieId or movieFileIds must be provided"}
                )
            return httpx.Response(200, json=[{"path": "/movies/A.mkv", "movieId": 4, "id": 40}])
        if request.url.path == "/api/v3/series":
            return httpx.Response(200, json=[{"id": 7, "path": "/tv/Show"}])
        if request.url.path == "/api/v3/episodefile":
            # Current Sonarr rejects an unfiltered request.
            if request.url.params.get("seriesId") != "7":
                return httpx.Response(
                    400, json={"message": "seriesId or episodeFileIds must be provided"}
                )
            return httpx.Response(
                200, json=[{"path": "/tv/Show/ep.mkv", "seriesId": 7, "id": 70}]
            )
        if request.url.path == "/api/v3/episode":
            return httpx.Response(
                200,
                json=[
                    {"id": 71, "episodeFileId": 70},
                    {"id": 72, "episodeFileId": 70},
                    {"id": 73, "episodeFileId": 99},
                ],
            )
        if request.url.path == "/api/v3/history/movie":
            if request.url.params.get("movieId") != "4":
                return httpx.Response(404)
            return httpx.Response(
                200,
                json=[
                    {"id": 102, "eventType": "downloadFolderImported", "downloadId": "dl-movie"},
                    {"id": 101, "eventType": "grabbed", "downloadId": "dl-movie"},
                    {"id": 99, "eventType": "grabbed", "downloadId": "dl-old"},
                ],
            )
        if request.url.path == "/api/v3/history/series":
            if request.url.params.get("seriesId") != "7":
                return httpx.Response(404)
            return httpx.Response(
                200,
                json=[
                    {
                        "id": 203,
                        "episodeId": 71,
                        "eventType": "downloadFolderImported",
                        "downloadId": "dl-pack",
                    },
                    {
                        "id": 202,
                        "episodeId": 72,
                        "eventType": "downloadFolderImported",
                        "downloadId": "dl-pack",
                    },
                    {
                        "id": 201,
                        "episodeId": 71,
                        "eventType": "grabbed",
                        "downloadId": "dl-pack",
                    },
                    {
                        "id": 201,
                        "episodeId": 72,
                        "eventType": "grabbed",
                        "downloadId": "dl-pack",
                    },
                    {
                        "id": 199,
                        "episodeId": 73,
                        "eventType": "grabbed",
                        "downloadId": "dl-other",
                    },
                ],
            )
        if request.url.path.startswith("/api/v3/history/failed/"):
            if request.method == "POST":
                return httpx.Response(200)
            return httpx.Response(405)
        if request.url.path in {"/api/v3/moviefile/40", "/api/v3/episodefile/70"}:
            if request.method == "DELETE":
                return httpx.Response(200)
            return httpx.Response(405)
        if request.url.path == "/api/v3/command":
            return httpx.Response(201, json={"id": 1, "status": "queued"})
        return httpx.Response(404)

    return httpx.MockTransport(handler)


async def test_arr_client_rescans_radarr_and_sonarr():
    seen: list[tuple[str, str, dict | None]] = []
    transport = _rescan_transport(seen)
    radarr = ArrClient("radarr", "http://radarr:7878", "key", transport=transport)
    await radarr.rescan_file("/movies/A.mkv")
    assert ("radarr", "/api/v3/command", {"name": "RescanMovie", "movieId": 4}) in seen

    seen.clear()
    sonarr = ArrClient("sonarr", "http://sonarr:8989", "key", transport=transport)
    await sonarr.rescan_file("/tv/Show/ep.mkv")
    # The mock rejects an unfiltered episodefile request, so a posted command proves
    # the lookup used the required seriesId filter.
    assert ("sonarr", "/api/v3/command", {"name": "RescanSeries", "seriesId": 7}) in seen


async def test_arr_client_refreshes_and_redownloads():
    seen: list[tuple[str, str, dict | None]] = []
    transport = _rescan_transport(seen)
    radarr = ArrClient("radarr", "http://radarr:7878", "key", transport=transport)
    sonarr = ArrClient("sonarr", "http://sonarr:8989", "key", transport=transport)

    await radarr.refresh_item("/movies/A.mkv")
    assert ("radarr", "/api/v3/command", {"name": "RefreshMovie", "movieIds": [4]}) in seen
    await sonarr.refresh_item("/tv/Show/ep.mkv")
    assert ("sonarr", "/api/v3/command", {"name": "RefreshSeries", "seriesId": 7}) in seen

    seen.clear()
    await radarr.remove_and_redownload("/movies/A.mkv")
    radarr_paths = [path for host, path, _ in seen if host == "radarr"]
    blocklist_idx = radarr_paths.index("/api/v3/history/failed/101")
    delete_idx = radarr_paths.index("/api/v3/moviefile/40")
    search_idx = radarr_paths.index("/api/v3/command")
    assert blocklist_idx < delete_idx < search_idx
    assert ("radarr", "/api/v3/history/failed/99", None) not in seen
    assert ("radarr", "/api/v3/command", {"name": "MoviesSearch", "movieIds": [4]}) in seen

    seen.clear()
    await sonarr.remove_and_redownload("/tv/Show/ep.mkv")
    sonarr_paths = [path for host, path, _ in seen if host == "sonarr"]
    assert sonarr_paths.count("/api/v3/history/failed/201") == 1
    assert "/api/v3/history/failed/199" not in sonarr_paths
    blocklist_idx = sonarr_paths.index("/api/v3/history/failed/201")
    delete_idx = sonarr_paths.index("/api/v3/episodefile/70")
    search_idx = sonarr_paths.index("/api/v3/command")
    assert blocklist_idx < delete_idx < search_idx
    assert (
        "sonarr",
        "/api/v3/command",
        {"name": "EpisodeSearch", "episodeIds": [71, 72]},
    ) in seen


async def test_arr_client_redownload_without_grabbed_history():
    seen: list[tuple[str, str, dict | None]] = []

    def handler(request: httpx.Request) -> httpx.Response:
        body = json.loads(request.content) if request.content else None
        seen.append((request.url.host, request.url.path, body))
        if request.url.path == "/api/v3/movie":
            return httpx.Response(200, json=[{"id": 4, "path": "/movies/A"}])
        if request.url.path == "/api/v3/moviefile":
            return httpx.Response(200, json=[{"path": "/movies/A.mkv", "movieId": 4, "id": 40}])
        if request.url.path == "/api/v3/history/movie":
            return httpx.Response(200, json=[])
        if request.url.path == "/api/v3/moviefile/40" and request.method == "DELETE":
            return httpx.Response(200)
        if request.url.path == "/api/v3/command":
            return httpx.Response(201, json={"id": 1, "status": "queued"})
        return httpx.Response(404)

    radarr = ArrClient(
        "radarr", "http://radarr:7878", "key", transport=httpx.MockTransport(handler)
    )
    res = await radarr.remove_and_redownload("/movies/A.mkv")
    assert res["blocklisted_history_ids"] == []
    assert ("radarr", "/api/v3/moviefile/40", None) in seen
    assert ("radarr", "/api/v3/command", {"name": "MoviesSearch", "movieIds": [4]}) in seen


async def test_arr_client_redownload_without_delete_skips_file_deletion():
    seen: list[tuple[str, str, dict | None]] = []
    transport = _rescan_transport(seen)
    radarr = ArrClient("radarr", "http://radarr:7878", "key", transport=transport)
    sonarr = ArrClient("sonarr", "http://sonarr:8989", "key", transport=transport)

    result = await radarr.remove_and_redownload("/movies/A.mkv", delete_file=False)
    assert result["deleted_file"] is False
    assert result["blocklisted_history_ids"] == [101]
    radarr_paths = [path for host, path, _ in seen if host == "radarr"]
    assert "/api/v3/history/failed/101" in radarr_paths
    assert "/api/v3/moviefile/40" not in radarr_paths
    assert ("radarr", "/api/v3/command", {"name": "MoviesSearch", "movieIds": [4]}) in seen

    seen.clear()
    result = await sonarr.remove_and_redownload("/tv/Show/ep.mkv", delete_file=False)
    assert result["deleted_file"] is False
    sonarr_paths = [path for host, path, _ in seen if host == "sonarr"]
    assert sonarr_paths.count("/api/v3/history/failed/201") == 1
    assert "/api/v3/episodefile/70" not in sonarr_paths
    assert (
        "sonarr",
        "/api/v3/command",
        {"name": "EpisodeSearch", "episodeIds": [71, 72]},
    ) in seen


async def test_redownload_media_delete_setting_controls_file_and_row(tmp_path: Path):
    from compactarr.pipeline.redownload import remove_and_redownload_media

    media_dir = tmp_path / "movies"
    media_dir.mkdir()
    file_path = media_dir / "A.mkv"
    file_path.write_bytes(b"video")
    (tmp_path / "tv").mkdir()
    config = _config(tmp_path / "tv")
    config.radarr[0].path_mappings[0].local = str(media_dir)
    transport = _rootfolder_transport({"radarr": [{"id": 2, "path": "/movies"}]})
    engine = create_db_engine(":memory:")
    await init_db(engine)
    session_factory = create_session_factory(engine)
    registry = LibraryRegistry(config, session_factory, transport=transport)
    await registry.refresh()
    assert registry.get("movies") is not None

    async with session_factory() as session:
        media = MediaFile(
            library_name="movies",
            file_path=str(file_path),
            file_size=5,
            mtime_ns=1,
            status=FileStatus.ENCODE_FAILED.value,
        )
        session.add(media)
        await session.commit()
        media_id = media.id

    seen: list[tuple[str, str, dict | None]] = []
    registry.transport = _rescan_transport(seen)

    # Overwrite mode: blocklist + search only; file and Failed row are kept.
    config.general.delete_on_redownload = False
    result = await remove_and_redownload_media(media_id, config, registry, session_factory)
    assert result == {"deleted": False}
    assert file_path.exists()
    assert "/api/v3/moviefile/40" not in [path for _, path, _ in seen]
    assert "/api/v3/history/failed/101" in [path for _, path, _ in seen]
    async with session_factory() as session:
        assert await session.get(MediaFile, media_id) is not None

    # Delete mode: file record deleted through arr, local file unlinked, row dropped.
    seen.clear()
    config.general.delete_on_redownload = True
    result = await remove_and_redownload_media(media_id, config, registry, session_factory)
    assert result == {"deleted": True}
    assert not file_path.exists()
    assert "/api/v3/moviefile/40" in [path for _, path, _ in seen]
    async with session_factory() as session:
        assert await session.get(MediaFile, media_id) is None

    await engine.dispose()


async def test_arr_refresh_retry_success_and_failure(tmp_path: Path):
    media_dir = tmp_path / "movies"
    media_dir.mkdir()
    file_path = media_dir / "A.mkv"
    file_path.write_bytes(b"video")
    config = _config(tmp_path / "tv")
    (tmp_path / "tv").mkdir()
    config.radarr[0].path_mappings[0].local = str(media_dir)
    transport = _rootfolder_transport({"radarr": [{"id": 2, "path": "/movies"}]})
    engine = create_db_engine(":memory:")
    await init_db(engine)
    session_factory = create_session_factory(engine)
    registry = LibraryRegistry(config, session_factory, transport=transport)
    await registry.refresh()
    assert registry.get("movies") is not None
    async with session_factory() as session:
        media = MediaFile(
            library_name="movies",
            file_path=str(file_path),
            file_size=5,
            mtime_ns=1,
            status=FileStatus.COMPLETED.value,
            arr_refresh_pending=True,
            arr_refresh_next_at=datetime.now(UTC) - timedelta(seconds=1),
        )
        session.add(media)
        await session.commit()
        media_id = media.id

    seen: list[tuple[str, str, dict | None]] = []
    registry.transport = _rescan_transport(seen)
    processed = await process_due_arr_refreshes(config, registry, session_factory)
    assert processed == 1
    assert any(item[2] == {"name": "RescanMovie", "movieId": 4} for item in seen)
    async with session_factory() as session:
        media = await session.get(MediaFile, media_id)
        assert media.arr_refresh_pending is False
        assert media.arr_refresh_attempts == 0
        assert media.arr_refresh_error is None

    # Failure path increments attempts and schedules retry.
    async with session_factory() as session:
        media = await session.get(MediaFile, media_id)
        media.arr_refresh_pending = True
        media.arr_refresh_next_at = datetime.now(UTC) - timedelta(seconds=1)
        await session.commit()
    registry.transport = _rootfolder_transport(fail=True)
    assert await process_due_arr_refreshes(config, registry, session_factory) == 1
    async with session_factory() as session:
        media = await session.get(MediaFile, media_id)
        assert media.arr_refresh_pending is True
        assert media.arr_refresh_attempts == 1
        assert media.arr_refresh_error
        assert media.arr_refresh_next_at is not None
    await engine.dispose()


async def test_arr_refresh_gives_up_after_three_attempts_with_full_refresh(tmp_path: Path):
    media_dir = tmp_path / "movies"
    media_dir.mkdir()
    file_path = media_dir / "A.mkv"
    file_path.write_bytes(b"video")
    config = _config(tmp_path / "tv")
    (tmp_path / "tv").mkdir()
    config.radarr[0].path_mappings[0].local = str(media_dir)
    transport = _rootfolder_transport({"radarr": [{"id": 2, "path": "/movies"}]})
    engine = create_db_engine(":memory:")
    await init_db(engine)
    session_factory = create_session_factory(engine)
    registry = LibraryRegistry(config, session_factory, transport=transport)
    await registry.refresh()
    async with session_factory() as session:
        media = MediaFile(
            library_name="movies",
            file_path=str(file_path),
            file_size=5,
            mtime_ns=1,
            status=FileStatus.COMPLETED.value,
            arr_refresh_pending=True,
            arr_refresh_attempts=2,
            arr_refresh_next_at=datetime.now(UTC) - timedelta(seconds=1),
        )
        session.add(media)
        await session.commit()
        media_id = media.id

    commands: list[dict | None] = []

    def handler(request: httpx.Request) -> httpx.Response:
        body = json.loads(request.content) if request.content else None
        if request.url.path == "/api/v3/movie":
            return httpx.Response(200, json=[{"id": 4, "path": "/movies/A"}])
        if request.url.path == "/api/v3/moviefile":
            return httpx.Response(200, json=[{"path": "/movies/A.mkv", "movieId": 4, "id": 40}])
        if request.url.path == "/api/v3/command":
            commands.append(body)
            if body and body.get("name") == "RescanMovie":
                return httpx.Response(500, json={"message": "offline"})
            return httpx.Response(201, json={"id": 1, "status": "queued"})
        return httpx.Response(404)

    registry.transport = httpx.MockTransport(handler)
    assert await process_due_arr_refreshes(config, registry, session_factory) == 1
    assert {"name": "RefreshMovie", "movieIds": [4]} in commands
    async with session_factory() as session:
        media = await session.get(MediaFile, media_id)
        assert media.arr_refresh_pending is False
        assert media.arr_refresh_attempts == 3
        assert media.arr_refresh_next_at is None
        assert media.arr_refresh_error
    # A fourth run does not pick the item up again.
    assert await process_due_arr_refreshes(config, registry, session_factory) == 0
    await engine.dispose()
