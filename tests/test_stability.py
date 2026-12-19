"""Tests for the pending-until-stable gate in front of the health check queue."""

from datetime import UTC, datetime, timedelta
from pathlib import Path

from sqlalchemy import select, text

from compactarr.config import AppConfig, LibraryProfilesRef
from compactarr.db.models import FileStatus, MediaFile
from compactarr.db.session import create_db_engine, create_session_factory, init_db
from compactarr.libraries import Library, LibraryRegistry
from compactarr.pipeline.scanner import scan_libraries
from compactarr.pipeline.stability import check_pending_files


def _make_config(timeout_minutes: float = 30.0) -> AppConfig:
    return AppConfig.model_validate(
        {
            "general": {
                "stability": {"window-seconds": 5, "timeout-minutes": timeout_minutes},
            },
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


def _registry(config: AppConfig, lib_dir: Path, session_factory) -> LibraryRegistry:
    return LibraryRegistry(
        config,
        session_factory,
        initial_libraries=[
            Library(
                name="tv",
                kind="radarr",
                instance_name="main",
                remote_root="/tv",
                local_root=lib_dir,
                profiles=LibraryProfilesRef(vid="v1", snd="s1", sub="sub1"),
            )
        ],
    )


async def _row(session_factory, path: Path) -> MediaFile:
    async with session_factory() as session:
        return (
            await session.execute(select(MediaFile).where(MediaFile.file_path == str(path)))
        ).scalar_one()


async def test_pending_file_promotes_to_queue_after_window(tmp_path: Path):
    lib_dir = tmp_path / "tv"
    lib_dir.mkdir()
    ep = lib_dir / "ep.mkv"
    ep.write_bytes(b"abc")
    cfg = _make_config()
    engine = create_db_engine(":memory:")
    await init_db(engine)
    session_factory = create_session_factory(engine)
    registry = _registry(cfg, lib_dir, session_factory)

    t0 = datetime.now(UTC)
    await scan_libraries(cfg, registry, session_factory)
    assert (await _row(session_factory, ep)).status == FileStatus.FILE_PENDING.value

    assert await check_pending_files(cfg, session_factory, now=t0 + timedelta(seconds=2)) == (0, 0)
    assert (await _row(session_factory, ep)).status == FileStatus.FILE_PENDING.value

    assert await check_pending_files(cfg, session_factory, now=t0 + timedelta(seconds=6)) == (1, 0)
    assert (await _row(session_factory, ep)).status == FileStatus.HEALTH_PENDING.value

    await engine.dispose()


async def test_size_change_restarts_stability_window(tmp_path: Path):
    lib_dir = tmp_path / "tv"
    lib_dir.mkdir()
    ep = lib_dir / "ep.mkv"
    ep.write_bytes(b"abc")
    cfg = _make_config()
    engine = create_db_engine(":memory:")
    await init_db(engine)
    session_factory = create_session_factory(engine)
    registry = _registry(cfg, lib_dir, session_factory)

    t0 = datetime.now(UTC)
    await scan_libraries(cfg, registry, session_factory)

    ep.write_bytes(b"abcdef")
    assert await check_pending_files(cfg, session_factory, now=t0 + timedelta(seconds=6)) == (0, 0)
    assert await check_pending_files(cfg, session_factory, now=t0 + timedelta(seconds=10)) == (0, 0)
    assert (await _row(session_factory, ep)).status == FileStatus.FILE_PENDING.value

    assert await check_pending_files(cfg, session_factory, now=t0 + timedelta(seconds=12)) == (1, 0)
    assert (await _row(session_factory, ep)).status == FileStatus.HEALTH_PENDING.value

    await engine.dispose()


async def test_file_still_changing_after_timeout_is_failed(tmp_path: Path):
    lib_dir = tmp_path / "tv"
    lib_dir.mkdir()
    ep = lib_dir / "ep.mkv"
    ep.write_bytes(b"abc")
    cfg = _make_config(timeout_minutes=1)
    engine = create_db_engine(":memory:")
    await init_db(engine)
    session_factory = create_session_factory(engine)
    registry = _registry(cfg, lib_dir, session_factory)

    t0 = datetime.now(UTC)
    await scan_libraries(cfg, registry, session_factory)

    ep.write_bytes(b"abcdef")
    assert await check_pending_files(cfg, session_factory, now=t0 + timedelta(seconds=61)) == (0, 1)

    row = await _row(session_factory, ep)
    assert row.status == FileStatus.HEALTH_FAILED.value
    assert row.next_retry_at is None
    assert row.last_error and "kept changing" in row.last_error

    await engine.dispose()


async def test_init_db_moves_existing_queued_files_back_to_pending(tmp_path: Path):
    engine = create_db_engine(tmp_path / "old.db")
    await init_db(engine)
    session_factory = create_session_factory(engine)
    async with session_factory() as session:
        session.add(
            MediaFile(
                library_name="tv",
                file_path="/media/old.mkv",
                file_size=1,
                mtime_ns=1,
                status=FileStatus.HEALTH_PENDING.value,
            )
        )
        await session.commit()

    async with engine.begin() as conn:
        await conn.execute(text("ALTER TABLE media_files DROP COLUMN pending_since"))
        await conn.execute(text("ALTER TABLE media_files DROP COLUMN stable_since"))

    await init_db(engine)

    async with session_factory() as session:
        row = (await session.execute(select(MediaFile))).scalar_one()
    assert row.status == FileStatus.FILE_PENDING.value
    assert row.pending_since is not None

    await engine.dispose()
