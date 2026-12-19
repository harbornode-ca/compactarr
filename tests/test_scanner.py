"""Tests for directory-first scanning, change detection, and hash matching."""

import hashlib
import os
from pathlib import Path

from sqlalchemy import select

from compactarr.config import AppConfig, LibraryProfilesRef
from compactarr.db.models import FileStatus, LibraryDirectory, MediaFile
from compactarr.db.session import create_db_engine, create_session_factory, init_db
from compactarr.libraries import Library, LibraryRegistry
from compactarr.pipeline.scanner import scan_libraries
from compactarr.pipeline.scheduler import cleanup_orphaned_temp_files


def _make_config() -> AppConfig:
    return AppConfig.model_validate(
        {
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


def _make_registry(config: AppConfig, lib_dir: Path, session_factory) -> LibraryRegistry:
    library = Library(
        name="tv",
        kind="radarr",
        instance_name="main",
        remote_root="/tv",
        local_root=lib_dir,
        profiles=LibraryProfilesRef(vid="v1", snd="s1", sub="sub1"),
    )
    return LibraryRegistry(
        config, session_factory, initial_libraries=[library]
    )


async def _setup(tmp_path: Path):
    lib_dir = tmp_path / "tv"
    lib_dir.mkdir(parents=True, exist_ok=True)
    config = _make_config()
    engine = create_db_engine(":memory:")
    await init_db(engine)
    session_factory = create_session_factory(engine)
    registry = _make_registry(config, lib_dir, session_factory)
    return lib_dir, config, registry, engine, session_factory


def _sha(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


async def test_scanner_discovers_and_tracks_size_changes(tmp_path: Path):
    lib_dir, config, registry, engine, session_factory = await _setup(tmp_path)
    (lib_dir / "Show" / "Season 1").mkdir(parents=True)
    ep1 = lib_dir / "Show" / "Season 1" / "ep1.mkv"
    ep1.write_bytes(b"video-bytes-1")
    (lib_dir / "Show" / "poster.jpg").write_bytes(b"jpg")

    queued = await scan_libraries(config, registry, session_factory)
    assert queued == 1
    assert await scan_libraries(config, registry, session_factory) == 0

    async with session_factory() as session:
        row = (await session.execute(select(MediaFile))).scalar_one()
        assert row.status == FileStatus.FILE_PENDING.value
        dirs = (await session.execute(select(LibraryDirectory))).scalars().all()
        assert {Path(d.path).name for d in dirs} >= {"tv", "Show", "Season 1"}
        row.status = FileStatus.COMPLETED.value
        await session.commit()

    ep1.write_bytes(b"video-bytes-1-modified-size")
    assert await scan_libraries(config, registry, session_factory) == 1

    async with session_factory() as session:
        row = (await session.execute(select(MediaFile))).scalar_one()
        assert row.status == FileStatus.FILE_PENDING.value
    await engine.dispose()


async def test_same_size_name_change_matches_processed_hash(tmp_path: Path):
    lib_dir, config, registry, engine, session_factory = await _setup(tmp_path)
    old = lib_dir / "episode-old.mkv"
    payload = b"processed-content"
    old.write_bytes(payload)

    await scan_libraries(config, registry, session_factory)
    async with session_factory() as session:
        row = (await session.execute(select(MediaFile))).scalar_one()
        row.status = FileStatus.COMPLETED.value
        row.content_hash = _sha(payload)
        await session.commit()
        row_id = row.id

    old.unlink()
    new = lib_dir / "episode-new.mkv"
    new.write_bytes(payload)
    assert await scan_libraries(config, registry, session_factory) == 0

    async with session_factory() as session:
        rows = (await session.execute(select(MediaFile))).scalars().all()
        assert len(rows) == 1
        assert rows[0].id == row_id
        assert rows[0].file_path == str(new)
        assert rows[0].status == FileStatus.COMPLETED.value
    await engine.dispose()


async def test_same_size_duplicate_path_not_queued(tmp_path: Path):
    lib_dir, config, registry, engine, session_factory = await _setup(tmp_path)
    original = lib_dir / "episode.mkv"
    payload = b"duplicate-content"
    original.write_bytes(payload)
    await scan_libraries(config, registry, session_factory)
    async with session_factory() as session:
        row = (await session.execute(select(MediaFile))).scalar_one()
        row.status = FileStatus.COMPLETED.value
        row.content_hash = _sha(payload)
        await session.commit()

    duplicate = lib_dir / "episode-copy.mkv"
    duplicate.write_bytes(payload)
    assert await scan_libraries(config, registry, session_factory) == 0
    async with session_factory() as session:
        rows = (await session.execute(select(MediaFile))).scalars().all()
        assert len(rows) == 2
        dup = next(r for r in rows if r.file_path == str(duplicate))
        assert dup.status == FileStatus.COMPLETED.value
    await engine.dispose()


async def test_same_size_mtime_change_checks_hash(tmp_path: Path):
    lib_dir, config, registry, engine, session_factory = await _setup(tmp_path)
    ep = lib_dir / "episode.mkv"
    payload = b"stable-content"
    ep.write_bytes(payload)
    await scan_libraries(config, registry, session_factory)
    async with session_factory() as session:
        row = (await session.execute(select(MediaFile))).scalar_one()
        row.status = FileStatus.COMPLETED.value
        row.content_hash = _sha(payload)
        await session.commit()

    stat = ep.stat()
    os.utime(ep, ns=(stat.st_atime_ns, stat.st_mtime_ns + 5_000_000_000))
    assert await scan_libraries(config, registry, session_factory) == 0
    async with session_factory() as session:
        row = (await session.execute(select(MediaFile))).scalar_one()
        assert row.mtime_ns == ep.stat().st_mtime_ns
        assert row.status == FileStatus.COMPLETED.value

    new_payload = b"different-cont"  # same length as b"stable-content"
    assert len(new_payload) == len(payload)
    ep.write_bytes(new_payload)
    assert await scan_libraries(config, registry, session_factory) == 1
    async with session_factory() as session:
        row = (await session.execute(select(MediaFile))).scalar_one()
        assert row.status == FileStatus.FILE_PENDING.value
    await engine.dispose()


async def test_cleanup_recovers_or_removes_temp_files(tmp_path: Path):
    lib_dir, config, registry, engine, _session_factory = await _setup(tmp_path)
    encode_dir = tmp_path / "encode"
    (encode_dir / "deadbeef01234567").mkdir(parents=True)
    (encode_dir / "deadbeef01234567" / "partial.mkv").write_bytes(b"partial")
    config.general.encode_dir = encode_dir

    stale_tmp = lib_dir / "movie.mkv.compactarr_tmp"
    stale_tmp.write_bytes(b"incomplete")
    real_file = lib_dir / "movie.mkv"
    real_file.write_bytes(b"keep-me")
    assert cleanup_orphaned_temp_files(config, registry) == 2
    assert not (encode_dir / "deadbeef01234567").exists()
    assert not stale_tmp.exists()
    assert real_file.exists()

    # A lone staged copy after crash is recovered to its target filename.
    lone_tmp = lib_dir / "lost.mkv.compactarr_tmp"
    lone_tmp.write_bytes(b"only-copy")
    assert cleanup_orphaned_temp_files(config, registry) == 1
    assert not lone_tmp.exists()
    assert (lib_dir / "lost.mkv").read_bytes() == b"only-copy"
    await engine.dispose()


async def test_scanner_sticky_ignored_prune_and_exclude_nested(tmp_path: Path):
    lib_dir = tmp_path / "tv"
    lib_dir.mkdir()
    nested_encode = lib_dir / "_encode"
    nested_encode.mkdir()
    (nested_encode / "in_progress.mkv").write_bytes(b"temp")
    ep1 = lib_dir / "ep1.mkv"
    ep1.write_bytes(b"v1")
    ep2 = lib_dir / "ep2.mkv"
    ep2.write_bytes(b"v2")

    config = _make_config()
    config.general.encode_dir = nested_encode
    engine = create_db_engine(":memory:")
    await init_db(engine)
    session_factory = create_session_factory(engine)
    registry = _make_registry(config, lib_dir, session_factory)

    assert await scan_libraries(config, registry, session_factory) == 2
    async with session_factory() as session:
        rows = {
            r.file_path: r for r in (await session.execute(select(MediaFile))).scalars().all()
        }
        rows[str(ep1)].status = FileStatus.IGNORED.value
        await session.commit()

    ep1.write_bytes(b"v1-modified")
    ep2.unlink()
    assert await scan_libraries(config, registry, session_factory) == 0
    async with session_factory() as session:
        rows = {
            r.file_path: r for r in (await session.execute(select(MediaFile))).scalars().all()
        }
        assert str(ep1) in rows and rows[str(ep1)].status == FileStatus.IGNORED.value
        assert str(ep2) not in rows
    await engine.dispose()
