"""Tests for recursive folder scanning and change detection."""

from pathlib import Path

from sqlalchemy import select

from compactarr.config import AppConfig
from compactarr.db.models import FileStatus, MediaFile
from compactarr.db.session import create_db_engine, create_session_factory, init_db
from compactarr.pipeline.scanner import scan_libraries
from compactarr.pipeline.scheduler import cleanup_orphaned_temp_files


def _make_config(lib_dir: Path) -> AppConfig:
    return AppConfig.model_validate(
        {
            "library": [
                {
                    "name": "tv",
                    "path": str(lib_dir),
                    "profile": {"vid": "v1", "snd": "s1", "sub": "sub1"},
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


async def test_scanner_discovers_and_tracks_size_changes(tmp_path: Path):
    lib_dir = tmp_path / "tv"
    (lib_dir / "Show" / "Season 1").mkdir(parents=True)
    ep1 = lib_dir / "Show" / "Season 1" / "ep1.mkv"
    ep1.write_bytes(b"video-bytes-1")
    ignored = lib_dir / "Show" / "poster.jpg"
    ignored.write_bytes(b"jpg")

    cfg = _make_config(lib_dir)
    engine = create_db_engine(":memory:")
    await init_db(engine)
    session_factory = create_session_factory(engine)

    # First scan finds ep1.mkv
    queued = await scan_libraries(cfg, session_factory)
    assert queued == 1

    # Second scan with no changes finds 0
    queued_again = await scan_libraries(cfg, session_factory)
    assert queued_again == 0

    # Mark completed, then modify file size -> should re-queue
    async with session_factory() as session:
        row = (await session.execute(select(MediaFile))).scalar_one()
        assert row.status == FileStatus.HEALTH_PENDING.value
        row.status = FileStatus.COMPLETED.value
        await session.commit()

    ep1.write_bytes(b"video-bytes-1-modified-size")
    queued_after_mod = await scan_libraries(cfg, session_factory)
    assert queued_after_mod == 1

    await engine.dispose()


def test_cleanup_orphaned_temp_files(tmp_path: Path):
    lib_dir = tmp_path / "tv"
    lib_dir.mkdir()
    encode_dir = tmp_path / "encode"
    orphan_dir = encode_dir / "deadbeef01234567"
    orphan_dir.mkdir(parents=True)
    (orphan_dir / "partial.mkv").write_bytes(b"partial")

    orphan_lib_tmp = lib_dir / "movie.mkv.compactarr_tmp"
    orphan_lib_tmp.write_bytes(b"incomplete")
    real_file = lib_dir / "movie.mkv"
    real_file.write_bytes(b"keep-me")

    cfg = _make_config(lib_dir)
    cfg.general.encode_dir = encode_dir

    removed = cleanup_orphaned_temp_files(cfg)
    assert removed == 2
    assert not orphan_dir.exists()
    assert not orphan_lib_tmp.exists()
    assert real_file.exists()

    # Preserves orphaned .compactarr_tmp if neither target nor original exists
    lone_tmp = lib_dir / "lost.mkv.compactarr_tmp"
    lone_tmp.write_bytes(b"only-copy")
    assert cleanup_orphaned_temp_files(cfg) == 0
    assert lone_tmp.exists()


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

    cfg = _make_config(lib_dir)
    cfg.general.encode_dir = nested_encode
    engine = create_db_engine(":memory:")
    await init_db(engine)
    session_factory = create_session_factory(engine)

    assert await scan_libraries(cfg, session_factory) == 2

    # Mark ep1 IGNORED and delete ep2 from disk
    async with session_factory() as session:
        rows = {
            r.file_path: r for r in (await session.execute(select(MediaFile))).scalars().all()
        }
        rows[str(ep1)].status = FileStatus.IGNORED.value
        await session.commit()

    ep1.write_bytes(b"v1-modified")
    ep2.unlink()
    assert await scan_libraries(cfg, session_factory) == 0

    async with session_factory() as session:
        rows = {
            r.file_path: r for r in (await session.execute(select(MediaFile))).scalars().all()
        }
        assert str(ep1) in rows and rows[str(ep1)].status == FileStatus.IGNORED.value
        assert str(ep2) not in rows

    await engine.dispose()
