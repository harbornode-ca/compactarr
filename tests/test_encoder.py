"""Tests for the copy-encode-stage-replace pipeline."""

import hashlib
from pathlib import Path

from sqlalchemy import select

from compactarr.config import AppConfig, LibraryProfilesRef
from compactarr.db.models import EncodeHistory, FileStatus, JobLog, MediaFile
from compactarr.db.session import create_db_engine, create_session_factory, init_db
from compactarr.libraries import Library, LibraryRegistry
from compactarr.pipeline import encoder
from compactarr.pipeline.events import EventBus
from compactarr.pipeline.probe import ProbeMetadata


def _probe_json() -> str:
    probe = ProbeMetadata.model_validate(
        {
            "container_format": "mp4",
            "duration_seconds": 100.0,
            "total_bitrate_kbps": 2600,
            "video": {
                "index": 0,
                "codec_name": "h264",
                "width": 1920,
                "height": 1080,
                "bit_rate_kbps": 2400,
                "fps": 24,
                "bit_depth": 8,
            },
            "audio_streams": [
                {
                    "index": 1,
                    "codec_name": "aac",
                    "channels": 2,
                    "language": "eng",
                    "bit_rate_kbps": 128,
                }
            ],
        }
    )
    return probe.model_dump_json()


def _config(library_root: Path, encode_dir: Path) -> AppConfig:
    return AppConfig.model_validate(
        {
            "general": {"encode-dir": str(encode_dir)},
            "audio-profile": [{"name": "s1", "normalized": "no"}],
            "subtitle-profile": [{"name": "sub1"}],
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
            "radarr": [
                {
                    "name": "main",
                    "url": "http://radarr:7878",
                    "api-key": "secret",
                    "path-mappings": [{"remote": "/movies", "local": str(library_root)}],
                    "profile": {"vid": "v1", "snd": "s1", "sub": "sub1"},
                }
            ],
        }
    )


async def _setup(tmp_path: Path):
    library_root = tmp_path / "library"
    encode_dir = tmp_path / "encode"
    library_root.mkdir()
    config = _config(library_root, encode_dir)
    engine = create_db_engine(":memory:")
    await init_db(engine)
    session_factory = create_session_factory(engine)
    library = Library(
        name="lib",
        kind="radarr",
        instance_name="main",
        remote_root="/movies",
        local_root=library_root,
        profiles=LibraryProfilesRef(vid="v1", snd="s1", sub="sub1"),
    )
    registry = LibraryRegistry(config, session_factory, initial_libraries=[library])
    source = library_root / "Show" / "episode.mp4"
    source.parent.mkdir(parents=True)
    source.write_bytes(b"original-video-bytes")
    async with session_factory() as session:
        media = MediaFile(
            library_name="lib",
            file_path=str(source),
            file_size=source.stat().st_size,
            mtime_ns=source.stat().st_mtime_ns,
            status=FileStatus.ENCODING.value,
            matched_video_profile="v1",
            probe_metadata_json=_probe_json(),
        )
        session.add(media)
        await session.commit()
        media_id = media.id
    return source, library_root, encode_dir, config, registry, session_factory, engine, media_id


async def test_encode_reads_source_directly_and_stages_output(tmp_path: Path, monkeypatch):
    (
        source,
        library_root,
        encode_dir,
        config,
        registry,
        session_factory,
        engine,
        media_id,
    ) = await _setup(tmp_path)

    seen_commands = []

    async def fake_run_subprocess(cmd, timeout_seconds=300.0):
        return 0, "", ""

    async def fake_ffmpeg(**kwargs):
        cmd = kwargs["cmd"]
        seen_commands.append(cmd)
        # Input is the library source itself; no copy is made.
        input_index = cmd.index("-i") + 1
        input_path = Path(cmd[input_index])
        assert input_path == source
        assert encode_dir not in input_path.parents
        output_path = Path(cmd[-1])
        assert encode_dir in output_path.parents
        output_path.write_bytes(b"encoded-output-data")
        return 0, ""

    async def fake_verify(ffprobe_path, output_path, expected_duration):
        return True, ""

    monkeypatch.setattr(encoder, "run_subprocess", fake_run_subprocess)
    monkeypatch.setattr(encoder, "_run_ffmpeg_with_progress", fake_ffmpeg)
    monkeypatch.setattr(encoder, "_verify_encoded_output", fake_verify)

    events = []

    class RecordingEventBus(EventBus):
        async def publish(self, event_type, payload):
            events.append((event_type, payload))
            await super().publish(event_type, payload)

    await encoder.process_encode(
        media_id, config, registry, session_factory, use_gpu=False, event_bus=RecordingEventBus()
    )
    started = next(payload for event_type, payload in events if event_type == "encode_started")
    assert started["use_gpu"] is False

    final_path = library_root / "Show" / "episode.mkv"
    assert len(seen_commands) == 1
    assert final_path.exists()
    assert final_path.read_bytes() == b"encoded-output-data"
    assert not source.exists()
    assert not (library_root / "Show" / "episode.mkv.compactarr_tmp").exists()
    assert list(encode_dir.iterdir()) == []

    async with session_factory() as session:
        media = await session.get(MediaFile, media_id)
        assert media.status == FileStatus.COMPLETED.value
        assert media.file_path == str(final_path)
        assert media.content_hash == hashlib.sha256(b"encoded-output-data").hexdigest()
        assert media.arr_refresh_pending is True
        history = (await session.execute(select(EncodeHistory))).scalar_one()
        assert history.output_path == str(final_path)
        assert history.original_size_bytes == len(b"original-video-bytes")
        assert history.new_size_bytes == len(b"encoded-output-data")
    await engine.dispose()


async def test_encode_copies_source_when_copy_before_encode_enabled(tmp_path: Path, monkeypatch):
    (
        source,
        library_root,
        encode_dir,
        config,
        registry,
        session_factory,
        engine,
        media_id,
    ) = await _setup(tmp_path)
    config.general.copy_before_encode = True

    async def fake_run_subprocess(cmd, timeout_seconds=300.0):
        return 0, "", ""

    async def fake_ffmpeg(**kwargs):
        cmd = kwargs["cmd"]
        input_path = Path(cmd[cmd.index("-i") + 1])
        assert encode_dir in input_path.parents
        assert input_path.read_bytes() == b"original-video-bytes"
        output_path = Path(cmd[-1])
        output_path.write_bytes(b"encoded-output-data")
        return 0, ""

    async def fake_verify(ffprobe_path, output_path, expected_duration):
        return True, ""

    monkeypatch.setattr(encoder, "run_subprocess", fake_run_subprocess)
    monkeypatch.setattr(encoder, "_run_ffmpeg_with_progress", fake_ffmpeg)
    monkeypatch.setattr(encoder, "_verify_encoded_output", fake_verify)

    await encoder.process_encode(
        media_id, config, registry, session_factory, use_gpu=False
    )

    final_path = library_root / "Show" / "episode.mkv"
    assert final_path.read_bytes() == b"encoded-output-data"
    assert not source.exists()
    assert list(encode_dir.iterdir()) == []
    await engine.dispose()


async def test_encode_aborts_when_source_changes_mid_encode(tmp_path: Path, monkeypatch):
    (
        source,
        library_root,
        encode_dir,
        config,
        registry,
        session_factory,
        engine,
        media_id,
    ) = await _setup(tmp_path)

    async def fake_run_subprocess(cmd, timeout_seconds=300.0):
        return 0, "", ""

    async def fake_ffmpeg(**kwargs):
        output_path = Path(kwargs["cmd"][-1])
        output_path.write_bytes(b"encoded-output-data")
        source.write_bytes(b"new-file-replaced-during-encode")
        return 0, ""

    async def fake_verify(ffprobe_path, output_path, expected_duration):
        return True, ""

    monkeypatch.setattr(encoder, "run_subprocess", fake_run_subprocess)
    monkeypatch.setattr(encoder, "_run_ffmpeg_with_progress", fake_ffmpeg)
    monkeypatch.setattr(encoder, "_verify_encoded_output", fake_verify)

    await encoder.process_encode(
        media_id, config, registry, session_factory, use_gpu=False
    )

    assert source.read_bytes() == b"new-file-replaced-during-encode"
    assert not (library_root / "Show" / "episode.mkv").exists()
    assert list(encode_dir.iterdir()) == []
    async with session_factory() as session:
        media = await session.get(MediaFile, media_id)
        assert media.status == FileStatus.ENCODE_FAILED.value
        # Stale probe data is cleared and no encode retry is consumed; Retry will
        # send the item back through the health check.
        assert media.probe_metadata_json is None
        assert media.matched_video_profile is None
        assert media.projected_size_bytes is None
        assert media.encode_retries == 0
        assert media.next_retry_at is None
        assert media.last_error and "changed during encoding" in media.last_error
        assert await session.scalar(select(EncodeHistory)) is None
        log = (await session.execute(select(JobLog))).scalar_one()
        assert "changed during encoding" in log.stderr_tail
    await engine.dispose()
