"""Health-check compliance and skip-move behavior."""

from __future__ import annotations

import json
from pathlib import Path
from typing import Any

from sqlalchemy import func, select

from compactarr.config import AppConfig, LibraryProfilesRef
from compactarr.db.models import EncodeHistory, FileStatus, MediaFile
from compactarr.libraries import Library, LibraryRegistry
from compactarr.main import create_app
from compactarr.pipeline import health_check
from compactarr.pipeline.events import EventBus


def _config() -> AppConfig:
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
            "audio-profile": [{"name": "s1", "bitrate-per-ch": 64}],
            "subtitle-profile": [{"name": "sub1"}],
        }
    )


def _probe_payload(
    *,
    codec: str = "hevc",
    video_kbps: int = 2000,
    audio_kbps: int = 96,
    audio_codec: str = "aac",
    languages=("eng",),
    duration: str = "100",
) -> dict[str, Any]:
    streams: list[dict[str, Any]] = [
        {
            "index": 0,
            "codec_type": "video",
            "codec_name": codec,
            "width": 1920,
            "height": 1080,
            "bit_rate": str(video_kbps * 1000),
            "avg_frame_rate": "24/1",
        }
    ]
    for index, language in enumerate(languages, start=1):
        streams.append(
            {
                "index": index,
                "codec_type": "audio",
                "codec_name": audio_codec,
                "channels": 2,
                "bit_rate": str(audio_kbps * 1000),
                "tags": {"language": language},
            }
        )
    return {"format": {"duration": duration, "bit_rate": "2100000"}, "streams": streams}


def _fake_subprocess(payload: dict[str, Any], *, fail_mkvpropedit: bool = False):
    async def fake_run(cmd: list[str], timeout_seconds: float | None = 300.0):
        if any("mkvpropedit" in part for part in cmd):
            if fail_mkvpropedit:
                return 1, "", "mkvpropedit failed"
            return 0, "", ""
        if any("ffprobe" in part for part in cmd):
            return 0, json.dumps(payload), ""
        return 0, "", ""

    return fake_run


async def _run_health_check(
    monkeypatch,
    tmp_path: Path,
    *,
    file_name: str,
    payload: dict[str, Any],
    fail_mkvpropedit: bool = False,
    file_size: int | None = None,
    event_bus: EventBus | None = None,
) -> dict[str, Any]:
    library_root = tmp_path / "library"
    library_root.mkdir(parents=True, exist_ok=True)
    source = library_root / file_name
    if file_size is None:
        source.write_bytes(b"original file")
    else:
        with source.open("wb") as handle:
            handle.truncate(file_size)

    config = _config()
    monkeypatch.setattr(
        health_check,
        "run_subprocess",
        _fake_subprocess(payload, fail_mkvpropedit=fail_mkvpropedit),
    )

    app = create_app(
        config=config,
        db_path=":memory:",
        start_scheduler=False,
        validate_environment=False,
    )
    async with app.router.lifespan_context(app):
        async with app.state.session_factory() as session:
            media = MediaFile(
                library_name="tv",
                file_path=str(source),
                file_size=source.stat().st_size,
                mtime_ns=source.stat().st_mtime_ns,
                status=FileStatus.HEALTH_PENDING.value,
            )
            session.add(media)
            await session.commit()
            media_id = media.id

        registry = LibraryRegistry(
            config,
            app.state.session_factory,
            initial_libraries=[
                Library(
                    name="tv",
                    kind="radarr",
                    instance_name="main",
                    remote_root="/movies",
                    local_root=library_root,
                    profiles=LibraryProfilesRef(vid="v1", snd="s1", sub="sub1"),
                )
            ],
        )
        if event_bus is not None:
            await event_bus.publish(
                "health_started",
                {
                    "media_file_id": media_id,
                    "file_name": file_name,
                    "library_name": "tv",
                    "started_at": 123.0,
                    "stage_label": "Starting",
                    "step": 0,
                    "steps": 0,
                    "percent": 0.0,
                },
            )
        await health_check.process_health_check(
            media_id,
            config,
            registry,
            app.state.session_factory,
            event_bus=event_bus,
        )

        async with app.state.session_factory() as session:
            updated = await session.get(MediaFile, media_id)
            assert updated is not None
            history = (
                await session.execute(
                    select(EncodeHistory).where(EncodeHistory.media_file_id == media_id)
                )
            ).scalars().all()
            return {
                "config": config,
                "media_id": media_id,
                "status": updated.status,
                "health_retries": updated.health_retries,
                "last_error": updated.last_error,
                "final_path": Path(updated.file_path),
                "history": [
                    {"outcome": item.outcome, "output_path": item.output_path}
                    for item in history
                ],
                "history_count": await session.scalar(
                    select(func.count()).select_from(EncodeHistory)
                ),
            }


async def test_health_check_emits_progress_stages(monkeypatch, tmp_path: Path):
    bus = EventBus()
    result = await _run_health_check(
        monkeypatch,
        tmp_path,
        file_name="episode.mkv",
        payload=_probe_payload(),
        event_bus=bus,
    )
    active = bus.active_health[result["media_id"]]
    assert active["started_at"] == 123.0
    assert active["stage_label"] == "Evaluating compliance"
    assert active["step"] == 6
    assert active["steps"] == 6
    assert active["percent"] == 99.0


async def test_non_mkv_is_queued_for_encode_not_skipped(monkeypatch, tmp_path: Path):
    result = await _run_health_check(
        monkeypatch,
        tmp_path,
        file_name="episode.mp4",
        payload=_probe_payload(),
    )

    assert result["status"] == FileStatus.ENCODE_PENDING.value
    assert result["history"] == []
    assert result["final_path"] == tmp_path / "library" / "episode.mp4"
    assert result["final_path"].exists()


async def test_mkvpropedit_failure_marks_health_failed(monkeypatch, tmp_path: Path):
    result = await _run_health_check(
        monkeypatch,
        tmp_path,
        file_name="episode.mkv",
        payload=_probe_payload(),
        fail_mkvpropedit=True,
    )

    assert result["status"] == FileStatus.HEALTH_FAILED.value
    assert result["health_retries"] == 1
    assert result["history"] == []
    assert result["final_path"] == tmp_path / "library" / "episode.mkv"
    assert result["final_path"].exists()


async def test_extra_audio_language_is_not_skipped(monkeypatch, tmp_path: Path):
    result = await _run_health_check(
        monkeypatch,
        tmp_path,
        file_name="episode.mkv",
        payload=_probe_payload(languages=("eng", "fre")),
    )

    assert result["status"] == FileStatus.ENCODE_PENDING.value
    assert result["history"] == []
    assert result["final_path"] == tmp_path / "library" / "episode.mkv"
    assert result["final_path"].exists()


async def test_audio_above_bitrate_cutoff_low_savings_is_skipped(monkeypatch, tmp_path: Path):
    # Projected output is far larger than the tiny source file, so the projected
    # savings is below the Skip Savings Threshold and the aac codec is supported.
    result = await _run_health_check(
        monkeypatch,
        tmp_path,
        file_name="episode.mkv",
        payload=_probe_payload(audio_kbps=200),
    )

    assert result["status"] == FileStatus.SKIPPED_COMPLIANT.value
    assert result["history_count"] == 1
    assert result["history"][0]["outcome"] == "skipped"
    assert "audio re-encode skipped" in result["last_error"]


async def test_unsupported_audio_codec_is_not_skipped(monkeypatch, tmp_path: Path):
    result = await _run_health_check(
        monkeypatch,
        tmp_path,
        file_name="episode.mkv",
        payload=_probe_payload(audio_kbps=200, audio_codec="dts"),
    )

    assert result["status"] == FileStatus.ENCODE_PENDING.value
    assert result["history"] == []
    assert result["final_path"] == tmp_path / "library" / "episode.mkv"
    assert result["final_path"].exists()


async def test_audio_mismatch_with_high_savings_is_not_skipped(monkeypatch, tmp_path: Path):
    # Duration 5s at ~2128 kbps projects ~1.3 MB, well below 5% savings on a 4 MB file.
    result = await _run_health_check(
        monkeypatch,
        tmp_path,
        file_name="episode.mkv",
        payload=_probe_payload(audio_kbps=200, duration="5"),
        file_size=4_000_000,
    )

    assert result["status"] == FileStatus.ENCODE_PENDING.value
    assert result["history"] == []
    assert result["final_path"] == tmp_path / "library" / "episode.mkv"
    assert result["final_path"].exists()


async def test_compliant_mkv_is_skipped_in_place(monkeypatch, tmp_path: Path):
    result = await _run_health_check(
        monkeypatch,
        tmp_path,
        file_name="episode.mkv",
        payload=_probe_payload(),
    )

    assert result["status"] == FileStatus.SKIPPED_COMPLIANT.value
    assert result["history_count"] == 1
    assert result["history"][0]["outcome"] == "skipped"
    assert result["history"][0]["output_path"] == str(tmp_path / "library" / "episode.mkv")
    assert result["final_path"] == tmp_path / "library" / "episode.mkv"
    assert result["final_path"].read_bytes() == b"original file"
