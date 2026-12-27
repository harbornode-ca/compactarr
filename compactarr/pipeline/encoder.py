"""Encode worker: loudnorm pass, FFmpeg execution with progress streaming, and wrapping up."""

from __future__ import annotations

import asyncio
import json
import logging
import os
import secrets
import shlex
import shutil
import time
from datetime import UTC, datetime, timedelta
from pathlib import Path

from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from compactarr.config import AppConfig
from compactarr.db.models import EncodeHistory, FileStatus, JobLog, MediaFile
from compactarr.libraries import LibraryRegistry
from compactarr.pipeline.events import EventBus
from compactarr.pipeline.ffmpeg_builder import (
    LoudnormMeasurement,
    build_encode_command,
    build_loudnorm_measure_cmd,
    parse_loudnorm_output,
    select_audio_streams,
)
from compactarr.pipeline.files import (
    copy_verified,
    install_staged_output,
    sha256_file,
    stage_output_in_library,
)
from compactarr.pipeline.health_check import build_mkvpropedit_args, run_subprocess
from compactarr.pipeline.probe import (
    ProbeMetadata,
    parse_ffprobe_output,
    resolve_effective_video_profile,
)

logger = logging.getLogger(__name__)


def _allocate_temp_encode_dir(base_dir: Path) -> Path:
    """Create a unique 16-character hexadecimal folder inside encode-dir."""
    base_dir.mkdir(parents=True, exist_ok=True)
    while True:
        candidate = base_dir / secrets.token_hex(8)
        if not candidate.exists():
            candidate.mkdir(parents=True, exist_ok=False)
            return candidate


async def process_encode(
    media_id: int,
    config: AppConfig,
    registry: LibraryRegistry,
    session_factory: async_sessionmaker[AsyncSession],
    use_gpu: bool,
    event_bus: EventBus | None = None,
) -> None:
    """Encode a single MediaFile from a copy and replace the original safely."""
    async with session_factory() as session:
        media = await session.get(MediaFile, media_id)
        if media is None:
            return
        file_path = Path(media.file_path)
        original_size = media.file_size
        lib = registry.get(media.library_name)
        if lib is None:
            media.status = FileStatus.PERMANENTLY_FAILED.value
            media.last_error = f"Library {media.library_name!r} no longer exists"
            await session.commit()
            return
        if not media.probe_metadata_json or not media.matched_video_profile:
            media.status = FileStatus.PERMANENTLY_FAILED.value
            media.last_error = "Missing probe metadata or matched profile"
            await session.commit()
            return
        probe = ProbeMetadata.model_validate(json.loads(media.probe_metadata_json))
        vid_profile = next(
            (p for p in config.video_profile if p.name == media.matched_video_profile), None
        )
        if vid_profile is None:
            media.status = FileStatus.PERMANENTLY_FAILED.value
            media.last_error = f"Video profile {media.matched_video_profile!r} not found"
            await session.commit()
            return
        audio_profile = config.get_audio_profile(lib.profiles.snd)
        sub_profile = config.get_subtitle_profile(lib.profiles.sub)
        projected_size_bytes = media.projected_size_bytes

    temp_dir = _allocate_temp_encode_dir(config.general.encode_dir)
    output_filename = f"{file_path.stem}.{vid_profile.vid_ext}"
    temp_output = temp_dir / output_filename
    final_path = file_path.with_suffix(f".{vid_profile.vid_ext}")
    staged_path: Path | None = None
    started_at = time.monotonic()
    wall_started_at = time.time()
    projected_savings_pct = (
        round(
            ((original_size - projected_size_bytes) / original_size) * 100.0,
            1,
        )
        if projected_size_bytes and original_size > 0
        else None
    )
    if event_bus:
        await event_bus.publish(
            "encode_started",
            {
                "media_file_id": media_id,
                "file_name": file_path.name,
                "profile": vid_profile.name,
                "encoder": "",
                "percent": 0.0,
                "fps": "0",
                "speed": "0x",
                "bitrate": "—",
                "original_size_bytes": original_size,
                "projected_size_bytes": projected_size_bytes,
                "projected_savings_pct": projected_savings_pct,
                "started_at": wall_started_at,
                "use_gpu": use_gpu,
            },
        )

    try:
        try:
            source_stat = file_path.stat()
        except OSError as exc:
            raise RuntimeError(f"Source file is unavailable: {file_path}: {exc}") from exc
        source_snapshot = (source_stat.st_size, source_stat.st_mtime_ns)
        if source_stat.st_size != original_size:
            raise RuntimeError("Source file size changed before encoding started")

        # 0. Encode the library source directly by default to avoid needless disk
        # wear. Copying first is opt-in for network-backed or fragile storage.
        encode_input = file_path
        if config.general.copy_before_encode:
            source_copy = temp_dir / f"source{file_path.suffix}"
            await asyncio.to_thread(copy_verified, file_path, source_copy)
            after_copy = file_path.stat()
            if (after_copy.st_size, after_copy.st_mtime_ns) != source_snapshot:
                await mark_source_changed(media_id, session_factory, after_copy)
                return
            encode_input = source_copy

        # 1. Optional 2-pass loudnorm measurement against the encode input
        loudnorm_results: dict[int, LoudnormMeasurement] = {}
        if audio_profile.normalized:
            for aud in select_audio_streams(probe.audio_streams, audio_profile):
                ln_cmd = build_loudnorm_measure_cmd(
                    config.general.ffmpeg_path, encode_input, aud.index, audio_profile
                )
                rc, _out, err = await run_subprocess(ln_cmd)
                if rc == 0:
                    parsed = parse_loudnorm_output(err)
                    if parsed is not None:
                        loudnorm_results[aud.index] = parsed

        # 2. Build and execute FFmpeg encode with progress streaming
        effective_vid = resolve_effective_video_profile(probe, vid_profile)
        cmd, encoder_used = build_encode_command(
            ffmpeg_path=config.general.ffmpeg_path,
            input_path=encode_input,
            output_path=temp_output,
            probe=probe,
            video_profile=effective_vid,
            audio_profile=audio_profile,
            subtitle_profile=sub_profile,
            hw_config=config.hardware_accel,
            use_gpu=use_gpu,
            loudnorm_results=loudnorm_results,
        )

        rc, stderr_tail = await _run_ffmpeg_with_progress(
            cmd=cmd,
            media_id=media_id,
            file_name=file_path.name,
            profile_name=vid_profile.name,
            encoder_used=encoder_used,
            duration_seconds=probe.duration_seconds,
            original_size_bytes=original_size,
            projected_size_bytes=projected_size_bytes,
            event_bus=event_bus,
            started_at=wall_started_at,
            use_gpu=use_gpu,
        )

        if rc != 0 or not temp_output.exists() or temp_output.stat().st_size <= 0:
            await mark_encode_failure(
                media_id,
                config,
                session_factory,
                shlex.join(cmd),
                rc,
                stderr_tail or "FFmpeg produced no output file",
            )
            return

        # 2b. The source must not change while it is being read. Abort before
        # verifying or staging so a stale encode is never installed.
        try:
            current = file_path.stat()
        except OSError as exc:
            raise RuntimeError(f"Source file is unavailable after encoding: {file_path}") from exc
        if (current.st_size, current.st_mtime_ns) != source_snapshot:
            await mark_source_changed(media_id, session_factory, current)
            return

        # 3. Verify output file with ffprobe before replacing original
        verify_ok, verify_err = await _verify_encoded_output(
            config.general.ffprobe_path, temp_output, probe.duration_seconds
        )
        if not verify_ok:
            await mark_encode_failure(
                media_id,
                config,
                session_factory,
                shlex.join(cmd),
                -1,
                verify_err,
            )
            return

        if vid_profile.vid_ext == "mkv":
            mkv_cmd = build_mkvpropedit_args(config.general.mkvpropedit_path, temp_output, None)
            mkv_rc, _out, mkv_err = await run_subprocess(mkv_cmd)
            if mkv_rc != 0:
                logger.warning("Post-encode mkvpropedit failed (%d): %s", mkv_rc, mkv_err[-400:])

        # 4. Re-check the original, copy encoded output back with a suffix, then swap.
        try:
            current = file_path.stat()
        except OSError as exc:
            raise RuntimeError(f"Source file is unavailable: {file_path}") from exc
        if (current.st_size, current.st_mtime_ns) != source_snapshot:
            await mark_source_changed(media_id, session_factory, current)
            return

        staged_path = await asyncio.to_thread(stage_output_in_library, temp_output, final_path)
        content_hash = await asyncio.to_thread(sha256_file, staged_path)
        await asyncio.to_thread(install_staged_output, staged_path, file_path, final_path)
        staged_path = None
        new_stat = final_path.stat()
        elapsed = time.monotonic() - started_at

        async with session_factory() as session:
            media = await session.get(MediaFile, media_id)
            if media is not None:
                media.file_path = str(final_path)
                media.file_size = new_stat.st_size
                media.mtime_ns = new_stat.st_mtime_ns
                media.content_hash = content_hash
                media.status = FileStatus.COMPLETED.value
                media.last_error = None
                media.arr_refresh_pending = True
                media.arr_refresh_attempts = 0
                media.arr_refresh_next_at = datetime.now(UTC)
                media.arr_refresh_error = None
                session.add(
                    EncodeHistory(
                        media_file_id=media.id,
                        library_name=media.library_name,
                        original_path=str(file_path),
                        output_path=str(final_path),
                        video_profile=vid_profile.name,
                        original_size_bytes=original_size,
                        new_size_bytes=new_stat.st_size,
                        space_saved_bytes=original_size - new_stat.st_size,
                        duration_seconds=elapsed,
                        encoder_used=encoder_used,
                    )
                )
                await session.commit()
    except asyncio.CancelledError:
        if staged_path is not None and staged_path.exists():
            try:
                if file_path.exists():
                    staged_path.unlink(missing_ok=True)
                elif not final_path.exists():
                    staged_path.replace(final_path)
            except OSError:
                logger.warning("Could not clean up or recover staged file %s", staged_path)
        raise
    except Exception as exc:
        if staged_path is not None and staged_path.exists():
            try:
                if file_path.exists():
                    # Original is intact, so the staged copy is safe to discard.
                    staged_path.unlink(missing_ok=True)
                elif not final_path.exists():
                    # Old file was removed but rename failed: promote staged for recovery.
                    staged_path.replace(final_path)
            except OSError:
                logger.warning("Could not clean up or recover staged file %s", staged_path)
        logger.exception("Unexpected encode failure for media_id=%d", media_id)
        await mark_encode_failure(
            media_id, config, session_factory, "", -1, str(exc)
        )
    finally:
        shutil.rmtree(temp_dir, ignore_errors=True)
        if event_bus:
            await event_bus.publish("encode_finished", {"media_file_id": media_id})
            await event_bus.publish("queue_updated", {"media_file_id": media_id})


async def _verify_encoded_output(
    ffprobe_path: str, output_path: Path, expected_duration: float
) -> tuple[bool, str]:
    """Verify encoded output has a valid video stream and expected duration."""
    cmd = [
        ffprobe_path,
        "-v",
        "quiet",
        "-print_format",
        "json",
        "-show_format",
        "-show_streams",
        str(output_path),
    ]
    rc, out, err = await run_subprocess(cmd, timeout_seconds=60.0)
    if rc != 0:
        return False, f"Output verification ffprobe failed ({rc}): {err[-1000:]}"
    try:
        out_probe = parse_ffprobe_output(json.loads(out))
    except (json.JSONDecodeError, ValueError, KeyError) as exc:
        return False, f"Output verification failed to parse ffprobe JSON: {exc}"
    if expected_duration > 5.0 and out_probe.duration_seconds < expected_duration * 0.90:
        return (
            False,
            f"Output duration {out_probe.duration_seconds:.1f}s < 90% of source {expected_duration:.1f}s",
        )
    return True, ""


async def _run_ffmpeg_with_progress(
    *,
    cmd: list[str],
    media_id: int,
    file_name: str,
    profile_name: str,
    encoder_used: str,
    duration_seconds: float,
    original_size_bytes: int,
    projected_size_bytes: int | None,
    event_bus: EventBus | None,
    started_at: float | None = None,
    use_gpu: bool = False,
) -> tuple[int, str]:
    proc = await asyncio.create_subprocess_exec(
        *cmd,
        stdout=asyncio.subprocess.PIPE,
        stderr=asyncio.subprocess.PIPE,
    )

    stderr_chunks: list[bytes] = []

    async def _drain_stderr() -> None:
        assert proc.stderr is not None
        while True:
            chunk = await proc.stderr.read(4096)
            if not chunk:
                break
            stderr_chunks.append(chunk)
            if sum(len(c) for c in stderr_chunks) > 16384:
                stderr_chunks.pop(0)

    stderr_task = asyncio.create_task(_drain_stderr())

    async def _consume_progress() -> int:
        fps = "0"
        speed = "0x"
        bitrate = "0kbits/s"
        last_emit = 0.0
        assert proc.stdout is not None
        while True:
            raw_line = await proc.stdout.readline()
            if not raw_line:
                break
            line = raw_line.decode("utf-8", errors="replace").strip()
            if "=" not in line:
                continue
            key, val = line.split("=", 1)
            if key == "fps":
                fps = val
            elif key == "speed":
                speed = val
            elif key == "bitrate":
                bitrate = val
            elif key == "out_time_us" and event_bus is not None:
                now = time.monotonic()
                if now - last_emit >= 0.5:
                    last_emit = now
                    try:
                        out_sec = int(val) / 1_000_000.0
                    except ValueError:
                        out_sec = 0.0
                    pct = (
                        min(99.9, (out_sec / duration_seconds) * 100.0)
                        if duration_seconds > 0
                        else 0.0
                    )
                    projected_savings_pct = (
                        round(
                            ((original_size_bytes - projected_size_bytes) / original_size_bytes)
                            * 100.0,
                            1,
                        )
                        if projected_size_bytes and original_size_bytes > 0
                        else None
                    )
                    await event_bus.publish(
                        "encode_progress",
                        {
                            "media_file_id": media_id,
                            "file_name": file_name,
                            "profile": profile_name,
                            "encoder": encoder_used,
                            "percent": round(pct, 1),
                            "fps": fps,
                            "speed": speed,
                            "bitrate": bitrate,
                            "original_size_bytes": original_size_bytes,
                            "projected_size_bytes": projected_size_bytes,
                            "projected_savings_pct": projected_savings_pct,
                            "started_at": started_at,
                            "use_gpu": use_gpu,
                        },
                    )
        return await proc.wait()

    timeout_sec = max(3600.0, duration_seconds * 4.0) if duration_seconds > 0 else 14400.0
    try:
        rc = await asyncio.wait_for(_consume_progress(), timeout=timeout_sec)
    except (TimeoutError, asyncio.CancelledError):
        if proc.returncode is None:
            proc.kill()
            await proc.wait()
        stderr_task.cancel()
        await asyncio.gather(stderr_task, return_exceptions=True)
        raise

    await stderr_task
    stderr_text = b"".join(stderr_chunks).decode("utf-8", errors="replace")[-4000:]
    return rc, stderr_text


async def mark_encode_failure(
    media_id: int,
    config: AppConfig,
    session_factory: async_sessionmaker[AsyncSession],
    command: str,
    exit_code: int,
    stderr_tail: str,
) -> None:
    async with session_factory() as session:
        media = await session.get(MediaFile, media_id)
        if media is None:
            return
        media.encode_retries += 1
        media.cancelled = False
        media.last_error = stderr_tail.strip() or f"FFmpeg exited with code {exit_code}"
        if media.encode_retries > config.general.retry.encode:
            media.status = FileStatus.PERMANENTLY_FAILED.value
            media.next_retry_at = None
        else:
            media.status = FileStatus.ENCODE_FAILED.value
            media.next_retry_at = datetime.now(UTC) + timedelta(
                hours=config.general.wait.encode_wait_minutes / 60.0
            )
        session.add(
            JobLog(
                media_file_id=media_id,
                stage="encode",
                command=command,
                exit_code=exit_code,
                stderr_tail=stderr_tail,
            )
        )
        await session.commit()
    logger.error(
        "Encode failure media_id=%d command=%r exit=%d stderr=%s",
        media_id,
        command,
        exit_code,
        stderr_tail.strip()[-1000:],
    )


async def mark_source_changed(
    media_id: int,
    session_factory: async_sessionmaker[AsyncSession],
    new_stat: os.stat_result,
) -> None:
    """Record a changed-source abort and leave the item Failed for reprocessing.

    The probe metadata is stale once the file changes, so it is cleared and the
    encode retry counter is left untouched. The Retry action sends items without
    probe metadata back through the health check instead of re-encoding.
    """
    message = "Source file changed during encoding; retry to reprocess"
    async with session_factory() as session:
        media = await session.get(MediaFile, media_id)
        if media is None:
            return
        media.file_size = new_stat.st_size
        media.mtime_ns = new_stat.st_mtime_ns
        media.status = FileStatus.ENCODE_FAILED.value
        media.next_retry_at = None
        media.cancelled = False
        media.last_error = message
        media.probe_metadata_json = None
        media.matched_video_profile = None
        media.projected_size_bytes = None
        media.content_hash = None
        session.add(
            JobLog(
                media_file_id=media_id,
                stage="encode",
                command="",
                exit_code=-1,
                stderr_tail=message,
            )
        )
        await session.commit()
    logger.error("Source changed during encode media_id=%d: %s", media_id, message)
