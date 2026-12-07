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
from compactarr.pipeline.events import EventBus
from compactarr.pipeline.ffmpeg_builder import (
    LoudnormMeasurement,
    build_encode_command,
    build_loudnorm_measure_cmd,
    parse_loudnorm_output,
    select_audio_streams,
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


def _fsync_dir(directory: Path) -> None:
    try:
        fd = os.open(directory, os.O_RDONLY)
        try:
            os.fsync(fd)
        finally:
            os.close(fd)
    except OSError:
        pass


def _safe_replace_file(output_file: Path, target_file: Path, original_file: Path) -> None:
    """Crash-safe copy, fsync, atomic replace into target_file, then remove original."""
    target_file.parent.mkdir(parents=True, exist_ok=True)
    tmp_dest = target_file.with_name(f"{target_file.name}.compactarr_tmp")
    expected_size = output_file.stat().st_size
    if expected_size <= 0:
        raise RuntimeError(f"Encoded output file is empty: {output_file}")

    shutil.copy2(output_file, tmp_dest)
    with tmp_dest.open("rb") as fh:
        os.fsync(fh.fileno())

    if not tmp_dest.exists() or tmp_dest.stat().st_size != expected_size:
        tmp_dest.unlink(missing_ok=True)
        raise RuntimeError(f"Copied temp file verification failed: {tmp_dest}")

    os.replace(tmp_dest, target_file)
    _fsync_dir(target_file.parent)

    if not target_file.exists() or target_file.stat().st_size != expected_size:
        raise RuntimeError(f"Target file missing or size mismatch after replace: {target_file}")

    if original_file != target_file and original_file.exists():
        original_file.unlink()
        _fsync_dir(original_file.parent)


async def process_encode(
    media_id: int,
    config: AppConfig,
    session_factory: async_sessionmaker[AsyncSession],
    use_gpu: bool,
    event_bus: EventBus | None = None,
) -> None:
    """Encode a single MediaFile and replace the original on success."""
    async with session_factory() as session:
        media = await session.get(MediaFile, media_id)
        if media is None:
            return
        file_path = Path(media.file_path)
        original_size = media.file_size
        lib = next((l for l in config.library if l.name == media.library_name), None)
        if lib is None or not media.probe_metadata_json or not media.matched_video_profile:
            media.status = FileStatus.PERMANENTLY_FAILED.value
            media.last_error = "Missing library, probe metadata, or matched profile"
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
        audio_profile = config.get_audio_profile(lib.profile.snd)
        sub_profile = config.get_subtitle_profile(lib.profile.sub)
        projected_size_bytes = media.projected_size_bytes

    temp_dir = _allocate_temp_encode_dir(config.general.encode_dir)
    output_filename = f"{file_path.stem}.{vid_profile.vid_ext}"
    temp_output = temp_dir / output_filename
    started_at = time.monotonic()

    try:
        # 1. Optional 2-pass loudnorm measurement
        loudnorm_results: dict[int, LoudnormMeasurement] = {}
        if audio_profile.normalized:
            for aud in select_audio_streams(probe.audio_streams, audio_profile):
                ln_cmd = build_loudnorm_measure_cmd(
                    config.general.ffmpeg_path, file_path, aud.index, audio_profile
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
            input_path=file_path,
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

        # 3. Wrapping up: mkvpropedit if mkv, then safe replace into library
        if vid_profile.vid_ext == "mkv":
            mkv_cmd = build_mkvpropedit_args(config.general.mkvpropedit_path, temp_output, None)
            mkv_rc, _out, mkv_err = await run_subprocess(mkv_cmd)
            if mkv_rc != 0:
                logger.warning("Post-encode mkvpropedit failed (%d): %s", mkv_rc, mkv_err[-400:])

        import_root = lib.effective_import_path
        export_root = lib.effective_export_path
        if export_root != import_root:
            try:
                rel = file_path.relative_to(import_root)
            except ValueError:
                rel = Path(file_path.name)
            target_path = (export_root / rel).with_suffix(f".{vid_profile.vid_ext}")
        else:
            target_path = file_path.with_suffix(f".{vid_profile.vid_ext}")
        await asyncio.to_thread(_safe_replace_file, temp_output, target_path, file_path)
        new_stat = target_path.stat()
        elapsed = time.monotonic() - started_at

        async with session_factory() as session:
            media = await session.get(MediaFile, media_id)
            if media is not None:
                media.file_path = str(target_path)
                media.file_size = new_stat.st_size
                media.mtime_ns = new_stat.st_mtime_ns
                media.status = FileStatus.COMPLETED.value
                media.last_error = None
                session.add(
                    EncodeHistory(
                        media_file_id=media.id,
                        library_name=media.library_name,
                        original_path=str(file_path),
                        output_path=str(target_path),
                        video_profile=vid_profile.name,
                        original_size_bytes=original_size,
                        new_size_bytes=new_stat.st_size,
                        space_saved_bytes=original_size - new_stat.st_size,
                        duration_seconds=elapsed,
                        encoder_used=encoder_used,
                    )
                )
                await session.commit()
    except Exception as exc:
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
        media.last_error = stderr_tail.strip() or f"FFmpeg exited with code {exit_code}"
        if media.encode_retries > config.general.retry.encode:
            media.status = FileStatus.PERMANENTLY_FAILED.value
            media.next_retry_at = None
        else:
            media.status = FileStatus.ENCODE_FAILED.value
            media.next_retry_at = datetime.now(UTC) + timedelta(
                hours=config.general.wait.encode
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
