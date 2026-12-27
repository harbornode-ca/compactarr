"""Health check worker: R/W check, mkvpropedit tagging, ffprobe inspection, and ffmpeg readability."""

from __future__ import annotations

import asyncio
import json
import logging
import os
import shlex
from datetime import UTC, datetime, timedelta
from pathlib import Path

from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from compactarr.config import AppConfig
from compactarr.db.models import EncodeHistory, FileStatus, JobLog, MediaFile
from compactarr.libraries import LibraryRegistry
from compactarr.pipeline.events import EventBus
from compactarr.pipeline.files import sha256_file
from compactarr.pipeline.probe import (
    ProbeMetadata,
    enrich_probe_summary,
    estimate_projected_size_bytes,
    has_supported_audio_codecs,
    is_file_compliant,
    match_video_profile,
    parse_ffprobe_output,
    resolve_effective_video_profile,
)

logger = logging.getLogger(__name__)


async def run_subprocess(
    cmd: list[str], timeout_seconds: float | None = 300.0
) -> tuple[int, str, str]:
    """Execute a subprocess with optional timeout and kill on timeout/cancellation."""
    proc = await asyncio.create_subprocess_exec(
        *cmd,
        stdout=asyncio.subprocess.PIPE,
        stderr=asyncio.subprocess.PIPE,
    )
    try:
        stdout_b, stderr_b = await asyncio.wait_for(
            proc.communicate(), timeout=timeout_seconds
        )
    except (TimeoutError, asyncio.CancelledError):
        if proc.returncode is None:
            proc.kill()
            await proc.wait()
        raise
    return (
        proc.returncode or 0,
        stdout_b.decode("utf-8", errors="replace"),
        stderr_b.decode("utf-8", errors="replace"),
    )


def build_mkvpropedit_args(
    mkvpropedit_path: str, file_path: Path, probe: ProbeMetadata | None = None
) -> list[str]:
    """Build mkvpropedit command using real 1-based Matroska track numbers."""
    cmd = [mkvpropedit_path, str(file_path), "--add-track-statistics-tags"]
    if probe is not None:
        for aud in probe.audio_streams:
            track_num = aud.index + 1
            if aud.language and aud.language != "und":
                cmd.extend(["--edit", f"track:@{track_num}", "--set", f"language={aud.language}"])
            if aud.title:
                cmd.extend(["--edit", f"track:@{track_num}", "--set", f"name={aud.title}"])
        for sub in probe.subtitle_streams:
            track_num = sub.index + 1
            if sub.language and sub.language != "und":
                cmd.extend(["--edit", f"track:@{track_num}", "--set", f"language={sub.language}"])
            if sub.title:
                cmd.extend(["--edit", f"track:@{track_num}", "--set", f"name={sub.title}"])
    return cmd


async def process_health_check(
    media_id: int,
    config: AppConfig,
    registry: LibraryRegistry,
    session_factory: async_sessionmaker[AsyncSession],
    event_bus: EventBus | None = None,
) -> None:
    """Run R/W check, mkvpropedit, ffprobe, and ffmpeg decode check on a single MediaFile."""
    async with session_factory() as session:
        media = await session.get(MediaFile, media_id)
        if media is None:
            return
        file_path = Path(media.file_path)
        lib = registry.get(media.library_name)
        if lib is None:
            media.status = FileStatus.PERMANENTLY_FAILED.value
            media.last_error = f"Library {media.library_name!r} no longer exists"
            await session.commit()
            return

    is_mkv = file_path.suffix.lower() == ".mkv"
    stages = (
        [
            "Checking file access",
            "Updating MKV statistics",
            "Probing streams",
            "Verifying playback",
            "Updating track tags",
            "Evaluating compliance",
        ]
        if is_mkv
        else [
            "Checking file access",
            "Probing streams",
            "Verifying playback",
            "Evaluating compliance",
        ]
    )

    async def report_stage(label: str) -> None:
        if event_bus is None:
            return
        step = stages.index(label) + 1
        await event_bus.publish(
            "health_progress",
            {
                "media_file_id": media_id,
                "stage_label": label,
                "step": step,
                "steps": len(stages),
                "percent": min(99.0, round(step / len(stages) * 100.0, 1)),
            },
        )

    await report_stage("Checking file access")

    if not file_path.exists():
        await mark_health_failure(
            media_id, config, session_factory, "health_check", "", -1, "File not found on disk"
        )
        return

    # 1. Verify read and write access on the file
    if not os.access(file_path, os.R_OK | os.W_OK):
        await mark_health_failure(
            media_id,
            config,
            session_factory,
            "health_check",
            "",
            -1,
            f"File lacks read/write permissions: {file_path}",
        )
        return

    # 2. If .mkv, run mkvpropedit stats first so ffprobe can read accurate BPS tags
    if is_mkv:
        await report_stage("Updating MKV statistics")
        stats_cmd = build_mkvpropedit_args(config.general.mkvpropedit_path, file_path, None)
        mkv_rc, _mkv_out, mkv_err = await run_subprocess(stats_cmd)
        if mkv_rc != 0:
            await mark_health_failure(
                media_id,
                config,
                session_factory,
                "mkvpropedit",
                shlex.join(stats_cmd),
                mkv_rc,
                mkv_err[-4000:],
            )
            return

    # 3. ffprobe stream & metadata inspection
    await report_stage("Probing streams")
    fp_cmd = [
        config.general.ffprobe_path,
        "-v",
        "quiet",
        "-print_format",
        "json",
        "-show_format",
        "-show_streams",
        str(file_path),
    ]
    fp_rc, fp_out, fp_err = await run_subprocess(fp_cmd)
    if fp_rc != 0:
        await mark_health_failure(
            media_id,
            config,
            session_factory,
            "health_check",
            shlex.join(fp_cmd),
            fp_rc,
            fp_err[-4000:],
        )
        return

    try:
        probe = parse_ffprobe_output(json.loads(fp_out))
    except (json.JSONDecodeError, ValueError, KeyError) as exc:
        await mark_health_failure(
            media_id,
            config,
            session_factory,
            "health_check",
            shlex.join(fp_cmd),
            fp_rc,
            f"Failed to parse ffprobe JSON: {exc}",
        )
        return

    # 4. Lightweight ffmpeg decode check to verify container/stream readability
    await report_stage("Verifying playback")
    ff_check_cmd = [
        config.general.ffmpeg_path,
        "-v",
        "error",
        "-t",
        "5",
        "-i",
        str(file_path),
        "-f",
        "null",
        "-",
    ]
    ff_rc, _ff_out, ff_err = await run_subprocess(ff_check_cmd)
    if ff_rc != 0:
        await mark_health_failure(
            media_id,
            config,
            session_factory,
            "health_check",
            shlex.join(ff_check_cmd),
            ff_rc,
            ff_err[-4000:],
        )
        return

    # 5. Update MKV track language/title tags if available. A skipped file must be an MKV
    # that passed mkvpropedit, so failures here are real health-check failures.
    mkvpropedit_ok = not is_mkv
    if is_mkv:
        await report_stage("Updating track tags")
        tag_cmd = build_mkvpropedit_args(config.general.mkvpropedit_path, file_path, probe)
        if len(tag_cmd) > 3:
            mkv_rc, _mkv_out, mkv_err = await run_subprocess(tag_cmd)
            if mkv_rc != 0:
                await mark_health_failure(
                    media_id,
                    config,
                    session_factory,
                    "mkvpropedit",
                    shlex.join(tag_cmd),
                    mkv_rc,
                    mkv_err[-4000:],
                )
                return
        mkvpropedit_ok = True

    # Refresh stat in case mkvpropedit modified file size/mtime
    try:
        stat = file_path.stat()
    except OSError:
        stat = None

    # 6. Enrich metadata, match video profile, and evaluate compliance
    await report_stage("Evaluating compliance")
    audio_prof = config.get_audio_profile(lib.profiles.snd)
    sub_prof = config.get_subtitle_profile(lib.profiles.sub)
    probe = enrich_probe_summary(probe, audio_prof, sub_prof)

    vid_profiles = config.get_video_profiles_for_profiles(lib.profiles)
    matched_vid = match_video_profile(probe, vid_profiles)
    if matched_vid is None:
        reason = f"Resolution {probe.video.width}x{probe.video.height} exceeds all configured profiles"
        await mark_health_failure(
            media_id, config, session_factory, "health_check", "", -1, reason
        )
        return

    effective_vid = resolve_effective_video_profile(probe, matched_vid)
    proj_bytes = estimate_projected_size_bytes(probe, effective_vid, audio_prof)
    compliant, reason = is_file_compliant(file_path, probe, matched_vid, audio_prof, sub_prof)

    # Strict skip rule: only an actual MKV that passed mkvpropedit and satisfies every
    # configured cutoff can be skipped. Everything else must be encoded.
    skip_file = is_mkv and mkvpropedit_ok and compliant

    # Low-savings audio-only differences are not worth a re-encode: when the projected
    # savings is below the configured threshold and every audio codec is a supported
    # profile option, ignore audio codec/bitrate mismatches. Language and downmix
    # requirements are still enforced.
    if not skip_file and is_mkv and mkvpropedit_ok and stat is not None and stat.st_size > 0:
        savings_pct = (
            (stat.st_size - proj_bytes) / stat.st_size * 100.0
            if proj_bytes is not None
            else None
        )
        if (
            savings_pct is not None
            and savings_pct < config.general.skip_savings_pct
            and has_supported_audio_codecs(probe)
        ):
            audio_only_ok, _ = is_file_compliant(
                file_path,
                probe,
                matched_vid,
                audio_prof,
                sub_prof,
                ignore_audio_codec_bitrate=True,
            )
            if audio_only_ok:
                skip_file = True
                reason = (
                    f"audio re-encode skipped: projected savings "
                    f"{savings_pct:.1f}% < {config.general.skip_savings_pct}%"
                )
    final_path = file_path
    try:
        stat = final_path.stat()
    except OSError:
        stat = None
    content_hash: str | None = None
    if skip_file:
        try:
            content_hash = await asyncio.to_thread(sha256_file, final_path)
        except OSError:
            content_hash = None

    async with session_factory() as session:
        media = await session.get(MediaFile, media_id)
        if media is None:
            return
        if stat is not None:
            media.file_size = stat.st_size
            media.mtime_ns = stat.st_mtime_ns
        media.file_path = str(final_path)
        media.probe_metadata_json = probe.model_dump_json()
        media.matched_video_profile = matched_vid.name
        media.projected_size_bytes = proj_bytes

        if skip_file:
            media.status = FileStatus.SKIPPED_COMPLIANT.value
            media.content_hash = content_hash
            media.last_error = reason
            session.add(
                EncodeHistory(
                    media_file_id=media.id,
                    library_name=media.library_name,
                    original_path=str(file_path),
                    output_path=str(final_path),
                    video_profile=matched_vid.name,
                    original_size_bytes=media.file_size,
                    new_size_bytes=media.file_size,
                    space_saved_bytes=0,
                    duration_seconds=0.0,
                    encoder_used="skipped",
                    outcome="skipped",
                )
            )
        else:
            media.status = FileStatus.ENCODE_PENDING.value
            media.last_error = None
        await session.commit()

    if event_bus:
        await event_bus.publish("queue_updated", {"media_file_id": media_id})


async def mark_health_failure(
    media_id: int,
    config: AppConfig,
    session_factory: async_sessionmaker[AsyncSession],
    stage: str,
    command: str,
    exit_code: int,
    stderr_tail: str,
) -> None:
    async with session_factory() as session:
        media = await session.get(MediaFile, media_id)
        if media is None:
            return
        media.health_retries += 1
        media.cancelled = False
        media.last_error = stderr_tail.strip() or f"Process exited with code {exit_code}"
        if media.health_retries > config.general.retry.healthcheck:
            media.status = FileStatus.PERMANENTLY_FAILED.value
            media.next_retry_at = None
        else:
            media.status = FileStatus.HEALTH_FAILED.value
            media.next_retry_at = datetime.now(UTC) + timedelta(
                hours=config.general.wait.healthcheck_wait_minutes / 60.0
            )
        session.add(
            JobLog(
                media_file_id=media_id,
                stage=stage,
                command=command,
                exit_code=exit_code,
                stderr_tail=stderr_tail,
            )
        )
        await session.commit()
    logger.error(
        "Health check failure media_id=%d stage=%s command=%r exit=%d stderr=%s",
        media_id,
        stage,
        command,
        exit_code,
        stderr_tail.strip()[-1000:],
    )
