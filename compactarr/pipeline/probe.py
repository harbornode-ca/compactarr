"""FFprobe metadata parsing, profile matching, and compliance evaluation."""

from __future__ import annotations

from fractions import Fraction
from pathlib import Path
from typing import Any

from pydantic import BaseModel, Field

from compactarr.config import AudioProfile, SubtitleProfile, VideoProfile

CODEC_ALIASES: dict[str, str] = {
    "h264": "h264",
    "avc": "h264",
    "avc1": "h264",
    "hevc": "hevc",
    "h265": "hevc",
    "hvc1": "hevc",
    "hev1": "hevc",
    "av1": "av1",
    "av01": "av1",
}

HDR_TRANSFERS = {"smpte2084", "arib-std-b67"}
HDR_PRIMARIES = {"bt2020"}

# Codecs offered by the audio profile dropdowns (AAC, AC3, EAC3, OPUS).
SUPPORTED_AUDIO_CODECS = frozenset({"aac", "ac3", "eac3", "opus"})


class VideoStreamInfo(BaseModel):
    index: int
    codec_name: str
    width: int
    height: int
    bit_rate_kbps: float | None = None
    fps: float | None = None
    pix_fmt: str | None = None
    bit_depth: int = 8
    is_hdr: bool = False
    duration_seconds: float | None = None


class AudioStreamInfo(BaseModel):
    index: int
    codec_name: str
    channels: int
    language: str = "und"
    title: str | None = None
    bit_rate_kbps: float | None = None
    is_default: bool = False


class SubtitleStreamInfo(BaseModel):
    index: int
    codec_name: str
    language: str = "und"
    title: str | None = None
    is_default: bool = False


class ProbeMetadata(BaseModel):
    container_format: str = ""
    duration_seconds: float = 0.0
    total_bitrate_kbps: float | None = None
    video: VideoStreamInfo
    audio_streams: list[AudioStreamInfo] = Field(default_factory=list)
    subtitle_streams: list[SubtitleStreamInfo] = Field(default_factory=list)
    # Extended health-check summary fields
    audio_stream_count: int = 0
    primary_audio_bitrate_kbps: float | None = None
    kept_audio_codecs: list[str] = Field(default_factory=list)
    subtitle_formats: list[str] = Field(default_factory=list)
    has_target_subtitles: bool = False


def _parse_fps(raw_rate: str | None) -> float | None:
    if not raw_rate or raw_rate in {"0/0", "N/A"}:
        return None
    try:
        return float(Fraction(raw_rate))
    except (ValueError, ZeroDivisionError):
        return None


def _parse_kbps(raw_bitrate: Any) -> float | None:
    if raw_bitrate is None:
        return None
    try:
        val = float(raw_bitrate)
        return val / 1000.0 if val > 0 else None
    except (TypeError, ValueError):
        return None


def _extract_bps_tag(tags: dict[str, str]) -> str | None:
    """Extract MKV statistics BPS tag (e.g. 'bps' or 'bps-eng')."""
    if "bps" in tags:
        return tags["bps"]
    for key, val in tags.items():
        if key.startswith("bps-"):
            return val
    return None


def _infer_bit_depth(stream: dict[str, Any]) -> int:
    raw_bits = stream.get("bits_per_raw_sample")
    if raw_bits:
        try:
            return int(raw_bits)
        except (TypeError, ValueError):
            pass
    pix_fmt = str(stream.get("pix_fmt", "")).lower()
    if "10le" in pix_fmt or "10be" in pix_fmt or "p010" in pix_fmt:
        return 10
    if "12le" in pix_fmt or "12be" in pix_fmt:
        return 12
    return 8


def parse_ffprobe_output(data: dict[str, Any]) -> ProbeMetadata:
    """Parse raw ffprobe JSON dict into ProbeMetadata."""
    fmt = data.get("format") or {}
    streams = data.get("streams") or []

    duration = 0.0
    if fmt.get("duration"):
        try:
            duration = float(fmt["duration"])
        except (TypeError, ValueError):
            duration = 0.0

    total_kbps = _parse_kbps(fmt.get("bit_rate"))

    video_stream: VideoStreamInfo | None = None
    audio_streams: list[AudioStreamInfo] = []
    subtitle_streams: list[SubtitleStreamInfo] = []

    for s in streams:
        codec_type = s.get("codec_type")
        tags = {str(k).lower(): str(v) for k, v in (s.get("tags") or {}).items()}
        disp = s.get("disposition") or {}
        is_default = bool(disp.get("default", 0))

        if codec_type == "video" and video_stream is None:
            # Skip attached cover art pictures
            if disp.get("attached_pic"):
                continue
            codec_raw = str(s.get("codec_name", "")).lower()
            codec_norm = CODEC_ALIASES.get(codec_raw, codec_raw)
            color_trc = str(s.get("color_transfer", "")).lower()
            color_primaries = str(s.get("color_primaries", "")).lower()
            is_hdr = color_trc in HDR_TRANSFERS or color_primaries in HDR_PRIMARIES

            stream_kbps = (
                _parse_kbps(s.get("bit_rate"))
                or _parse_kbps(_extract_bps_tag(tags))
                or total_kbps
            )
            fps = _parse_fps(s.get("avg_frame_rate")) or _parse_fps(s.get("r_frame_rate"))

            video_stream = VideoStreamInfo(
                index=int(s["index"]),
                codec_name=codec_norm,
                width=int(s.get("width", 0)),
                height=int(s.get("height", 0)),
                bit_rate_kbps=stream_kbps,
                fps=fps,
                pix_fmt=s.get("pix_fmt"),
                bit_depth=_infer_bit_depth(s),
                is_hdr=is_hdr,
                duration_seconds=duration or None,
            )
        elif codec_type == "audio":
            audio_streams.append(
                AudioStreamInfo(
                    index=int(s["index"]),
                    codec_name=str(s.get("codec_name", "")).lower(),
                    channels=int(s.get("channels", 2) or 2),
                    language=tags.get("language", "und").lower(),
                    title=tags.get("title"),
                    bit_rate_kbps=(
                        _parse_kbps(s.get("bit_rate"))
                        or _parse_kbps(_extract_bps_tag(tags))
                    ),
                    is_default=is_default,
                )
            )
        elif codec_type == "subtitle":
            subtitle_streams.append(
                SubtitleStreamInfo(
                    index=int(s["index"]),
                    codec_name=str(s.get("codec_name", "")).lower(),
                    language=tags.get("language", "und").lower(),
                    title=tags.get("title"),
                    is_default=is_default,
                )
            )

    if video_stream is None or video_stream.width <= 0 or video_stream.height <= 0:
        raise ValueError("No valid video stream found in ffprobe output")

    return ProbeMetadata(
        container_format=str(fmt.get("format_name", "")),
        duration_seconds=duration,
        total_bitrate_kbps=total_kbps,
        video=video_stream,
        audio_streams=audio_streams,
        subtitle_streams=subtitle_streams,
    )


def match_video_profile(
    probe: ProbeMetadata, ordered_profiles: list[VideoProfile]
) -> VideoProfile | None:
    """Return the smallest profile whose max_width/max_height fits the video, or None."""
    w, h = probe.video.width, probe.video.height
    for profile in ordered_profiles:
        if w <= profile.max_width and h <= profile.max_height:
            return profile
    return None


def has_supported_audio_codecs(probe: ProbeMetadata) -> bool:
    """True when every audio stream uses a codec available in the audio profiles."""
    return all(aud.codec_name in SUPPORTED_AUDIO_CODECS for aud in probe.audio_streams)


def is_file_compliant(
    file_path: Path,
    probe: ProbeMetadata,
    video_profile: VideoProfile,
    audio_profile: AudioProfile,
    subtitle_profile: SubtitleProfile,
    *,
    ignore_audio_codec_bitrate: bool = False,
) -> tuple[bool, str]:
    """Evaluate whether a file already satisfies its target profiles.

    ``ignore_audio_codec_bitrate`` skips only the audio bitrate cutoff and codec
    equality checks, so callers can tell whether codec/bitrate differences are the
    only remaining non-compliance. Language and downmix requirements still apply.
    """
    ext = file_path.suffix.lstrip(".").lower()
    if ext != video_profile.vid_ext:
        return False, f"container {ext!r} != {video_profile.vid_ext!r}"

    if probe.video.codec_name != video_profile.vid_codec:
        return False, f"video codec {probe.video.codec_name!r} != {video_profile.vid_codec!r}"

    if probe.video.bit_rate_kbps is None:
        return False, "video bitrate unknown"
    if probe.video.bit_rate_kbps > video_profile.target_kbps:
        return (
            False,
            f"video bitrate {probe.video.bit_rate_kbps:.0f}k > {video_profile.target_kbps}k",
        )

    if probe.video.fps and probe.video.fps > video_profile.framerate + 0.5:
        return False, f"framerate {probe.video.fps:.2f} > {video_profile.framerate}"

    # Check if unwanted subtitle languages exist
    allowed_subs = {lang.lower() for lang in subtitle_profile.keep_sub_lang}
    for sub in probe.subtitle_streams:
        if sub.language not in allowed_subs:
            return False, f"subtitle language {sub.language!r} not in {sorted(allowed_subs)}"

    # Check audio codecs, languages, bitrates, and selected channel outputs.
    allowed_audio = {lang.lower() for lang in audio_profile.audio_languages}
    kept_audio: list[AudioStreamInfo] = []
    for idx, aud in enumerate(probe.audio_streams):
        is_primary = idx == 0 and audio_profile.keep_primary
        if not is_primary and aud.language not in allowed_audio:
            return False, f"extra audio language {aud.language!r}"
        kept_audio.append(aud)

        if not ignore_audio_codec_bitrate:
            if aud.bit_rate_kbps is None:
                return False, f"audio stream {aud.index} bitrate unknown"
            audio_cutoff_kbps = aud.channels * audio_profile.bitrate_per_ch
            if aud.bit_rate_kbps > audio_cutoff_kbps:
                return (
                    False,
                    (
                        f"audio bitrate {aud.bit_rate_kbps:.0f}k > {audio_cutoff_kbps}k "
                        f"for stream {aud.index}"
                    ),
                )

        if aud.channels > 6:
            if not audio_profile.keep_8_channel or audio_profile.downmix_8_channel:
                return False, f"audio stream {aud.index} has {aud.channels}ch (8ch output not selected)"
            if not ignore_audio_codec_bitrate and aud.codec_name != audio_profile.codec.ch8:
                return False, f"8ch audio codec {aud.codec_name!r} != {audio_profile.codec.ch8!r}"
        elif aud.channels > 2:
            if not audio_profile.keep_6_channel:
                return False, f"audio stream {aud.index} has {aud.channels}ch (6ch output not selected)"
            if not ignore_audio_codec_bitrate and aud.codec_name != audio_profile.codec.ch6:
                return False, f"6ch audio codec {aud.codec_name!r} != {audio_profile.codec.ch6!r}"
        elif not ignore_audio_codec_bitrate and aud.codec_name != audio_profile.codec.ch2:
            return False, f"2ch audio codec {aud.codec_name!r} != {audio_profile.codec.ch2!r}"

    if audio_profile.downmix_6_channel and audio_profile.keep_6_channel:
        has_gt2 = any(a.channels > 2 for a in kept_audio)
        has_2ch = any(a.channels <= 2 for a in kept_audio)
        if has_gt2 and not has_2ch:
            return False, "missing 2ch stereo downmix alongside 6ch audio"

    return True, "already compliant"


def enrich_probe_summary(
    probe: ProbeMetadata,
    audio_profile: AudioProfile,
    subtitle_profile: SubtitleProfile,
) -> ProbeMetadata:
    """Populate extended health-check summary fields on ProbeMetadata."""
    allowed_audio = {lang.lower() for lang in audio_profile.audio_languages}
    kept_codecs: list[str] = []
    for idx, aud in enumerate(probe.audio_streams):
        if (idx == 0 and audio_profile.keep_primary) or aud.language.lower() in allowed_audio:
            kept_codecs.append(aud.codec_name)

    allowed_subs = {lang.lower() for lang in subtitle_profile.keep_sub_lang}
    sub_formats = sorted({sub.codec_name for sub in probe.subtitle_streams if sub.codec_name})
    has_target_subs = any(
        sub.language.lower() in allowed_subs for sub in probe.subtitle_streams
    )

    probe.audio_stream_count = len(probe.audio_streams)
    probe.primary_audio_bitrate_kbps = (
        probe.audio_streams[0].bit_rate_kbps if probe.audio_streams else None
    )
    probe.kept_audio_codecs = kept_codecs
    probe.subtitle_formats = sub_formats
    probe.has_target_subtitles = has_target_subs
    return probe


def estimate_projected_size_bytes(
    probe: ProbeMetadata,
    video_profile: VideoProfile,
    audio_profile: AudioProfile,
) -> int | None:
    """Estimate output file size in bytes from duration and target bitrates."""
    if probe.duration_seconds <= 0:
        return None
    allowed_audio = {lang.lower() for lang in audio_profile.audio_languages}
    total_audio_kbps = 0
    kept_any = False
    for idx, aud in enumerate(probe.audio_streams):
        if (idx == 0 and audio_profile.keep_primary) or aud.language.lower() in allowed_audio:
            kept_any = True
            for target_channels, _codec in audio_profile.channel_plan(aud.channels):
                total_audio_kbps += target_channels * audio_profile.bitrate_per_ch
    if not kept_any and probe.audio_streams:
        ch = probe.audio_streams[0].channels
        total_audio_kbps = ch * audio_profile.bitrate_per_ch

    total_kbps = video_profile.target_kbps + total_audio_kbps
    return int(probe.duration_seconds * (total_kbps * 1000.0 / 8.0))


def resolve_effective_video_profile(
    probe: ProbeMetadata, video_profile: VideoProfile
) -> VideoProfile:
    """Cap the effective target bitrate at the source bitrate so encoding never increases it.

    Non-HEVC sources below the target are still converted to HEVC, matching the existing
    codec-selection behavior. Sources at/above target or with unknown bitrate keep the
    configured profile unchanged.
    """
    source_kbps = probe.video.bit_rate_kbps
    if source_kbps is None or source_kbps >= video_profile.target_kbps:
        return video_profile

    updates: dict[str, object] = {"target_kbps": max(1, int(source_kbps))}
    if probe.video.codec_name != "hevc":
        updates["vid_codec"] = "hevc"
    return video_profile.model_copy(update=updates)
