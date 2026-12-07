"""FFmpeg command builder for video, audio (with 2-pass loudnorm), and subtitle streams."""

from __future__ import annotations

import json
import re
import shlex
from dataclasses import dataclass
from pathlib import Path

from compactarr.config import AudioProfile, HardwareAccelConfig, SubtitleProfile, VideoProfile
from compactarr.pipeline.probe import AudioStreamInfo, ProbeMetadata, SubtitleStreamInfo

BITMAP_SUBTITLE_CODECS = {
    "hdmv_pgs_subtitle",
    "pgssub",
    "dvd_subtitle",
    "dvdsub",
    "dvb_subtitle",
    "dvbsub",
    "xsub",
}

ENCODER_MAP: dict[tuple[str, str], str] = {
    ("cpu", "h264"): "libx264",
    ("cpu", "hevc"): "libx265",
    ("cpu", "av1"): "libsvtav1",
    ("nvidia", "h264"): "h264_nvenc",
    ("nvidia", "hevc"): "hevc_nvenc",
    ("nvidia", "av1"): "av1_nvenc",
    ("intel", "h264"): "h264_qsv",
    ("intel", "hevc"): "hevc_qsv",
    ("intel", "av1"): "av1_qsv",
    ("amd", "h264"): "h264_vaapi",
    ("amd", "hevc"): "hevc_vaapi",
    ("amd", "av1"): "av1_vaapi",
}

LOUDNORM_JSON_RE = re.compile(r"\{[^{}]*\"input_i\"[^{}]*\}", re.DOTALL)


@dataclass
class LoudnormMeasurement:
    input_i: str
    input_tp: str
    input_lra: str
    input_thresh: str
    target_offset: float


def resolve_video_encoder(
    vid_codec: str, use_gpu: bool, hw_config: HardwareAccelConfig
) -> tuple[str, list[str], str]:
    """Return (encoder_name, pre_input_args, accel_mode)."""
    mode = hw_config.gpu_type if use_gpu else "cpu"
    encoder = ENCODER_MAP[(mode, vid_codec)]
    pre_args: list[str] = []
    if mode == "amd":
        pre_args = ["-vaapi_device", "/dev/dri/renderD128"]
    return encoder, pre_args, mode


def select_audio_streams(
    streams: list[AudioStreamInfo], audio_profile: AudioProfile
) -> list[AudioStreamInfo]:
    """Select audio streams matching keep-primary and audio-languages."""
    if not streams:
        return []
    allowed = {lang.lower() for lang in audio_profile.audio_languages}
    selected: list[AudioStreamInfo] = []
    for idx, stream in enumerate(streams):
        if (idx == 0 and audio_profile.keep_primary) or stream.language.lower() in allowed:
            selected.append(stream)
    return selected or [streams[0]]


def select_subtitle_streams(
    streams: list[SubtitleStreamInfo],
    subtitle_profile: SubtitleProfile,
    vid_ext: str,
) -> list[SubtitleStreamInfo]:
    """Select subtitle streams matching keep-sub-lang and container compatibility."""
    allowed = {lang.lower() for lang in subtitle_profile.keep_sub_lang}
    selected: list[SubtitleStreamInfo] = []
    for stream in streams:
        if stream.language.lower() not in allowed:
            continue
        if vid_ext == "mp4" and stream.codec_name.lower() in BITMAP_SUBTITLE_CODECS:
            continue
        selected.append(stream)
    return selected


def build_loudnorm_measure_cmd(
    ffmpeg_path: str,
    input_path: Path,
    stream_index: int,
    audio_profile: AudioProfile,
) -> list[str]:
    """Build pass-1 loudnorm measurement command for a single audio stream."""
    norm = audio_profile.normalize
    af = f"loudnorm=I={norm.lufs}:LRA={norm.target_lu}:TP={norm.dbtp}:print_format=json"
    return [
        ffmpeg_path,
        "-hide_banner",
        "-nostats",
        "-i",
        str(input_path),
        "-map",
        f"0:{stream_index}",
        "-vn",
        "-sn",
        "-af",
        af,
        "-f",
        "null",
        "-",
    ]


def parse_loudnorm_output(stderr_text: str) -> LoudnormMeasurement | None:
    """Extract loudnorm JSON metrics from ffmpeg stderr."""
    match = LOUDNORM_JSON_RE.search(stderr_text)
    if not match:
        return None
    try:
        data = json.loads(match.group(0))
        return LoudnormMeasurement(
            input_i=str(data["input_i"]),
            input_tp=str(data["input_tp"]),
            input_lra=str(data["input_lra"]),
            input_thresh=str(data["input_thresh"]),
            target_offset=float(data["target_offset"]),
        )
    except (KeyError, TypeError, ValueError, json.JSONDecodeError):
        return None


def build_encode_command(
    *,
    ffmpeg_path: str,
    input_path: Path,
    output_path: Path,
    probe: ProbeMetadata,
    video_profile: VideoProfile,
    audio_profile: AudioProfile,
    subtitle_profile: SubtitleProfile,
    hw_config: HardwareAccelConfig,
    use_gpu: bool,
    loudnorm_results: dict[int, LoudnormMeasurement] | None = None,
) -> tuple[list[str], str]:
    """Build the full FFmpeg transcode command and return (cmd, encoder_name)."""
    encoder, pre_args, mode = resolve_video_encoder(
        video_profile.vid_codec, use_gpu, hw_config
    )
    cmd: list[str] = [
        ffmpeg_path,
        "-y",
        "-hide_banner",
        "-progress",
        "pipe:1",
        "-nostats",
        *pre_args,
        "-i",
        str(input_path),
    ]

    # Video mapping & codec
    cmd.extend(["-map", f"0:{probe.video.index}", "-c:v", encoder])

    # Bitrate / rate control
    kbps = video_profile.target_kbps
    if video_profile.kbps_type == "cbr":
        cmd.extend(["-b:v", f"{kbps}k", "-minrate", f"{kbps}k", "-maxrate", f"{kbps}k", "-bufsize", f"{kbps}k"])
    else:
        cmd.extend(["-b:v", f"{kbps}k", "-maxrate", f"{kbps}k", "-bufsize", f"{kbps * 2}k"])

    # Framerate cap (only reduce if source > target)
    if probe.video.fps and probe.video.fps > video_profile.framerate:
        cmd.extend(["-r", str(video_profile.framerate)])

    # 10-bit & HDR handling
    if mode == "amd":
        pix = "p010" if (video_profile.keep_10_bit and probe.video.bit_depth >= 10) else "nv12"
        cmd.extend(["-vf", f"format={pix},hwupload"])
    elif video_profile.check_hdr and probe.video.is_hdr:
        cmd.extend(shlex.split(video_profile.hdr_encode_setting))
    elif video_profile.keep_10_bit and probe.video.bit_depth >= 10:
        cmd.extend(["-pix_fmt", "p010le" if mode in {"nvidia", "intel"} else "yuv420p10le"])

    # Audio mapping & encoding
    kept_audio = select_audio_streams(probe.audio_streams, audio_profile)
    out_audio_idx = 0
    norm_cfg = audio_profile.normalize
    loudnorm_map = loudnorm_results or {}

    def _add_audio_output(src_stream: AudioStreamInfo, target_channels: int, codec: str) -> None:
        nonlocal out_audio_idx
        cmd.extend(["-map", f"0:{src_stream.index}"])
        cmd.extend([f"-c:a:{out_audio_idx}", codec])
        cmd.extend([f"-ac:a:{out_audio_idx}", str(target_channels)])
        cmd.extend([f"-b:a:{out_audio_idx}", f"{target_channels * audio_profile.bitrate_per_ch}k"])

        measurement = loudnorm_map.get(src_stream.index)
        if (
            audio_profile.normalized
            and measurement is not None
            and abs(measurement.target_offset) <= norm_cfg.max_lu
        ):
            af_str = (
                f"loudnorm=I={norm_cfg.lufs}:LRA={norm_cfg.target_lu}:TP={norm_cfg.dbtp}:"
                f"measured_I={measurement.input_i}:measured_LRA={measurement.input_lra}:"
                f"measured_TP={measurement.input_tp}:measured_thresh={measurement.input_thresh}:"
                f"offset={measurement.target_offset}:linear=true"
            )
            cmd.extend([f"-filter:a:{out_audio_idx}", af_str])
        out_audio_idx += 1

    for aud in kept_audio:
        effective_ch = aud.channels
        if effective_ch > 6 and audio_profile.downmix_8_channel:
            effective_ch = 6

        if effective_ch > 2:
            if audio_profile.downmix_6_channel:
                if audio_profile.keep_6_channel:
                    _add_audio_output(aud, effective_ch, audio_profile.codec.ch6)
                _add_audio_output(aud, 2, audio_profile.codec.ch2)
            else:
                _add_audio_output(aud, effective_ch, audio_profile.codec.ch6)
        else:
            _add_audio_output(aud, effective_ch, audio_profile.codec.ch2)

    # Subtitles
    kept_subs = select_subtitle_streams(
        probe.subtitle_streams, subtitle_profile, video_profile.vid_ext
    )
    for sub in kept_subs:
        cmd.extend(["-map", f"0:{sub.index}"])
    if kept_subs:
        cmd.extend(["-c:s", "mov_text" if video_profile.vid_ext == "mp4" else "copy"])

    if video_profile.vid_ext == "mp4":
        cmd.extend(["-movflags", "+faststart"])

    cmd.append(str(output_path))
    return cmd, encoder
