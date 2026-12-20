"""Tests for profile matching, compliance, and FFmpeg command generation."""

from pathlib import Path

from compactarr.config import AudioProfile, HardwareAccelConfig, SubtitleProfile, VideoProfile
from compactarr.pipeline.ffmpeg_builder import (
    LoudnormMeasurement,
    build_encode_command,
    parse_loudnorm_output,
)
from compactarr.pipeline.files import safe_replace_file
from compactarr.pipeline.health_check import build_mkvpropedit_args
from compactarr.pipeline.probe import (
    enrich_probe_summary,
    estimate_projected_size_bytes,
    has_supported_audio_codecs,
    is_file_compliant,
    match_video_profile,
    parse_ffprobe_output,
    resolve_effective_video_profile,
)


def _sample_probe_json(width=1280, height=720, codec="h264", kbps="4500000", hdr=False):
    return {
        "format": {"format_name": "matroska,webm", "duration": "120.5", "bit_rate": kbps},
        "streams": [
            {
                "index": 0,
                "codec_type": "video",
                "codec_name": codec,
                "width": width,
                "height": height,
                "bit_rate": kbps,
                "avg_frame_rate": "24000/1001",
                "pix_fmt": "yuv420p10le" if hdr else "yuv420p",
                "color_transfer": "smpte2084" if hdr else "bt709",
                "color_primaries": "bt2020" if hdr else "bt709",
            },
            {
                "index": 1,
                "codec_type": "audio",
                "codec_name": "dts",
                "channels": 8,
                "tags": {"language": "eng", "title": "English 7.1"},
            },
            {
                "index": 2,
                "codec_type": "subtitle",
                "codec_name": "hdmv_pgs_subtitle",
                "tags": {"language": "eng"},
            },
            {
                "index": 3,
                "codec_type": "subtitle",
                "codec_name": "subrip",
                "tags": {"language": "jpn"},
            },
        ],
    }


def test_profile_matching_and_compliance():
    probe = parse_ffprobe_output(_sample_probe_json(1280, 720, "hevc", "1500000"))
    p720 = VideoProfile.model_validate(
        {
            "name": "720p",
            "max-height": 792,
            "max-width": 1480,
            "target-kbps": 1750,
            "kbps-type": "cbr",
            "framerate": 24,
            "vid-codec": "hevc",
            "vid-ext": "mkv",
        }
    )
    p1080 = VideoProfile.model_validate(
        {
            "name": "1080p",
            "max-height": 1188,
            "max-width": 1920,
            "target-kbps": 3000,
            "kbps-type": "cbr",
            "framerate": 24,
            "vid-codec": "hevc",
            "vid-ext": "mkv",
        }
    )
    matched = match_video_profile(probe, [p720, p1080])
    assert matched is not None
    assert matched.name == "720p"

    # Non-compliant because of 8ch audio & jpn subtitle
    compliant, _reason = is_file_compliant(
        Path("/tv/ep.mkv"),
        probe,
        matched,
        AudioProfile(name="a1"),
        SubtitleProfile(name="s1"),
    )
    assert compliant is False


def test_ffmpeg_command_builder_nvenc_and_loudnorm():
    probe = parse_ffprobe_output(_sample_probe_json(1920, 1080, "h264", "8000000", hdr=True))
    vid = VideoProfile.model_validate(
        {
            "name": "1080p",
            "max-height": 1188,
            "max-width": 1920,
            "target-kbps": 3000,
            "kbps-type": "vbr",
            "framerate": 24,
            "vid-codec": "hevc",
            "vid-ext": "mp4",
        }
    )
    aud = AudioProfile.model_validate(
        {
            "name": "a1",
            "downmix-8-channel": "yes",
            "downmix-6-channel": "yes",
            "keep-6-channel": "yes",
        }
    )
    sub = SubtitleProfile.model_validate({"name": "s1", "keep-sub-lang": ["eng"]})
    hw = HardwareAccelConfig.model_validate({"gpu-type": "nvidia"})

    ln_map = {
        1: LoudnormMeasurement(
            input_i="-26.0",
            input_tp="-2.0",
            input_lra="7.0",
            input_thresh="-36.0",
            target_offset=3.0,
        )
    }
    cmd, encoder = build_encode_command(
        ffmpeg_path="/usr/bin/ffmpeg",
        input_path=Path("/tv/movie.mkv"),
        output_path=Path("/encode/abc/movie.mp4"),
        probe=probe,
        video_profile=vid,
        audio_profile=aud,
        subtitle_profile=sub,
        hw_config=hw,
        use_gpu=True,
        loudnorm_results=ln_map,
    )
    assert encoder == "hevc_nvenc"
    assert "hevc_nvenc" in cmd
    assert "-colorspace" in cmd
    # 8ch downmixed to 6ch + extra 2ch stereo track
    assert "-c:a:0" in cmd and "ac3" in cmd
    assert "-c:a:1" in cmd and "aac" in cmd
    # PGS subtitle skipped for mp4
    assert "-c:s" not in cmd
    assert "+faststart" in cmd


def test_parse_loudnorm_json():
    stderr = """
    [Parsed_loudnorm_0 @ 0x123]
    {
        "input_i" : "-24.50",
        "input_tp" : "-1.20",
        "input_lra" : "6.40",
        "input_thresh" : "-35.00",
        "output_i" : "-23.00",
        "output_tp" : "-1.00",
        "output_lra" : "6.00",
        "output_thresh" : "-33.50",
        "normalization_type" : "linear",
        "target_offset" : "1.50"
    }
    """
    parsed = parse_loudnorm_output(stderr)
    assert parsed is not None
    assert parsed.target_offset == 1.5


def test_bps_tag_enrich_and_projected_size():
    raw = {
        "format": {"format_name": "matroska,webm", "duration": "100.0"},
        "streams": [
            {
                "index": 0,
                "codec_type": "video",
                "codec_name": "hevc",
                "width": 1920,
                "height": 1080,
                "avg_frame_rate": "24/1",
                "tags": {"BPS": "2000000"},
            },
            {
                "index": 1,
                "codec_type": "audio",
                "codec_name": "aac",
                "channels": 2,
                "tags": {"language": "eng", "BPS": "128000"},
            },
            {
                "index": 2,
                "codec_type": "subtitle",
                "codec_name": "subrip",
                "tags": {"language": "eng"},
            },
        ],
    }
    probe = parse_ffprobe_output(raw)
    assert probe.video.bit_rate_kbps == 2000.0
    assert probe.audio_streams[0].bit_rate_kbps == 128.0

    aud = AudioProfile(name="a1")
    sub = SubtitleProfile(name="s1")
    enrich_probe_summary(probe, aud, sub)
    assert probe.audio_stream_count == 1
    assert probe.primary_audio_bitrate_kbps == 128.0
    assert probe.kept_audio_codecs == ["aac"]
    assert probe.subtitle_formats == ["subrip"]
    assert probe.has_target_subtitles is True

    vid = VideoProfile.model_validate(
        {
            "name": "1080p",
            "max-height": 1080,
            "max-width": 1920,
            "target-kbps": 3000,
            "kbps-type": "cbr",
            "framerate": 24,
            "vid-codec": "hevc",
            "vid-ext": "mkv",
        }
    )
    proj = estimate_projected_size_bytes(probe, vid, aud)
    assert proj is not None and proj > 0
    compliant, _ = is_file_compliant(Path("/tv/movie.mkv"), probe, vid, aud, sub)
    assert compliant is True

    # Non-HEVC source below target_kbps (2000 < 3000) -> HEVC capped at source bitrate
    h264_probe = probe.model_copy(
        update={"video": probe.video.model_copy(update={"codec_name": "h264"})}
    )
    h264_vid = vid.model_copy(update={"vid_codec": "h264"})
    effective = resolve_effective_video_profile(h264_probe, h264_vid)
    assert effective.vid_codec == "hevc"
    assert effective.target_kbps == 2000

    # Already HEVC below target_kbps -> capped at source bitrate (never increased)
    hevc_effective = resolve_effective_video_profile(probe, vid)
    assert hevc_effective.vid_codec == "hevc"
    assert hevc_effective.target_kbps == 2000

    # Source at/above target -> configured target unchanged
    above_probe = probe.model_copy(
        update={"video": probe.video.model_copy(update={"bit_rate_kbps": 4000.0})}
    )
    above_effective = resolve_effective_video_profile(above_probe, vid)
    assert above_effective.target_kbps == 3000

    # Unknown source bitrate -> configured target unchanged
    unknown_probe = probe.model_copy(
        update={"video": probe.video.model_copy(update={"bit_rate_kbps": None})}
    )
    unknown_effective = resolve_effective_video_profile(unknown_probe, vid)
    assert unknown_effective.target_kbps == 3000

    # The effective capped profile drives the actual FFmpeg video bitrate
    hw = HardwareAccelConfig.model_validate({"gpu-type": "nvidia"})
    cmd, _encoder = build_encode_command(
        ffmpeg_path="/usr/bin/ffmpeg",
        input_path=Path("/tv/movie.mkv"),
        output_path=Path("/encode/abc/movie.mkv"),
        probe=probe,
        video_profile=hevc_effective,
        audio_profile=aud,
        subtitle_profile=sub,
        hw_config=hw,
        use_gpu=True,
    )
    assert cmd[cmd.index("-b:v") + 1] == "2000k"


def _audio_issue_probe(codec: str = "dts", channels: int = 2, kbps: str = "512000",
                       languages: tuple[str, ...] = ("eng",)):
    streams: list[dict[str, object]] = [
        {
            "index": 0,
            "codec_type": "video",
            "codec_name": "hevc",
            "width": 1920,
            "height": 1080,
            "avg_frame_rate": "24/1",
            "tags": {"BPS": "2000000"},
        }
    ]
    for index, language in enumerate(languages, start=1):
        streams.append(
            {
                "index": index,
                "codec_type": "audio",
                "codec_name": codec,
                "channels": channels,
                "tags": {"language": language, "BPS": kbps},
            }
        )
    return parse_ffprobe_output(
        {"format": {"format_name": "matroska,webm", "duration": "100.0"}, "streams": streams}
    )


def _compliant_video_profile() -> VideoProfile:
    return VideoProfile.model_validate(
        {
            "name": "1080p",
            "max-height": 1080,
            "max-width": 1920,
            "target-kbps": 3000,
            "kbps-type": "cbr",
            "framerate": 24,
            "vid-codec": "hevc",
            "vid-ext": "mkv",
        }
    )


def test_audio_codec_bitrate_can_be_ignored_for_compliance():
    probe = _audio_issue_probe(codec="dts", channels=2, kbps="512000")
    vid = _compliant_video_profile()
    aud = AudioProfile(name="a1")
    sub = SubtitleProfile(name="s1")

    compliant, reason = is_file_compliant(Path("/tv/movie.mkv"), probe, vid, aud, sub)
    assert compliant is False
    assert "audio bitrate" in reason

    ignored, _ = is_file_compliant(
        Path("/tv/movie.mkv"), probe, vid, aud, sub, ignore_audio_codec_bitrate=True
    )
    assert ignored is True

    # dts is not one of the dropdown codecs.
    assert has_supported_audio_codecs(probe) is False


def test_has_supported_audio_codecs_accepts_profile_dropdown_options():
    for codec in ("aac", "ac3", "eac3", "opus"):
        assert has_supported_audio_codecs(_audio_issue_probe(codec=codec)) is True
    assert has_supported_audio_codecs(_audio_issue_probe(codec="mp3")) is False


def test_ignore_audio_codec_bitrate_keeps_language_and_downmix_checks():
    vid = _compliant_video_profile()
    sub = SubtitleProfile(name="s1")
    aud = AudioProfile(name="a1")

    # Extra audio language still fails even when codec/bitrate are ignored.
    multi = _audio_issue_probe(codec="aac", languages=("eng", "jpn"))
    ok, reason = is_file_compliant(
        Path("/tv/movie.mkv"), multi, vid, aud, sub, ignore_audio_codec_bitrate=True
    )
    assert ok is False
    assert "extra audio language" in reason

    # Missing stereo companion for a 6ch stream still fails.
    downmix = AudioProfile.model_validate(
        {"name": "a1", "keep-6-channel": "yes", "downmix-6-channel": "yes"}
    )
    six_ch = _audio_issue_probe(codec="aac", channels=6)
    ok, reason = is_file_compliant(
        Path("/tv/movie.mkv"), six_ch, vid, downmix, sub, ignore_audio_codec_bitrate=True
    )
    assert ok is False
    assert "missing 2ch stereo downmix" in reason


def test_mkvpropedit_real_track_numbers_and_safe_replace(tmp_path: Path):
    probe = parse_ffprobe_output(_sample_probe_json())
    cmd = build_mkvpropedit_args("/usr/bin/mkvpropedit", Path("/tv/ep.mkv"), probe)
    # Audio stream index 1 -> track:@2; subtitle stream index 2 -> track:@3
    assert "track:@2" in cmd
    assert "track:@3" in cmd

    out = tmp_path / "out.mkv"
    out.write_bytes(b"new-encoded-bytes")
    orig = tmp_path / "orig.avi"
    orig.write_bytes(b"old-avi")
    target = tmp_path / "orig.mkv"
    safe_replace_file(out, target, orig)
    assert target.read_bytes() == b"new-encoded-bytes"
    assert not orig.exists()
