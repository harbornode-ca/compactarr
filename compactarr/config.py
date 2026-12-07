"""Configuration loading and startup validation for Compactarr."""

from __future__ import annotations

import os
import re
import shutil
import tempfile
import tomllib
from pathlib import Path
from typing import Annotated, Any, Literal

from pydantic import BaseModel, BeforeValidator, ConfigDict, Field, field_validator, model_validator

ALNUM_NAME_RE = re.compile(r"^[A-Za-z0-9]+$")


def _coerce_yes_no(value: Any) -> bool:
    """Coerce TOML 'yes'/'no' strings or booleans to bool."""
    if isinstance(value, bool):
        return value
    if isinstance(value, str):
        normalized = value.strip().lower()
        if normalized in {"yes", "true", "1", "on"}:
            return True
        if normalized in {"no", "false", "0", "off"}:
            return False
    raise ValueError(f"Expected 'yes'/'no' or boolean, got {value!r}")


YesNoBool = Annotated[bool, BeforeValidator(_coerce_yes_no)]


class ConfigValidationError(Exception):
    """Raised when config.toml or runtime environment validation fails."""


class _BaseTomlModel(BaseModel):
    model_config = ConfigDict(populate_by_name=True, extra="forbid")


class ScanConfig(_BaseTomlModel):
    time: int = Field(default=2, ge=1, description="Minutes between library scans")


class WaitConfig(_BaseTomlModel):
    healthcheck: float = Field(default=12.0, gt=0, description="Hours before retrying health check")
    encode: float = Field(default=24.0, gt=0, description="Hours before retrying encode")


class RetryConfig(_BaseTomlModel):
    healthcheck: int = Field(default=2, ge=0, description="Max health check retries")
    encode: int = Field(default=2, ge=0, description="Max encode retries")


class StabilityConfig(_BaseTomlModel):
    window_seconds: float = Field(
        default=5.0,
        alias="window-seconds",
        gt=0,
        description="Seconds a file's size and mtime must stay unchanged before health check",
    )
    timeout_minutes: float = Field(
        default=30.0,
        alias="timeout-minutes",
        gt=0,
        description="Minutes a file may keep changing before it is marked failed",
    )


class GeneralConfig(_BaseTomlModel):
    host: str = "127.0.0.1"
    port: int = Field(default=8000, ge=1, le=65535)
    encode_dir: Path = Field(default=Path("/mnt/encode"), alias="encode-dir")
    ffmpeg_path: str = Field(default="/usr/bin/ffmpeg", alias="ffmpeg-path")
    mkvpropedit_path: str = Field(default="/usr/bin/mkvpropedit", alias="mkvpropedit-path")
    skip_savings_pct: float = Field(default=0.0, alias="skip-savings-pct", ge=0.0, le=100.0)
    scan: ScanConfig = Field(default_factory=ScanConfig)
    wait: WaitConfig = Field(default_factory=WaitConfig)
    retry: RetryConfig = Field(default_factory=RetryConfig)
    stability: StabilityConfig = Field(default_factory=StabilityConfig)

    @property
    def ffprobe_path(self) -> str:
        """Resolve ffprobe alongside ffmpeg-path or via PATH."""
        ffmpeg = Path(self.ffmpeg_path)
        sibling = ffmpeg.parent / "ffprobe"
        if sibling.exists():
            return str(sibling)
        return shutil.which("ffprobe") or "ffprobe"


class AllowCpuConfig(_BaseTomlModel):
    encode: YesNoBool = False
    health: YesNoBool = True


class WorkerCountsConfig(_BaseTomlModel):
    encodes: int = Field(default=0, ge=0)
    health: int = Field(default=0, ge=0)


class HardwareAccelConfig(_BaseTomlModel):
    gpu_type: Literal["nvidia", "intel", "amd"] = Field(default="nvidia", alias="gpu-type")
    allow_cpu: AllowCpuConfig = Field(default_factory=AllowCpuConfig, alias="allow-cpu")
    cpu: WorkerCountsConfig = Field(default_factory=lambda: WorkerCountsConfig(encodes=0, health=2))
    gpu: WorkerCountsConfig = Field(default_factory=lambda: WorkerCountsConfig(encodes=2, health=0))


class LibraryProfilesRef(_BaseTomlModel):
    vid: str | list[str]
    snd: str
    sub: str

    @field_validator("vid")
    @classmethod
    def _validate_vid(cls, value: str | list[str]) -> str | list[str]:
        if isinstance(value, str):
            if not value.strip():
                raise ValueError("profile.vid must not be empty")
            return value
        if not value:
            raise ValueError("profile.vid list must not be empty")
        return value


class LibraryConfig(_BaseTomlModel):
    name: str
    path: Path | None = None
    import_path: Path | None = Field(default=None, alias="import-path")
    export_path: Path | None = Field(default=None, alias="export-path")
    profile: LibraryProfilesRef

    @model_validator(mode="after")
    def _validate_paths(self) -> LibraryConfig:
        if self.path is None and (self.import_path is None or self.export_path is None):
            raise ValueError(
                f"Library {self.name!r} must specify 'path' or both 'import-path' and 'export-path'"
            )
        return self

    @property
    def effective_import_path(self) -> Path:
        path = self.import_path or self.path
        assert path is not None
        return path

    @property
    def effective_export_path(self) -> Path:
        path = self.export_path or self.path
        assert path is not None
        return path

    @field_validator("name")
    @classmethod
    def _validate_name(cls, value: str) -> str:
        if not ALNUM_NAME_RE.match(value):
            raise ValueError(f"Library name {value!r} must contain only A-Z, a-z, 0-9")
        return value


class VideoProfile(_BaseTomlModel):
    name: str
    max_height: int = Field(alias="max-height", gt=0)
    max_width: int = Field(alias="max-width", gt=0)
    target_kbps: int = Field(alias="target-kbps", gt=0)
    kbps_type: Literal["vbr", "cbr"] = Field(alias="kbps-type")
    framerate: int = Field(gt=0)
    vid_codec: Literal["h264", "hevc", "av1"] = Field(alias="vid-codec")
    vid_ext: Literal["mkv", "mp4"] = Field(alias="vid-ext")
    keep_10_bit: YesNoBool = Field(default=True, alias="keep-10-bit")
    check_hdr: YesNoBool = Field(default=True, alias="check-hdr")
    hdr_encode_setting: str = Field(
        default="-colorspace bt2020nc -color_trc smpte2084 -color_primaries bt2020 -pix_fmt yuv444p10le",
        alias="hdr-encode-setting",
    )

    @field_validator("name")
    @classmethod
    def _validate_name(cls, value: str) -> str:
        if not ALNUM_NAME_RE.match(value):
            raise ValueError(f"Video profile name {value!r} must contain only A-Z, a-z, 0-9")
        return value


class AudioCodecConfig(_BaseTomlModel):
    ch2: str = Field(default="aac", alias="2ch")
    ch6: str = Field(default="ac3", alias="6ch")


class AudioNormalizeConfig(_BaseTomlModel):
    lufs: float = -23.0
    target_lu: float = Field(default=8.0, alias="target-lu", gt=0)
    dbtp: float = 1.2
    max_lu: float = Field(default=15.0, alias="max-lu", gt=0)


class AudioProfile(_BaseTomlModel):
    name: str
    bitrate_per_ch: int = Field(default=64, alias="bitrate-per-ch", gt=0)
    keep_primary: YesNoBool = Field(default=True, alias="keep-primary")
    audio_languages: list[str] = Field(default_factory=lambda: ["eng"], alias="audio-languages")
    codec: AudioCodecConfig = Field(default_factory=AudioCodecConfig)
    normalize: AudioNormalizeConfig = Field(default_factory=AudioNormalizeConfig)
    downmix_8_channel: YesNoBool = Field(default=True, alias="downmix-8-channel")
    downmix_6_channel: YesNoBool = Field(default=False, alias="downmix-6-channel")
    keep_6_channel: YesNoBool = Field(default=True, alias="keep-6-channel")
    normalized: YesNoBool = True

    @field_validator("name")
    @classmethod
    def _validate_name(cls, value: str) -> str:
        if not ALNUM_NAME_RE.match(value):
            raise ValueError(f"Audio profile name {value!r} must contain only A-Z, a-z, 0-9")
        return value


class SubtitleProfile(_BaseTomlModel):
    name: str
    keep_sub_lang: list[str] = Field(default_factory=lambda: ["eng"], alias="keep-sub-lang")

    @field_validator("name")
    @classmethod
    def _validate_name(cls, value: str) -> str:
        if not ALNUM_NAME_RE.match(value):
            raise ValueError(f"Subtitle profile name {value!r} must contain only A-Z, a-z, 0-9")
        return value


class AppConfig(_BaseTomlModel):
    general: GeneralConfig = Field(default_factory=GeneralConfig)
    hardware_accel: HardwareAccelConfig = Field(
        default_factory=HardwareAccelConfig, alias="hardware-accel"
    )
    library: list[LibraryConfig] = Field(default_factory=list)
    video_profile: list[VideoProfile] = Field(default_factory=list, alias="video-profile")
    audio_profile: list[AudioProfile] = Field(default_factory=list, alias="audio-profile")
    subtitle_profile: list[SubtitleProfile] = Field(default_factory=list, alias="subtitle-profile")

    @model_validator(mode="after")
    def _validate_unique_names_and_refs(self) -> AppConfig:
        lib_names = [lib.name for lib in self.library]
        if len(lib_names) != len(set(lib_names)):
            raise ValueError("Library names must be unique")

        vid_map = {p.name: p for p in self.video_profile}
        if len(vid_map) != len(self.video_profile):
            raise ValueError("Video profile names must be unique")

        snd_map = {p.name: p for p in self.audio_profile}
        if len(snd_map) != len(self.audio_profile):
            raise ValueError("Audio profile names must be unique")

        sub_map = {p.name: p for p in self.subtitle_profile}
        if len(sub_map) != len(self.subtitle_profile):
            raise ValueError("Subtitle profile names must be unique")

        for lib in self.library:
            vid_refs = (
                list(vid_map.keys())
                if lib.profile.vid == "auto"
                else ([lib.profile.vid] if isinstance(lib.profile.vid, str) else lib.profile.vid)
            )
            if not vid_refs:
                raise ValueError(f"Library {lib.name!r} has no matching video profiles")
            for ref in vid_refs:
                if ref not in vid_map:
                    raise ValueError(
                        f"Library {lib.name!r} references unknown video-profile {ref!r}"
                    )
            if lib.profile.snd not in snd_map:
                raise ValueError(
                    f"Library {lib.name!r} references unknown audio-profile {lib.profile.snd!r}"
                )
            if lib.profile.sub not in sub_map:
                raise ValueError(
                    f"Library {lib.name!r} references unknown subtitle-profile {lib.profile.sub!r}"
                )
        return self

    def get_video_profiles_for_library(self, lib: LibraryConfig) -> list[VideoProfile]:
        """Return the ordered list of VideoProfiles applicable to a library (smallest area first)."""
        vid_map = {p.name: p for p in self.video_profile}
        if lib.profile.vid == "auto":
            profiles = list(self.video_profile)
        elif isinstance(lib.profile.vid, str):
            profiles = [vid_map[lib.profile.vid]]
        else:
            profiles = [vid_map[name] for name in lib.profile.vid]
        return sorted(profiles, key=lambda p: (p.max_width * p.max_height, p.max_height))

    def get_audio_profile(self, name: str) -> AudioProfile:
        return {p.name: p for p in self.audio_profile}[name]

    def get_subtitle_profile(self, name: str) -> SubtitleProfile:
        return {p.name: p for p in self.subtitle_profile}[name]


def load_config(config_path: Path) -> AppConfig:
    """Load and validate config.toml."""
    if not config_path.exists():
        raise ConfigValidationError(f"Configuration file not found: {config_path}")
    try:
        with config_path.open("rb") as fh:
            raw = tomllib.load(fh)
        return AppConfig.model_validate(raw)
    except Exception as exc:
        raise ConfigValidationError(f"Invalid configuration in {config_path}: {exc}") from exc


def _check_rw_dir(directory: Path, label: str, create: bool = False) -> None:
    if create:
        directory.mkdir(parents=True, exist_ok=True)
    if not directory.exists() or not directory.is_dir():
        raise ConfigValidationError(f"{label} directory does not exist: {directory}")
    try:
        with tempfile.NamedTemporaryFile(dir=directory, prefix=".compactarr_rw_", delete=True) as f:
            f.write(b"ok")
            f.flush()
    except OSError as exc:
        raise ConfigValidationError(
            f"{label} directory is not readable/writable ({directory}): {exc}"
        ) from exc


def _check_executable(binary_path: str, label: str) -> None:
    resolved = shutil.which(binary_path) if not os.path.isabs(binary_path) else binary_path
    if not resolved or not Path(resolved).is_file() or not os.access(resolved, os.X_OK):
        raise ConfigValidationError(f"{label} binary is not executable: {binary_path}")


def startup_validate(
    config: AppConfig,
    *,
    check_paths: bool = True,
    check_binaries: bool = True,
) -> None:
    """Validate runtime directories, permissions, and external binaries."""
    if check_paths:
        _check_rw_dir(config.general.encode_dir, "encode-dir", create=True)
        for lib in config.library:
            _check_rw_dir(lib.effective_import_path, f"library {lib.name!r} import", create=False)
            if lib.effective_export_path != lib.effective_import_path:
                _check_rw_dir(
                    lib.effective_export_path, f"library {lib.name!r} export", create=False
                )

    if check_binaries:
        _check_executable(config.general.ffmpeg_path, "ffmpeg")
        _check_executable(config.general.ffprobe_path, "ffprobe")
        _check_executable(config.general.mkvpropedit_path, "mkvpropedit")
