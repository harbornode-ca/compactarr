"""Configuration models, validation, and legacy TOML import for Compactarr."""

from __future__ import annotations

import os
import re
import shutil
import tempfile
import tomllib
from pathlib import Path
from typing import Annotated, Any, Literal
from urllib.parse import urlparse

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
    """Raised when configuration validation or legacy import fails."""


class _BaseTomlModel(BaseModel):
    model_config = ConfigDict(populate_by_name=True, extra="forbid")


class ScanConfig(_BaseTomlModel):
    time: int = Field(default=2, ge=1, description="Minutes between library scans")


class WaitConfig(_BaseTomlModel):
    """Retry waits in minutes. Legacy TOML/JSON hours are converted during validation."""

    healthcheck_minutes: float = Field(default=30.0, gt=0, alias="healthcheck-minutes")
    encode_minutes: float = Field(default=30.0, gt=0, alias="encode-minutes")

    @model_validator(mode="before")
    @classmethod
    def _convert_legacy_hours(cls, value: Any) -> Any:
        if not isinstance(value, dict):
            return value
        data = dict(value)
        for new_key, old_key in (
            ("healthcheck-minutes", "healthcheck"),
            ("encode-minutes", "encode"),
        ):
            legacy = data.pop(old_key, None)
            if isinstance(legacy, (int, float)) and new_key not in data:
                data[new_key] = float(legacy) * 60.0
        return data

    @property
    def healthcheck_wait_minutes(self) -> float:
        return self.healthcheck_minutes

    @property
    def encode_wait_minutes(self) -> float:
        return self.encode_minutes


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
    host: str = Field(default="127.0.0.1", description="Saved bind address (used after restart)")
    port: int = Field(default=8383, ge=1, le=65535, description="Saved bind port (used after restart)")
    encode_dir: Path = Field(default=Path("/mnt/encode"), alias="encode-dir")
    ffmpeg_path: str = Field(default="/usr/bin/ffmpeg", alias="ffmpeg-path")
    mkvpropedit_path: str = Field(default="/usr/bin/mkvpropedit", alias="mkvpropedit-path")
    skip_savings_pct: float = Field(default=5.0, alias="skip-savings-pct", ge=0.0, le=100.0)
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
    encodes: int = Field(default=0, ge=0, le=8)
    health: int = Field(default=0, ge=0, le=8)


class HardwareAccelConfig(_BaseTomlModel):
    gpu_enabled: YesNoBool = Field(default=False, alias="gpu-enabled")
    gpu_type: Literal["nvidia", "intel", "amd"] = Field(default="nvidia", alias="gpu-type")
    allow_cpu: AllowCpuConfig = Field(default_factory=AllowCpuConfig, alias="allow-cpu")
    cpu: WorkerCountsConfig = Field(default_factory=lambda: WorkerCountsConfig(encodes=0, health=2))
    gpu: WorkerCountsConfig = Field(default_factory=lambda: WorkerCountsConfig(encodes=2, health=0))


    @model_validator(mode="after")
    def _enabled_modes_have_workers(self) -> HardwareAccelConfig:
        if self.allow_cpu.encode and self.cpu.encodes < 1:
            raise ValueError("CPU encoding is enabled but has no encode workers")
        if self.gpu_enabled and self.gpu.encodes < 1:
            raise ValueError("GPU encoding is enabled but has no encode workers")
        return self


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


class ProfileOverride(_BaseTomlModel):
    """Partial profile selection that inherits unspecified values from instance defaults."""

    vid: str | list[str] | None = None
    snd: str | None = None
    sub: str | None = None

    @field_validator("vid")
    @classmethod
    def _validate_vid(cls, value: str | list[str] | None) -> str | list[str] | None:
        if value is None:
            return value
        if isinstance(value, str):
            if not value.strip():
                raise ValueError("profile.vid must not be empty")
            return value
        if not value:
            raise ValueError("profile.vid list must not be empty")
        return value


class PathMapping(_BaseTomlModel):
    remote: str
    local: str

    @field_validator("remote", "local")
    @classmethod
    def _validate_not_empty(cls, value: str) -> str:
        if not value.strip():
            raise ValueError("path mapping values must not be empty")
        return value


class ConfiguredRootFolder(_BaseTomlModel):
    """Explicit per-root mapping and profile selection for the Settings UI."""

    remote_path: str = Field(alias="remote-path")
    local_path: str = Field(alias="local-path")
    video_profiles: Literal["all"] | list[str] = Field(alias="video-profiles")
    audio_profile: str = Field(alias="audio-profile")
    subtitle_profile: str = Field(alias="subtitle-profile")
    configured: bool = True

    @field_validator("remote_path", "local_path", "audio_profile", "subtitle_profile")
    @classmethod
    def _not_empty(cls, value: str) -> str:
        if not value.strip():
            raise ValueError("root folder configuration values must not be empty")
        return value.strip()

    @field_validator("video_profiles")
    @classmethod
    def _valid_video(cls, value: Literal["all"] | list[str]) -> Literal["all"] | list[str]:
        if value == "all":
            return value
        if not value or any(not item.strip() for item in value):
            raise ValueError("select at least one video profile or all")
        return value


class RootFolderOverride(_BaseTomlModel):
    path: str
    name: str | None = None
    profile: ProfileOverride = Field(default_factory=ProfileOverride)

    @field_validator("path")
    @classmethod
    def _validate_path(cls, value: str) -> str:
        if not value.strip():
            raise ValueError("root folder path must not be empty")
        return value

    @field_validator("name")
    @classmethod
    def _validate_name(cls, value: str | None) -> str | None:
        if value is not None and not ALNUM_NAME_RE.match(value):
            raise ValueError(f"Library name {value!r} must contain only A-Z, a-z, 0-9")
        return value


class ArrConfig(_BaseTomlModel):
    """Connection and profile settings for a Sonarr or Radarr instance."""

    name: str
    url: str
    api_key: str = Field(alias="api-key")
    path_mappings: list[PathMapping] = Field(default_factory=list, alias="path-mappings")
    profile: LibraryProfilesRef | None = None
    root_folders: list[RootFolderOverride] = Field(default_factory=list, alias="root-folders")
    configured_roots: list[ConfiguredRootFolder] = Field(
        default_factory=list, alias="configured-roots"
    )

    @field_validator("name")
    @classmethod
    def _validate_name(cls, value: str) -> str:
        if not ALNUM_NAME_RE.match(value):
            raise ValueError(f"Instance name {value!r} must contain only A-Z, a-z, 0-9")
        return value

    @field_validator("url")
    @classmethod
    def _validate_url(cls, value: str) -> str:
        parsed = urlparse(value.strip())
        if parsed.scheme not in {"http", "https"} or not parsed.netloc:
            raise ValueError(f"Invalid URL {value!r}; expected http(s)://host:port")
        return value.rstrip("/")

    @field_validator("api_key")
    @classmethod
    def _validate_api_key(cls, value: str) -> str:
        if not value.strip():
            raise ValueError("api-key must not be empty")
        return value.strip()

    @model_validator(mode="after")
    def _validate_root_folders_unique(self) -> ArrConfig:
        paths = [item.path for item in self.root_folders]
        if len(paths) != len(set(paths)):
            raise ValueError(f"Duplicate root-folder overrides in instance {self.name!r}")
        return self

    def resolve_profile(self, override: ProfileOverride | None = None) -> LibraryProfilesRef:
        profile = self.profile
        if profile is None:
            raise ValueError(f"Instance {self.name!r} has no default profile")
        if override is None:
            return profile
        return LibraryProfilesRef(
            vid=override.vid if override.vid is not None else profile.vid,
            snd=override.snd if override.snd is not None else profile.snd,
            sub=override.sub if override.sub is not None else profile.sub,
        )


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
    ch2: Literal["aac", "ac3", "eac3", "opus"] = Field(default="aac", alias="2ch")
    ch6: Literal["aac", "ac3", "eac3", "opus"] = Field(default="ac3", alias="6ch")
    ch8: Literal["aac", "ac3", "eac3", "opus"] = Field(default="eac3", alias="8ch")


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
    keep_8_channel: YesNoBool = Field(default=False, alias="keep-8-channel")
    keep_6_channel: YesNoBool = Field(default=True, alias="keep-6-channel")
    normalized: YesNoBool = True

    def channel_plan(self, source_channels: int) -> list[tuple[int, str]]:
        """Return ordered (output channels, codec) transformations for one source stream.

        ``keep-*`` preserves a native level. ``downmix-*`` sends that level to the next
        selected lower output. The 2-channel output is always the terminal fallback.
        Both keep and downmix at 6 channels are retained as a legacy request for a
        native 6-channel track plus a stereo companion.
        """
        codecs = self.codec
        if source_channels > 6:
            if self.keep_8_channel and not self.downmix_8_channel:
                return [(8, codecs.ch8)]
            if self.keep_6_channel:
                if self.downmix_6_channel and not self.keep_8_channel:
                    return [(6, codecs.ch6), (2, codecs.ch2)]
                return [(6, codecs.ch6)]
            return [(2, codecs.ch2)]
        if source_channels > 2:
            if self.keep_6_channel and self.downmix_6_channel:
                return [(6, codecs.ch6), (2, codecs.ch2)]
            if self.keep_6_channel:
                return [(6, codecs.ch6)]
            return [(2, codecs.ch2)]
        return [(2, codecs.ch2)]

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
    sonarr: list[ArrConfig] = Field(default_factory=list)
    radarr: list[ArrConfig] = Field(default_factory=list)
    video_profile: list[VideoProfile] = Field(default_factory=list, alias="video-profile")
    audio_profile: list[AudioProfile] = Field(default_factory=list, alias="audio-profile")
    subtitle_profile: list[SubtitleProfile] = Field(default_factory=list, alias="subtitle-profile")

    @model_validator(mode="after")
    def _validate_unique_names_and_refs(self) -> AppConfig:
        for kind, instances in (("Sonarr", self.sonarr), ("Radarr", self.radarr)):
            names = [inst.name for inst in instances]
            if len(names) != len(set(names)):
                raise ValueError(f"{kind} instance names must be unique")

        vid_map = {p.name: p for p in self.video_profile}
        if len(vid_map) != len(self.video_profile):
            raise ValueError("Video profile names must be unique")

        snd_map = {p.name: p for p in self.audio_profile}
        if len(snd_map) != len(self.audio_profile):
            raise ValueError("Audio profile names must be unique")

        sub_map = {p.name: p for p in self.subtitle_profile}
        if len(sub_map) != len(self.subtitle_profile):
            raise ValueError("Subtitle profile names must be unique")

        for kind, instances in (("Sonarr", self.sonarr), ("Radarr", self.radarr)):
            for inst in instances:
                if inst.configured_roots:
                    paths = [root.remote_path for root in inst.configured_roots]
                    if len(paths) != len(set(paths)):
                        raise ValueError(f"Duplicate configured root folders in instance {inst.name!r}")
                    for root in inst.configured_roots:
                        if not root.configured:
                            continue
                        refs = self._expand_video_refs(root.video_profiles)
                        if not refs:
                            raise ValueError(f"Instance {inst.name!r} has no matching video profiles")
                        for ref in refs:
                            if ref not in vid_map:
                                raise ValueError(
                                    f"Instance {inst.name!r} references unknown video-profile {ref!r}"
                                )
                        if root.audio_profile not in snd_map:
                            raise ValueError(
                                f"Instance {inst.name!r} references unknown audio-profile "
                                f"{root.audio_profile!r}"
                            )
                        if root.subtitle_profile not in sub_map:
                            raise ValueError(
                                f"Instance {inst.name!r} references unknown subtitle-profile "
                                f"{root.subtitle_profile!r}"
                            )
                    continue
                if inst.profile is None:
                    # A newly saved connection may not have its roots configured yet.
                    continue
                overrides = [None, *inst.root_folders]
                for override in overrides:
                    profile_override = override.profile if override is not None else None
                    selected = inst.resolve_profile(profile_override)
                    refs = self._expand_video_refs(selected.vid)
                    if not refs:
                        raise ValueError(f"Instance {inst.name!r} has no matching video profiles")
                    for ref in refs:
                        if ref not in vid_map:
                            raise ValueError(
                                f"Instance {inst.name!r} references unknown video-profile {ref!r}"
                            )
                    if selected.snd not in snd_map:
                        raise ValueError(
                            f"Instance {inst.name!r} references unknown audio-profile {selected.snd!r}"
                        )
                    if selected.sub not in sub_map:
                        raise ValueError(
                            f"Instance {inst.name!r} references unknown subtitle-profile {selected.sub!r}"
                        )
        return self

    def _expand_video_refs(self, vid: str | list[str]) -> list[str]:
        if isinstance(vid, str):
            if vid in {"auto", "all"}:
                return [profile.name for profile in self.video_profile]
            return [vid]
        return list(vid)

    def get_video_profiles_for_profiles(
        self, selection: LibraryProfilesRef
    ) -> list[VideoProfile]:
        """Return matching VideoProfiles ordered smallest area first."""
        vid_map = {p.name: p for p in self.video_profile}
        vid = selection.vid
        if isinstance(vid, str) and vid in {"auto", "all"}:
            profiles = list(self.video_profile)
        elif isinstance(vid, str):
            profiles = [vid_map[vid]]
        else:
            profiles = [vid_map[name] for name in vid]
        return sorted(profiles, key=lambda p: (p.max_width * p.max_height, p.max_height))

    def get_audio_profile(self, name: str) -> AudioProfile:
        return {p.name: p for p in self.audio_profile}[name]

    def get_subtitle_profile(self, name: str) -> SubtitleProfile:
        return {p.name: p for p in self.subtitle_profile}[name]

    def get_arr_instance(self, kind: str, name: str) -> ArrConfig | None:
        items = self.sonarr if kind == "sonarr" else self.radarr if kind == "radarr" else []
        return next((item for item in items if item.name == name), None)


def load_config(config_path: Path) -> AppConfig:
    """Strictly load a TOML document matching the current schema."""
    if not config_path.exists():
        raise ConfigValidationError(f"Configuration file not found: {config_path}")
    try:
        with config_path.open("rb") as fh:
            raw = tomllib.load(fh)
        return AppConfig.model_validate(raw)
    except Exception as exc:
        raise ConfigValidationError(f"Invalid configuration in {config_path}: {exc}") from exc


def import_legacy_config(config_path: Path) -> tuple[AppConfig, list[str]]:
    """Import an existing config.toml, dropping settings that moved elsewhere.

    Manual ``[[library]]`` entries and general host/port are no longer supported:
    libraries come from Sonarr/Radarr APIs and host/port come from environment variables.
    """
    if not config_path.exists():
        raise ConfigValidationError(f"Configuration file not found: {config_path}")
    try:
        with config_path.open("rb") as fh:
            raw = tomllib.load(fh)
    except Exception as exc:
        raise ConfigValidationError(f"Invalid configuration in {config_path}: {exc}") from exc

    warnings: list[str] = []
    if "library" in raw:
        count = len(raw["library"]) if isinstance(raw["library"], list) else 1
        raw.pop("library", None)
        warnings.append(
            f"Ignored {count} manual [[library]] entr{'y' if count == 1 else 'ies'} from "
            f"{config_path}; libraries are now created from Sonarr/Radarr root folders."
        )
    general = raw.get("general")
    if isinstance(general, dict):
        for key in ("host", "port"):
            if key in general:
                general.pop(key, None)
                warnings.append(
                    f"Ignored general.{key} from {config_path}; use COMPACTARR_HOST/"
                    "COMPACTARR_PORT environment variables instead."
                )
    try:
        return AppConfig.model_validate(raw), warnings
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

    if check_binaries:
        _check_executable(config.general.ffmpeg_path, "ffmpeg")
        _check_executable(config.general.ffprobe_path, "ffprobe")
        _check_executable(config.general.mkvpropedit_path, "mkvpropedit")
