"""Tests for configuration models, validation, and startup checks."""

from pathlib import Path

import pytest

from compactarr.config import (
    AppConfig,
    ConfigValidationError,
    startup_validate,
)
from compactarr.db.session import validate_db_path
from compactarr.settings import default_config


def _video(name: str = "v1") -> dict[str, object]:
    return {
        "name": name,
        "max-height": 1080,
        "max-width": 1920,
        "target-kbps": 3000,
        "kbps-type": "vbr",
        "framerate": 24,
        "vid-codec": "hevc",
        "vid-ext": "mkv",
    }


def test_default_config_has_expected_profiles_and_safe_defaults():
    cfg = default_config()
    assert len(cfg.video_profile) == 4
    assert len(cfg.audio_profile) >= 1
    assert len(cfg.subtitle_profile) >= 1
    assert cfg.audio_profile[0].keep_primary is True
    assert cfg.audio_profile[0].downmix_6_channel is False
    assert cfg.general.skip_savings_pct == 5
    assert cfg.general.copy_before_encode is False
    assert cfg.hardware_accel.gpu_enabled is False
    assert cfg.sonarr == []
    assert cfg.radarr == []


def test_invalid_instance_profile_reference():
    with pytest.raises(Exception, match="unknown video-profile"):
        AppConfig.model_validate(
            {
                "sonarr": [
                    {
                        "name": "main",
                        "url": "http://sonarr:8989",
                        "api-key": "secret",
                        "profile": {"vid": "missing", "snd": "s1", "sub": "sub1"},
                    }
                ],
                "video-profile": [_video()],
                "audio-profile": [{"name": "s1"}],
                "subtitle-profile": [{"name": "sub1"}],
            }
        )


def test_root_folder_profile_override_merges_and_validates():
    cfg = AppConfig.model_validate(
        {
            "radarr": [
                {
                    "name": "main",
                    "url": "http://radarr:7878",
                    "api-key": "secret",
                    "path-mappings": [{"remote": "/movies", "local": "/media/movies"}],
                    "profile": {"vid": "v1", "snd": "s1", "sub": "sub1"},
                    "root-folders": [
                        {
                            "path": "/movies",
                            "name": "moviesOverride",
                            "profile": {"vid": ["v1"]},
                        }
                    ],
                }
            ],
            "video-profile": [_video()],
            "audio-profile": [{"name": "s1"}],
            "subtitle-profile": [{"name": "sub1"}],
        }
    )
    instance = cfg.radarr[0]
    override = instance.root_folders[0]
    merged = instance.resolve_profile(override.profile)
    assert merged.vid == ["v1"]
    assert merged.snd == "s1"
    assert merged.sub == "sub1"


def test_validate_db_path_accepts_memory_and_writable_paths(tmp_path: Path):
    validate_db_path(":memory:")
    nested_db = tmp_path / "nested" / "compactarr.db"
    validate_db_path(nested_db)
    assert nested_db.parent.is_dir()


def test_validate_db_path_rejects_invalid_parent_and_directory_file(tmp_path: Path):
    blocker = tmp_path / "blocker"
    blocker.write_text("not a directory", encoding="utf-8")
    with pytest.raises(ConfigValidationError, match="Database path is not readable/writable"):
        validate_db_path(blocker / "compactarr.db")

    db_dir = tmp_path / "dbdir"
    db_dir.mkdir()
    with pytest.raises(ConfigValidationError, match="database path is not a regular file"):
        validate_db_path(db_dir)


def test_startup_validate_checks_rw_dirs(tmp_path: Path):
    encode_dir = tmp_path / "encode"
    cfg = AppConfig.model_validate({"general": {"encode-dir": str(encode_dir)}})
    startup_validate(cfg, check_paths=True, check_binaries=False)
    assert encode_dir.exists()
