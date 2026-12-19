"""Tests for configuration loading, validation, and legacy import."""

from pathlib import Path

import pytest

from compactarr.config import (
    ConfigValidationError,
    import_legacy_config,
    load_config,
    startup_validate,
)
from compactarr.db.session import validate_db_path


def test_load_repo_root_config():
    repo_config = Path(__file__).resolve().parents[1] / "config.example.toml"
    cfg = load_config(repo_config)
    assert len(cfg.video_profile) == 4
    assert len(cfg.audio_profile) >= 1
    assert len(cfg.subtitle_profile) >= 1
    assert cfg.audio_profile[0].keep_primary is True
    assert cfg.audio_profile[0].downmix_6_channel is False
    assert cfg.sonarr == []
    assert cfg.radarr == []


def test_invalid_instance_profile_reference(tmp_path: Path):
    bad_toml = tmp_path / "config.toml"
    bad_toml.write_text(
        """
[[sonarr]]
name = "main"
url = "http://sonarr:8989"
api-key = "secret"
profile.vid = "missing"
profile.snd = "s1"
profile.sub = "sub1"

[[video-profile]]
name = "v1"
max-height = 1080
max-width = 1920
target-kbps = 3000
kbps-type = "vbr"
framerate = 24
vid-codec = "hevc"
vid-ext = "mkv"

[[audio-profile]]
name = "s1"

[[subtitle-profile]]
name = "sub1"
""",
        encoding="utf-8",
    )
    with pytest.raises(ConfigValidationError, match="unknown video-profile"):
        load_config(bad_toml)


def test_legacy_import_drops_libraries_and_host_port(tmp_path: Path):
    cfg_file = tmp_path / "config.toml"
    cfg_file.write_text(
        """
[general]
host = "0.0.0.0"
port = 9000
encode-dir = "/tmp/encode"

[[library]]
name = "tv"
path = "/tmp"
profile.vid = "v1"
profile.snd = "s1"
profile.sub = "sub1"

[[video-profile]]
name = "v1"
max-height = 1080
max-width = 1920
target-kbps = 3000
kbps-type = "vbr"
framerate = 24
vid-codec = "hevc"
vid-ext = "mkv"

[[audio-profile]]
name = "s1"

[[subtitle-profile]]
name = "sub1"
""",
        encoding="utf-8",
    )
    cfg, warnings = import_legacy_config(cfg_file)
    assert cfg.general.encode_dir == Path("/tmp/encode")
    assert len(cfg.video_profile) == 1
    assert any("[[library]]" in item for item in warnings)
    assert any("general.host" in item for item in warnings)
    assert any("general.port" in item for item in warnings)


def test_root_folder_profile_override_merges_and_validates(tmp_path: Path):
    cfg_file = tmp_path / "config.toml"
    cfg_file.write_text(
        """
[[radarr]]
name = "main"
url = "http://radarr:7878"
api-key = "secret"
path-mappings = [{ remote = "/movies", local = "/media/movies" }]
profile.vid = "v1"
profile.snd = "s1"
profile.sub = "sub1"

[[radarr.root-folders]]
path = "/movies"
name = "moviesOverride"
profile.vid = ["v1"]

[[video-profile]]
name = "v1"
max-height = 1080
max-width = 1920
target-kbps = 3000
kbps-type = "vbr"
framerate = 24
vid-codec = "hevc"
vid-ext = "mkv"

[[audio-profile]]
name = "s1"

[[subtitle-profile]]
name = "sub1"
""",
        encoding="utf-8",
    )
    cfg = load_config(cfg_file)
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
    cfg_file = tmp_path / "config.toml"
    cfg_file.write_text(
        f"""
[general]
encode-dir = "{encode_dir}"
""",
        encoding="utf-8",
    )
    cfg = load_config(cfg_file)
    startup_validate(cfg, check_paths=True, check_binaries=False)
    assert encode_dir.exists()
