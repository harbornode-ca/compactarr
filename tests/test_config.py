"""Tests for configuration loading and startup validation."""

from pathlib import Path

import pytest

from compactarr.config import ConfigValidationError, load_config, startup_validate
from compactarr.db.session import validate_db_path


def test_load_repo_root_config():
    repo_config = Path(__file__).resolve().parents[1] / "config.example.toml"
    cfg = load_config(repo_config)
    assert len(cfg.video_profile) == 4
    assert len(cfg.audio_profile) >= 1
    assert len(cfg.subtitle_profile) >= 1
    assert cfg.audio_profile[0].keep_primary is True
    assert cfg.audio_profile[0].downmix_6_channel is False
    assert bool(cfg.general.host)
    assert 1 <= cfg.general.port <= 65535


def test_invalid_profile_reference(tmp_path: Path):
    bad_toml = tmp_path / "config.toml"
    bad_toml.write_text(
        """
[[library]]
name = "tv"
path = "/tmp"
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
    lib_dir = tmp_path / "tv"
    lib_dir.mkdir()
    encode_dir = tmp_path / "encode"
    cfg_file = tmp_path / "config.toml"
    cfg_file.write_text(
        f"""
[general]
encode-dir = "{encode_dir}"

[[library]]
name = "tv"
path = "{lib_dir}"
profile.vid = ["v1"]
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
    cfg = load_config(cfg_file)
    startup_validate(cfg, check_paths=True, check_binaries=False)
    assert encode_dir.exists()


def test_library_import_and_export_paths(tmp_path: Path):
    imp_dir = tmp_path / "import"
    exp_dir = tmp_path / "export"
    enc_dir = tmp_path / "encode"
    imp_dir.mkdir()
    exp_dir.mkdir()
    cfg_file = tmp_path / "config.toml"
    cfg_file.write_text(
        f"""
[general]
encode-dir = "{enc_dir}"

[[library]]
name = "tv"
import-path = "{imp_dir}"
export-path = "{exp_dir}"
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
    cfg = load_config(cfg_file)
    startup_validate(cfg, check_paths=True, check_binaries=False)
    assert cfg.library[0].effective_import_path == imp_dir
    assert cfg.library[0].effective_export_path == exp_dir
