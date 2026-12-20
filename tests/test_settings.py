"""Tests for database-backed settings, legacy import, and settings API."""

from pathlib import Path

import httpx
from httpx import ASGITransport, AsyncClient

from compactarr.config import AppConfig
from compactarr.db.models import AppSetting
from compactarr.db.session import create_db_engine, create_session_factory, init_db
from compactarr.main import create_app
from compactarr.settings import (
    SettingsService,
    merge_settings_payload,
    redacted_settings,
)


def _config(lib_dir: Path | None = None) -> AppConfig:
    data: dict[str, object] = {
        "general": {"encode-dir": "/tmp/encode"},
        "video-profile": [
            {
                "name": "v1",
                "max-height": 1080,
                "max-width": 1920,
                "target-kbps": 3000,
                "kbps-type": "vbr",
                "framerate": 24,
                "vid-codec": "hevc",
                "vid-ext": "mkv",
            }
        ],
        "audio-profile": [{"name": "s1"}],
        "subtitle-profile": [{"name": "sub1"}],
    }
    if lib_dir is not None:
        data["sonarr"] = [
            {
                "name": "main",
                "url": "http://sonarr:8989",
                "api-key": "secret-key",
                "path-mappings": [{"remote": "/tv", "local": str(lib_dir)}],
                "profile": {"vid": "v1", "snd": "s1", "sub": "sub1"},
                "root-folders": [{"path": "/tv", "name": "tv"}],
            }
        ]
    return AppConfig.model_validate(data)


def _sonarr_transport(lib_dir: Path) -> httpx.MockTransport:
    def handler(request: httpx.Request) -> httpx.Response:
        if request.url.path == "/api/v3/rootfolder":
            assert request.headers.get("X-Api-Key") == "secret-key"
            return httpx.Response(200, json=[{"id": 1, "path": "/tv"}])
        return httpx.Response(404, json={"message": "not found"})

    return httpx.MockTransport(handler)


async def test_settings_roundtrip_and_legacy_import(tmp_path: Path, monkeypatch):
    monkeypatch.setattr("compactarr.settings.find_legacy_config_path", lambda: None)
    engine = create_db_engine(":memory:")
    await init_db(engine)
    session_factory = create_session_factory(engine)
    service = SettingsService()

    loaded = await service.load(session_factory)
    assert {profile.name for profile in loaded.video_profile} == {
        "480p",
        "720p",
        "1080p",
        "2160p",
    }

    saved = _config()
    await service.save(session_factory, saved)
    loaded = await service.load(session_factory)
    assert loaded.general.encode_dir == Path("/tmp/encode")
    assert loaded.video_profile[0].name == "v1"

    async with session_factory() as session:
        row = await session.get(AppSetting, 1)
        assert row is not None and "v1" in row.data

    # Fresh DB auto-imports a legacy TOML once and reports dropped settings.
    engine2 = create_db_engine(":memory:")
    await init_db(engine2)
    sf2 = create_session_factory(engine2)
    legacy = tmp_path / "legacy.toml"
    legacy.write_text(
        """
[general]
port = 8000
encode-dir = "/tmp/legacy-encode"

[[library]]
name = "tv"
path = "/tmp/tv"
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
    service2 = SettingsService()
    imported = await service2.load(sf2, import_legacy_path=legacy)
    assert imported.general.encode_dir == Path("/tmp/legacy-encode")
    assert len(imported.video_profile) == 1
    assert service2.imported_from == legacy
    assert any("[[library]]" in warning for warning in service2.warnings)
    await engine.dispose()
    await engine2.dispose()


async def test_settings_invalid_legacy_falls_back_with_warning(tmp_path: Path, monkeypatch):
    monkeypatch.setattr("compactarr.settings.find_legacy_config_path", lambda: None)
    engine = create_db_engine(":memory:")
    await init_db(engine)
    session_factory = create_session_factory(engine)
    bad = tmp_path / "bad.toml"
    bad.write_text("[[video-profile]]\nname = 'bad name!'\n", encoding="utf-8")
    service = SettingsService()
    loaded = await service.load(session_factory, import_legacy_path=bad)
    assert {profile.name for profile in loaded.video_profile} == {
        "480p",
        "720p",
        "1080p",
        "2160p",
    }
    assert any("Could not import legacy" in warning for warning in service.warnings)
    await engine.dispose()


def test_redaction_and_secret_merge(tmp_path: Path):
    cfg = _config(tmp_path)
    redacted = redacted_settings(cfg)
    entry = redacted["sonarr"][0]
    assert entry["api-key"] == ""
    assert entry["has_api_key"] is True
    assert "secret-key" not in str(redacted)

    payload = redacted_settings(cfg)
    payload["sonarr"][0]["api-key"] = ""
    payload["sonarr"][0]["name"] = "renamed"
    merged = merge_settings_payload(payload, cfg)
    assert merged["sonarr"][0]["api-key"] == "secret-key"
    assert merged["sonarr"][0]["name"] == "renamed"
    assert "original_name" not in merged["sonarr"][0]

    payload["sonarr"][0]["api-key"] = "new-secret"
    merged = merge_settings_payload(payload, cfg)
    assert merged["sonarr"][0]["api-key"] == "new-secret"


async def test_settings_api_redacts_preserves_and_applies(tmp_path: Path):
    lib_dir = tmp_path / "tv"
    lib_dir.mkdir()
    transport = _sonarr_transport(lib_dir)
    app = create_app(
        config=_config(lib_dir),
        db_path=":memory:",
        start_scheduler=False,
        validate_environment=False,
        arr_transport=transport,
    )
    async with (
        app.router.lifespan_context(app),
        AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as client,
    ):
        page = await client.get("/settings")
        assert page.status_code == 200
        assert "Settings" in page.text

        res = await client.get("/api/settings")
        assert res.status_code == 200
        body = res.json()
        assert body["settings"]["sonarr"][0]["api-key"] == ""
        assert body["settings"]["sonarr"][0]["has_api_key"] is True
        assert body["libraries"][0]["name"] == "tv"
        assert body["libraries"][0]["local_root"] == str(lib_dir)

        settings = body["settings"]
        settings["general"]["scan"]["time"] = 7
        settings["sonarr"][0]["api-key"] = ""
        put = await client.put("/api/settings", json={"settings": settings})
        assert put.status_code == 200, put.text
        assert put.json()["settings"]["general"]["scan"]["time"] == 7
        assert app.state.config.general.scan.time == 7
        assert app.state.scheduler.config.general.scan.time == 7
        assert app.state.config.sonarr[0].api_key == "secret-key"

        async with app.state.session_factory() as session:
            row = await session.get(AppSetting, 1)
            assert row is not None and "secret-key" in row.data

        test_res = await client.post(
            "/api/settings/test-connection",
            json={
                "kind": "sonarr",
                "url": "http://sonarr:8989",
                "api_key": "",
                "original_name": "main",
            },
        )
        assert test_res.status_code == 200
        assert test_res.json()["root_folders"][0]["path"] == "/tv"

        bad = await client.put("/api/settings", json={"settings": {"sonarr": "bad"}})
        assert bad.status_code == 422
        assert isinstance(bad.json()["detail"], list)
        assert isinstance(bad.json()["detail"][0], str)


async def test_schema_one_migration_converts_units_and_keeps_first_instance():
    from compactarr.db.models import AppSetting

    engine = create_db_engine(":memory:")
    await init_db(engine)
    session_factory = create_session_factory(engine)
    legacy = {
        "general": {
            "encode-dir": "/tmp/encode",
            "wait": {"healthcheck": 12, "encode": 24},
        },
        "hardware-accel": {
            "gpu-type": "nvidia",
            "cpu": {"encodes": 0, "health": 2},
            "gpu": {"encodes": 2, "health": 0},
        },
        "sonarr": [
            {"name": "first", "url": "http://a:8989", "api-key": "a"},
            {"name": "second", "url": "http://b:8989", "api-key": "b"},
        ],
        "video-profile": [],
        "audio-profile": [],
        "subtitle-profile": [],
    }
    import json

    async with session_factory() as session:
        session.add(AppSetting(id=1, schema_version=1, data=json.dumps(legacy)))
        await session.commit()
    service = SettingsService()
    cfg = await service.load(session_factory)
    assert cfg.general.wait.healthcheck_wait_minutes == 720
    assert cfg.general.wait.encode_wait_minutes == 1440
    assert cfg.general.port == 8000
    assert cfg.hardware_accel.gpu_enabled is True
    assert [item.name for item in cfg.sonarr] == ["first"]
    assert any("dropped 1 additional" in warning for warning in service.warnings)


async def test_profile_dialog_endpoints_save_immediately():
    app = create_app(
        config=_config(),
        db_path=":memory:",
        start_scheduler=False,
        validate_environment=False,
    )
    async with (
        app.router.lifespan_context(app),
        AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as client,
    ):
        created = await client.post(
            "/api/settings/profiles/subtitle",
            json={"name": "japanese", "keep-sub-lang": ["jpn", "eng"]},
        )
        assert created.status_code == 200, created.text
        assert any(p.name == "japanese" for p in app.state.config.subtitle_profile)
        assert any(
            p.name == "japanese" for p in app.state.scheduler.config.subtitle_profile
        )

        duplicate = await client.post(
            "/api/settings/profiles/subtitle",
            json={"name": "japanese", "keep-sub-lang": ["jpn"]},
        )
        assert duplicate.status_code == 422

        removed = await client.delete("/api/settings/profiles/subtitle/sub1")
        assert removed.status_code == 200
        assert all(p.name != "sub1" for p in app.state.config.subtitle_profile)


def test_audio_channel_plan_examples():
    from compactarr.config import AudioProfile

    only_two = AudioProfile.model_validate(
        {"name": "two", "keep-8-channel": False, "keep-6-channel": False,
         "downmix-8-channel": False, "downmix-6-channel": False}
    )
    assert only_two.channel_plan(8) == [(2, "aac")]
    assert only_two.channel_plan(6) == [(2, "aac")]

    downmix_eight_to_six = AudioProfile.model_validate(
        {"name": "mix", "downmix-8-channel": True, "keep-6-channel": True,
         "downmix-6-channel": False}
    )
    assert downmix_eight_to_six.channel_plan(8) == [(6, "ac3")]

    keep_eight = AudioProfile.model_validate(
        {"name": "eight", "keep-8-channel": True, "downmix-8-channel": False,
         "keep-6-channel": False}
    )
    assert keep_eight.channel_plan(8) == [(8, "eac3")]


async def test_root_configuration_saves_and_protects_referenced_profiles(tmp_path: Path):
    lib_dir = tmp_path / "tv"
    lib_dir.mkdir()
    app = create_app(
        config=_config(lib_dir),
        db_path=":memory:",
        start_scheduler=False,
        validate_environment=False,
        arr_transport=_sonarr_transport(lib_dir),
    )
    async with (
        app.router.lifespan_context(app),
        AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as client,
    ):
        saved = await client.put(
            "/api/settings/arr/sonarr",
            json={
                "configured_roots": [
                    {
                        "remote-path": "/tv",
                        "local-path": str(lib_dir),
                        "video-profiles": ["v1"],
                        "audio-profile": "s1",
                        "subtitle-profile": "sub1",
                        "configured": True,
                    }
                ]
            },
        )
        assert saved.status_code == 200, saved.text
        roots = app.state.config.sonarr[0].configured_roots
        assert roots[0].local_path == str(lib_dir)
        assert saved.json()["libraries"][0]["local_root"] == str(lib_dir)

        blocked = await client.delete("/api/settings/profiles/video/v1")
        assert blocked.status_code == 422
        assert any("unknown video-profile" in item for item in blocked.json()["detail"])


def test_saved_bind_values_preserve_legacy_port_and_prefer_saved_values(tmp_path: Path):
    import json
    import sqlite3

    from compactarr.main import _saved_bind_values

    db = tmp_path / "bind.db"
    connection = sqlite3.connect(db)
    connection.execute("CREATE TABLE settings (id INTEGER PRIMARY KEY, schema_version INTEGER, data TEXT)")
    connection.execute(
        "INSERT INTO settings VALUES (1, 1, ?)",
        (json.dumps({"general": {}}),),
    )
    connection.commit()
    connection.close()
    assert _saved_bind_values(str(db)) == ("127.0.0.1", 8000)

    connection = sqlite3.connect(db)
    connection.execute(
        "UPDATE settings SET schema_version = 2, data = ? WHERE id = 1",
        (json.dumps({"general": {"host": "0.0.0.0", "port": 9001}}),),
    )
    connection.commit()
    connection.close()
    assert _saved_bind_values(str(db)) == ("0.0.0.0", 9001)


async def test_root_configuration_all_selects_every_video_profile(tmp_path: Path):
    lib_dir = tmp_path / "tv"
    lib_dir.mkdir()
    app = create_app(
        config=_config(lib_dir),
        db_path=":memory:",
        start_scheduler=False,
        validate_environment=False,
        arr_transport=_sonarr_transport(lib_dir),
    )
    async with (
        app.router.lifespan_context(app),
        AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as client,
    ):
        response = await client.put(
            "/api/settings/arr/sonarr",
            json={
                "configured_roots": [
                    {
                        "remote-path": "/tv",
                        "local-path": str(lib_dir),
                        "video-profiles": "all",
                        "audio-profile": "s1",
                        "subtitle-profile": "sub1",
                        "configured": True,
                    }
                ]
            },
        )
        assert response.status_code == 200, response.text
        assert app.state.config.sonarr[0].configured_roots[0].video_profiles == "all"
