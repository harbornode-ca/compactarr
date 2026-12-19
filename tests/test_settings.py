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
