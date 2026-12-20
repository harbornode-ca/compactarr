"""Database-backed application settings and legacy config.toml migration."""

from __future__ import annotations

import copy
import json
import logging
import os
from pathlib import Path
from typing import Any

from pydantic import ValidationError
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from compactarr.config import (
    AppConfig,
    ConfigValidationError,
    import_legacy_config,
)
from compactarr.db.models import AppSetting

logger = logging.getLogger(__name__)

SETTINGS_ROW_ID = 1
SETTINGS_SCHEMA_VERSION = 3


def default_config() -> AppConfig:
    """Sensible first-run defaults with standard video/audio/subtitle profiles."""
    return AppConfig.model_validate(
        {
            "general": {
                "encode-dir": os.environ.get("COMPACTARR_ENCODE_DIR", "/mnt/encode"),
            },
            "video-profile": [
                {
                    "name": "480p",
                    "max-height": 634,
                    "max-width": 792,
                    "target-kbps": 800,
                    "kbps-type": "cbr",
                    "framerate": 24,
                    "vid-codec": "hevc",
                    "vid-ext": "mkv",
                },
                {
                    "name": "720p",
                    "max-height": 792,
                    "max-width": 1480,
                    "target-kbps": 1750,
                    "kbps-type": "cbr",
                    "framerate": 24,
                    "vid-codec": "hevc",
                    "vid-ext": "mkv",
                },
                {
                    "name": "1080p",
                    "max-height": 1188,
                    "max-width": 1920,
                    "target-kbps": 3000,
                    "kbps-type": "cbr",
                    "framerate": 24,
                    "vid-codec": "hevc",
                    "vid-ext": "mkv",
                },
                {
                    "name": "2160p",
                    "max-height": 2160,
                    "max-width": 3840,
                    "target-kbps": 8000,
                    "kbps-type": "cbr",
                    "framerate": 24,
                    "vid-codec": "hevc",
                    "vid-ext": "mkv",
                },
            ],
            "audio-profile": [{"name": "english"}],
            "subtitle-profile": [{"name": "english"}],
        }
    )


def find_legacy_config_path() -> Path | None:
    env_val = os.environ.get("COMPACTARR_CONFIG")
    if env_val:
        candidate = Path(env_val)
        return candidate if candidate.exists() else None
    for candidate in (Path("config.toml"), Path("../config.toml")):
        if candidate.exists():
            return candidate
    return None


def migrate_stored_settings(raw: dict[str, Any], schema_version: int = 1) -> tuple[dict[str, Any], list[str]]:
    """Upgrade an older settings document without changing surviving user intent."""
    data = copy.deepcopy(raw)
    warnings: list[str] = []

    general = data.get("general")
    if isinstance(general, dict):
        # Schema 2 briefly stored bind values in settings. Bind configuration is
        # environment-only again; remove these keys before schema 3 validation.
        general.pop("host", None)
        general.pop("port", None)
        if schema_version < 2:
            wait = general.get("wait")
            if isinstance(wait, dict):
                # Schema 1 stored retry waits in hours under legacy keys.
                if "healthcheck-minutes" not in wait and isinstance(wait.get("healthcheck"), (int, float)):
                    wait["healthcheck-minutes"] = float(wait["healthcheck"]) * 60.0
                if "encode-minutes" not in wait and isinstance(wait.get("encode"), (int, float)):
                    wait["encode-minutes"] = float(wait["encode"]) * 60.0
                wait.pop("healthcheck", None)
                wait.pop("encode", None)

    hardware = data.get("hardware-accel")
    if isinstance(hardware, dict) and "gpu-enabled" not in hardware:
        gpu = hardware.get("gpu") if isinstance(hardware.get("gpu"), dict) else {}
        hardware["gpu-enabled"] = int(gpu.get("encodes") or 0) > 0

    for kind, label in (("sonarr", "Sonarr"), ("radarr", "Radarr")):
        entries = data.get(kind)
        if isinstance(entries, list) and len(entries) > 1:
            kept = entries[0]
            dropped = len(entries) - 1
            data[kind] = [kept]
            warnings.append(
                f"Settings upgrade kept the first configured {label} instance and dropped "
                f"{dropped} additional instance(s), as Compactarr now supports one {label} connection. "
                "Historical records were not deleted."
            )
    return data, warnings


class SettingsService:
    """Loads, validates, and persists the single settings document."""

    def __init__(self) -> None:
        self.warnings: list[str] = []
        self.imported_from: Path | None = None

    async def load(
        self,
        session_factory: async_sessionmaker[AsyncSession],
        *,
        import_legacy_path: Path | None = None,
    ) -> AppConfig:
        self.warnings = []
        self.imported_from = None
        async with session_factory() as session:
            row = await session.get(AppSetting, SETTINGS_ROW_ID)
        if row is not None:
            try:
                data = json.loads(row.data)
                if row.schema_version < SETTINGS_SCHEMA_VERSION:
                    data, migration_warnings = migrate_stored_settings(data, row.schema_version)
                    self.warnings.extend(migration_warnings)
                    config = AppConfig.model_validate(data)
                    await self.save(session_factory, config)
                    for warning in migration_warnings:
                        logger.warning("%s", warning)
                    return config
                return AppConfig.model_validate(data)
            except (json.JSONDecodeError, ValidationError, ValueError, TypeError) as exc:
                message = f"Stored settings are invalid and defaults were loaded: {exc}"
                logger.error(message)
                self.warnings.append(message)
                config = default_config()
                await self.save(session_factory, config)
                return config

        # No persisted settings yet: one-time import from legacy config.toml when present.
        legacy_path = import_legacy_path or find_legacy_config_path()
        if legacy_path is not None:
            try:
                config, import_warnings = import_legacy_config(legacy_path)
            except ConfigValidationError as exc:
                message = (
                    f"Could not import legacy {legacy_path}: {exc}. Started with defaults; "
                    "adjust settings in the Settings page."
                )
                logger.warning(message)
                self.warnings.append(message)
                config = default_config()
            else:
                self.warnings.extend(import_warnings)
                self.imported_from = legacy_path
                for warning in import_warnings:
                    logger.warning("%s", warning)
                logger.info("Imported legacy settings from %s into the database", legacy_path)
        else:
            config = default_config()

        await self.save(session_factory, config)
        return config

    async def save(
        self, session_factory: async_sessionmaker[AsyncSession], config: AppConfig
    ) -> None:
        payload = config.model_dump(mode="json", by_alias=True)
        encoded = json.dumps(payload, sort_keys=True)
        async with session_factory() as session:
            row = await session.get(AppSetting, SETTINGS_ROW_ID)
            if row is None:
                session.add(
                    AppSetting(id=SETTINGS_ROW_ID, schema_version=SETTINGS_SCHEMA_VERSION, data=encoded)
                )
            else:
                row.data = encoded
                row.schema_version = SETTINGS_SCHEMA_VERSION
            await session.commit()


def redacted_settings(config: AppConfig) -> dict[str, Any]:
    """Return settings JSON with API keys removed for UI/API display."""
    data = config.model_dump(mode="json", by_alias=True)
    for kind in ("sonarr", "radarr"):
        for entry in data.get(kind, []):
            key = entry.get("api-key") or entry.get("api_key") or ""
            has_key = bool(key)
            entry.pop("api_key", None)
            entry["api-key"] = ""
            entry["has_api_key"] = has_key
            entry["original_name"] = entry.get("name")
    return data


def merge_settings_payload(raw: dict[str, Any], existing: AppConfig) -> dict[str, Any]:
    """Merge redacted UI settings with stored API keys before validation.

    Blank API keys preserve the stored key for the same instance (matched by
    ``original_name`` first, then ``name``). New instances must supply a key.
    """
    payload = copy.deepcopy(raw)
    payload.pop("has_api_key", None)
    for kind in ("sonarr", "radarr"):
        entries = payload.get(kind)
        if not isinstance(entries, list):
            continue
        updated: list[Any] = []
        for entry in entries:
            if not isinstance(entry, dict):
                updated.append(entry)
                continue
            item = dict(entry)
            original_name = item.pop("original_name", None)
            item.pop("has_api_key", None)
            key_value = item.get("api-key", item.get("api_key"))
            if isinstance(key_value, str) and key_value.strip():
                normalized = key_value.strip()
                item.pop("api_key", None)
                item["api-key"] = normalized
            else:
                match_name = original_name or item.get("name")
                current = existing.get_arr_instance(kind, str(match_name)) if match_name else None
                if current is not None:
                    item.pop("api_key", None)
                    item["api-key"] = current.api_key
                else:
                    item.pop("api_key", None)
                    item["api-key"] = ""
            updated.append(item)
        payload[kind] = updated
    return payload
