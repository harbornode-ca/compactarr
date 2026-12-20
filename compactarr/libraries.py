"""Sonarr/Radarr root-folder discovery and API-managed library registry."""

from __future__ import annotations

import hashlib
import logging
import re
from dataclasses import dataclass
from pathlib import Path

import httpx
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from compactarr.arr import ArrClient, ArrError
from compactarr.config import ALNUM_NAME_RE, AppConfig, ArrConfig, LibraryProfilesRef, PathMapping
from compactarr.db.models import ArrRootFolder, EncodeHistory, FileStatus, MediaFile

logger = logging.getLogger(__name__)


@dataclass(frozen=True)
class Library:
    """An API-managed library resolved from a Sonarr/Radarr root folder."""

    name: str
    kind: str
    instance_name: str
    remote_root: str
    local_root: Path
    profiles: LibraryProfilesRef


def _normalize_remote(path: str) -> str:
    stripped = path.rstrip("/")
    return stripped or "/"


def _prefix_match(path: str, prefix: str) -> str | None:
    """Return the relative suffix when ``path`` is equal to or under ``prefix``."""
    path_n = _normalize_remote(path)
    prefix_n = _normalize_remote(prefix)
    if prefix_n == "/":
        if path_n.startswith("/"):
            return path_n.lstrip("/")
        return None
    if path_n == prefix_n:
        return ""
    if path_n.startswith(prefix_n + "/"):
        return path_n[len(prefix_n) + 1 :]
    return None


def map_remote_to_local(remote_path: str, mappings: list[PathMapping]) -> Path:
    """Resolve a remote arr path into the local filesystem path."""
    best: tuple[int, PathMapping, str] | None = None
    for mapping in mappings:
        relative = _prefix_match(remote_path, mapping.remote)
        if relative is None:
            continue
        length = len(_normalize_remote(mapping.remote))
        if best is None or length > best[0]:
            best = (length, mapping, relative)
    if best is None:
        return Path(remote_path)
    _, mapping, relative = best
    base = Path(mapping.local)
    return base / relative if relative else base


def map_local_to_remote(
    local_root: Path,
    remote_root: str,
    mappings: list[PathMapping],
    local_path: Path,
) -> str:
    """Resolve a local library file path back to the path reported by arr."""
    effective_remote_root = remote_root
    for mapping in mappings:
        local_map = Path(mapping.local)
        try:
            local_root.relative_to(local_map)
        except ValueError:
            continue
        relative_root = local_root.relative_to(local_map)
        effective_remote_root = str(Path(mapping.remote) / relative_root)
        break
    try:
        relative = local_path.relative_to(local_root)
    except ValueError:
        relative = Path(local_path.name)
    return str(Path(effective_remote_root) / relative)


def _sanitize_name_component(path: str) -> str:
    base = Path(path).name or "root"
    cleaned = re.sub(r"[^A-Za-z0-9]", "", base)
    return cleaned or "root"


def _allocate_names(candidates: list[tuple[str, str, str, str | None]]) -> tuple[list[str], list[str]]:
    """Assign unique alphanumeric library names.

    Candidates are ``(kind, instance_name, remote_path, override_name)``.
    Returns ``(names, errors)`` aligned with the input order.
    """
    names: list[str | None] = [None] * len(candidates)
    errors: list[str] = []
    used: set[str] = set()

    for index, (_, _, _, override_name) in enumerate(candidates):
        if override_name is None:
            continue
        if override_name in used:
            errors.append(
                f"Library name {override_name!r} is used by more than one root folder; "
                "skipping duplicate"
            )
            continue
        used.add(override_name)
        names[index] = override_name

    for index, (kind, instance_name, remote_path, override_name) in enumerate(candidates):
        if override_name is not None:
            continue
        base = f"{instance_name}{_sanitize_name_component(remote_path)}"
        if not ALNUM_NAME_RE.match(base):
            base = re.sub(r"[^A-Za-z0-9]", "", base) or "library"
        candidate = base
        if candidate in used:
            suffix = hashlib.sha1(
                f"{kind}:{instance_name}:{remote_path}".encode()
            ).hexdigest()[:6]
            candidate = f"{base}{suffix}"
            counter = 1
            while candidate in used:
                candidate = f"{base}{suffix}{counter}"
                counter += 1
        used.add(candidate)
        names[index] = candidate

    return [name or "" for name in names], errors


class LibraryRegistry:
    """Maintains the current set of libraries discovered from arr root folders."""

    def __init__(
        self,
        config: AppConfig,
        session_factory: async_sessionmaker[AsyncSession],
        *,
        transport: httpx.AsyncBaseTransport | None = None,
        initial_libraries: list[Library] | None = None,
    ) -> None:
        self.config = config
        self.session_factory = session_factory
        self.transport = transport
        self.libraries: list[Library] = list(initial_libraries or [])
        self._by_name: dict[str, Library] = {lib.name: lib for lib in self.libraries}
        self.errors: list[str] = []
        self.last_sync_error: str | None = None

    def update_config(self, config: AppConfig) -> None:
        self.config = config

    def set_libraries(self, libraries: list[Library]) -> None:
        self.libraries = list(libraries)
        self._by_name = {lib.name: lib for lib in self.libraries}

    def list(self) -> list[Library]:
        return list(self.libraries)

    def get(self, name: str) -> Library | None:
        return self._by_name.get(name)

    def get_by_path(self, path: str | Path) -> Library | None:
        target = Path(path)
        best: Library | None = None
        best_len = -1
        for lib in self.libraries:
            try:
                target.relative_to(lib.local_root)
            except ValueError:
                continue
            length = len(str(lib.local_root))
            if length > best_len:
                best = lib
                best_len = length
        return best

    def _rebuild(self, rows: list[ArrRootFolder]) -> None:
        configured = {
            ("sonarr", inst.name): inst for inst in self.config.sonarr
        } | {("radarr", inst.name): inst for inst in self.config.radarr}
        candidates: list[tuple[str, str, str, str | None]] = []
        specs: list[tuple[str, ArrConfig, ArrRootFolder, LibraryProfilesRef, Path]] = []
        errors: list[str] = []

        sorted_rows = sorted(
            rows, key=lambda row: (row.kind, row.instance_name, row.remote_path)
        )
        for row in sorted_rows:
            instance = configured.get((row.kind, row.instance_name))
            if instance is None:
                continue
            override = next(
                (
                    item
                    for item in instance.root_folders
                    if _normalize_remote(item.path) == row.remote_path
                ),
                None,
            )
            configured_root = (
                next(
                    (
                        item
                        for item in instance.configured_roots
                        if _normalize_remote(item.remote_path) == row.remote_path
                    ),
                    None,
                )
                if instance.configured_roots
                else None
            )
            if instance.configured_roots:
                if configured_root is None or not configured_root.configured:
                    continue
                profiles = LibraryProfilesRef(
                    vid=configured_root.video_profiles,
                    snd=configured_root.audio_profile,
                    sub=configured_root.subtitle_profile,
                )
                local_root = Path(configured_root.local_path)
            else:
                if instance.profile is None:
                    continue
                profiles = instance.resolve_profile(override.profile if override else None)
                local_root = map_remote_to_local(row.remote_path, instance.path_mappings)
            if not local_root.exists() or not local_root.is_dir():
                errors.append(
                    f"{row.kind}/{row.instance_name} root {row.remote_path!r} maps to "
                    f"missing local directory {local_root}"
                )
            candidates.append(
                (
                    row.kind,
                    row.instance_name,
                    row.remote_path,
                    override.name if override else None,
                )
            )
            specs.append((row.kind, instance, row, profiles, local_root))

        names, name_errors = _allocate_names(candidates)
        errors.extend(name_errors)
        libraries: list[Library] = []
        for name, (kind, instance, row, profiles, local_root) in zip(names, specs, strict=True):
            if not name:
                continue
            libraries.append(
                Library(
                    name=name,
                    kind=kind,
                    instance_name=instance.name,
                    remote_root=_normalize_remote(row.remote_path),
                    local_root=local_root,
                    profiles=profiles,
                )
            )
        self.set_libraries(libraries)
        self.errors = errors
        for err in errors:
            logger.warning("Library sync: %s", err)

    async def load_cached(self) -> None:
        """Load the last synchronized root folders from SQLite without network calls."""
        async with self.session_factory() as session:
            rows = (await session.execute(select(ArrRootFolder))).scalars().all()
        self._rebuild(list(rows))

    async def refresh(self, *, publish_errors_to_log: bool = True) -> None:
        """Fetch root folders from all configured instances and replace cached rows."""
        configured = {
            ("sonarr", inst.name): ("sonarr", inst) for inst in self.config.sonarr
        } | {("radarr", inst.name): ("radarr", inst) for inst in self.config.radarr}
        network_errors: list[str] = []

        async with self.session_factory() as session:
            existing = (await session.execute(select(ArrRootFolder))).scalars().all()
            rows_by_instance: dict[tuple[str, str], list[ArrRootFolder]] = {}
            for row in existing:
                key = (row.kind, row.instance_name)
                if key not in configured:
                    await session.delete(row)
                    continue
                rows_by_instance.setdefault(key, []).append(row)

            for key, (kind, instance) in configured.items():
                client = ArrClient.from_config(kind, instance, transport=self.transport)
                try:
                    root_folders = await client.list_root_folders()
                except ArrError as exc:
                    msg = f"{kind}/{instance.name}: {exc}"
                    network_errors.append(msg)
                    if publish_errors_to_log:
                        logger.warning("Could not refresh root folders from %s", msg)
                    continue
                for row in rows_by_instance.get(key, []):
                    await session.delete(row)
                await session.flush()
                for root in root_folders:
                    path = str(root["path"])
                    remote_id = root.get("id") if isinstance(root.get("id"), int) else None
                    session.add(
                        ArrRootFolder(
                            kind=kind,
                            instance_name=instance.name,
                            remote_path=_normalize_remote(path),
                            remote_id=remote_id,
                        )
                    )
            await session.commit()
            rows = (await session.execute(select(ArrRootFolder))).scalars().all()

        self._rebuild(list(rows))
        if network_errors:
            self.errors.extend(network_errors)
            self.last_sync_error = "; ".join(network_errors)
        else:
            self.last_sync_error = None


async def reconcile_library_records(
    registry: LibraryRegistry, session_factory: async_sessionmaker[AsyncSession]
) -> int:
    """Re-key existing rows to API-derived library names and isolate removed libraries."""
    if not registry.libraries:
        return 0
    valid_names = {lib.name for lib in registry.list()}
    updated = 0
    async with session_factory() as session:
        rows = (await session.execute(select(MediaFile))).scalars().all()
        for row in rows:
            if row.library_name in valid_names:
                continue
            matched = registry.get_by_path(row.file_path)
            if matched is not None:
                row.library_name = matched.name
                histories = (
                    await session.execute(
                        select(EncodeHistory).where(EncodeHistory.media_file_id == row.id)
                    )
                ).scalars().all()
                for history in histories:
                    history.library_name = matched.name
                updated += 1
            else:
                if row.status not in {
                    FileStatus.HEALTH_CHECKING.value,
                    FileStatus.ENCODING.value,
                }:
                    row.status = FileStatus.IGNORED.value
                    row.next_retry_at = None
                    row.arr_refresh_pending = False
        if updated:
            await session.commit()
        else:
            await session.commit()
    return updated
