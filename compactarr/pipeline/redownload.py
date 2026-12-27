"""Ask Sonarr/Radarr to download a failed library file again, deleting it first if configured."""

from __future__ import annotations

from pathlib import Path

from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from compactarr.arr import ArrClient, ArrError
from compactarr.config import AppConfig
from compactarr.db.models import MediaFile
from compactarr.libraries import LibraryRegistry, map_local_to_remote


async def remove_and_redownload_media(
    media_id: int,
    config: AppConfig,
    registry: LibraryRegistry,
    session_factory: async_sessionmaker[AsyncSession],
    delete_file: bool | None = None,
) -> dict[str, bool]:
    """Blocklist the old release and trigger a fresh download through Sonarr/Radarr.

    With ``delete_file`` (from the ``delete-on-redownload`` setting by default) the
    arr-managed file and local copy are deleted and the media row dropped. Without
    it, the file and row are kept: the row stays Failed until the replacement is
    imported over the same path, then the scanner requeues it fresh.

    Raises RuntimeError when the item cannot be resolved or the arr rejects the request;
    nothing is deleted in that case.
    """
    if delete_file is None:
        delete_file = config.general.delete_on_redownload
    async with session_factory() as session:
        media = await session.get(MediaFile, media_id)
        if media is None:
            raise RuntimeError("Media file not found")
        library_name = media.library_name
        file_path = media.file_path

    lib = registry.get(library_name)
    if lib is None:
        raise RuntimeError(f"Library {library_name!r} no longer exists")
    instance = config.get_arr_instance(lib.kind, lib.instance_name)
    if instance is None:
        raise RuntimeError(f"{lib.kind} instance {lib.instance_name!r} no longer exists")

    remote_path = map_local_to_remote(
        lib.local_root, lib.remote_root, instance.path_mappings, Path(file_path)
    )
    client = ArrClient.from_config(lib.kind, instance, transport=registry.transport)
    try:
        await client.remove_and_redownload(remote_path, delete_file=delete_file)
    except ArrError as exc:
        raise RuntimeError(str(exc)) from exc

    if not delete_file:
        return {"deleted": False}

    local_path = Path(file_path)
    try:
        local_path.unlink(missing_ok=True)
    except OSError as exc:
        raise RuntimeError(f"Could not remove {local_path}: {exc}") from exc

    async with session_factory() as session:
        media = await session.get(MediaFile, media_id)
        if media is not None:
            await session.delete(media)
            await session.commit()
    return {"deleted": True}
