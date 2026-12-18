"""Safe file replacement and library path mapping helpers."""

from __future__ import annotations

import os
import shutil
from pathlib import Path


def fsync_dir(directory: Path) -> None:
    try:
        fd = os.open(directory, os.O_RDONLY)
        try:
            os.fsync(fd)
        finally:
            os.close(fd)
    except OSError:
        pass


def safe_replace_file(
    source_file: Path, target_file: Path, original_file: Path | None = None
) -> Path:
    """Copy source to target atomically and remove the original file.

    Returns the final target path. ``original_file`` defaults to ``source_file``.
    When source and target are the same path this is a no-op.
    """
    if source_file.resolve() == target_file.resolve():
        return target_file

    if original_file is None:
        original_file = source_file

    target_file.parent.mkdir(parents=True, exist_ok=True)
    tmp_dest = target_file.with_name(f"{target_file.name}.compactarr_tmp")
    expected_size = source_file.stat().st_size
    if expected_size <= 0:
        raise RuntimeError(f"Cannot move empty file: {source_file}")

    shutil.copy2(source_file, tmp_dest)
    with tmp_dest.open("rb") as fh:
        os.fsync(fh.fileno())

    if not tmp_dest.exists() or tmp_dest.stat().st_size != expected_size:
        tmp_dest.unlink(missing_ok=True)
        raise RuntimeError(f"Copied temp file verification failed: {tmp_dest}")

    os.replace(tmp_dest, target_file)
    fsync_dir(target_file.parent)

    if not target_file.exists() or target_file.stat().st_size != expected_size:
        raise RuntimeError(f"Target file missing or size mismatch after replace: {target_file}")

    if original_file.resolve() != source_file.resolve():
        source_file.unlink(missing_ok=True)
        fsync_dir(source_file.parent)

    if original_file.resolve() != target_file.resolve():
        original_file.unlink(missing_ok=True)
        fsync_dir(original_file.parent)

    return target_file


def map_library_path(
    file_path: Path,
    source_root: Path,
    destination_root: Path,
    extension: str | None = None,
) -> Path:
    """Map a file from one library root to the equivalent path in another root."""
    try:
        relative = file_path.relative_to(source_root)
    except ValueError:
        relative = Path(file_path.name)

    target = destination_root / relative
    if extension:
        target = target.with_suffix(f".{extension.lstrip('.')}")
    return target
