"""Safe file staging, replacement, hashing, and cleanup helpers."""

from __future__ import annotations

import hashlib
import os
import shutil
from pathlib import Path

TEMP_SUFFIX = ".compactarr_tmp"


def fsync_dir(directory: Path) -> None:
    try:
        fd = os.open(directory, os.O_RDONLY)
        try:
            os.fsync(fd)
        finally:
            os.close(fd)
    except OSError:
        pass


def sha256_file(path: Path) -> str:
    with path.open("rb") as fh:
        return hashlib.file_digest(fh, "sha256").hexdigest()


def copy_verified(source_file: Path, destination: Path) -> None:
    """Copy a file, fsync, and verify the copied size matches the source."""
    expected_size = source_file.stat().st_size
    if expected_size <= 0:
        raise RuntimeError(f"Cannot copy empty file: {source_file}")
    destination.parent.mkdir(parents=True, exist_ok=True)
    shutil.copy2(source_file, destination)
    with destination.open("rb") as fh:
        os.fsync(fh.fileno())
    if not destination.exists() or destination.stat().st_size != expected_size:
        destination.unlink(missing_ok=True)
        raise RuntimeError(f"Copied file verification failed: {destination}")


def stage_output_in_library(output_file: Path, final_path: Path) -> Path:
    """Copy encoded output next to its final path with a temporary suffix."""
    staged = final_path.with_name(f"{final_path.name}{TEMP_SUFFIX}")
    copy_verified(output_file, staged)
    return staged


def install_staged_output(staged: Path, original_path: Path, final_path: Path) -> None:
    """Delete the old file and atomically rename the staged output into place.

    The caller must have verified ``staged`` and checked that ``original_path`` has not
    changed since encoding began. If the process crashes after ``original_path`` is
    removed and before the rename, startup cleanup recovers the staged file.
    """
    if not staged.exists() or staged.stat().st_size <= 0:
        raise RuntimeError(f"Staged output is missing or empty: {staged}")
    original_path.unlink(missing_ok=True)
    fsync_dir(original_path.parent)
    os.replace(staged, final_path)
    fsync_dir(final_path.parent)


def safe_replace_file(
    source_file: Path, target_file: Path, original_file: Path | None = None
) -> Path:
    """Copy source to target atomically and remove the original file.

    Kept as a general helper; encoded replacements use staging helpers above.
    """
    if source_file.resolve() == target_file.resolve():
        return target_file

    if original_file is None:
        original_file = source_file

    target_file.parent.mkdir(parents=True, exist_ok=True)
    tmp_dest = target_file.with_name(f"{target_file.name}{TEMP_SUFFIX}")
    copy_verified(source_file, tmp_dest)

    if not tmp_dest.exists() or tmp_dest.stat().st_size != source_file.stat().st_size:
        tmp_dest.unlink(missing_ok=True)
        raise RuntimeError(f"Copied temp file verification failed: {tmp_dest}")

    os.replace(tmp_dest, target_file)
    fsync_dir(target_file.parent)

    if not target_file.exists() or target_file.stat().st_size != source_file.stat().st_size:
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
