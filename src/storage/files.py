"""Atomic file operations, private permissions, and symlink/traversal guards."""

from __future__ import annotations

import os
import re
import tempfile
from pathlib import Path

from ..types import StorageError

_UNSAFE_NAME_CHARS = re.compile(r'[<>:"/\\|?*\x00-\x1f]')


def sanitize_filename(name: str, *, fallback: str = "file") -> str:
    """Normalize a user/remote filename to a single safe basename."""
    raw = os.path.basename(name.strip())
    cleaned = _UNSAFE_NAME_CHARS.sub("_", raw).strip(" .")
    if not cleaned or cleaned in {".", ".."}:
        return fallback
    return cleaned[:200]


def safe_join(base_dir: Path, relative_name: str, *, unique: bool = False) -> Path:
    """Resolve a target path inside base_dir, rejecting traversal and escaping symlinks."""
    resolved_base = base_dir.resolve()
    clean_name = sanitize_filename(relative_name)
    candidate = resolved_base / clean_name

    def _assert_within(target: Path) -> None:
        resolved = target.resolve()
        if resolved != resolved_base and resolved_base not in resolved.parents:
            raise StorageError(f"Path escapes target directory: {target}", code="path_traversal")
        if target.exists() and target.is_symlink():
            link_target = target.resolve()
            if resolved_base not in link_target.parents and link_target != resolved_base:
                raise StorageError(
                    f"Unsafe symlink target outside base directory: {target}", code="unsafe_symlink"
                )

    _assert_within(candidate)
    if not unique or not candidate.exists():
        return candidate

    stem = candidate.stem
    suffix = candidate.suffix
    counter = 1
    while True:
        numbered = resolved_base / f"{stem}_{counter}{suffix}"
        _assert_within(numbered)
        if not numbered.exists():
            return numbered
        counter += 1


def ensure_private_file(path: Path, mode: int = 0o600) -> None:
    """Apply restrictive file permissions on POSIX filesystems."""
    if os.name == "posix" and path.exists():
        try:
            os.chmod(path, mode)
        except OSError:
            pass


def atomic_write_bytes(path: Path, data: bytes, *, mode: int = 0o600) -> Path:
    """Atomically write bytes via sibling temp file + fsync + os.replace."""
    parent = path.parent
    parent.mkdir(parents=True, exist_ok=True)
    if os.name == "posix":
        try:
            os.chmod(parent, 0o700)
        except OSError:
            pass

    if path.exists() and path.is_symlink():
        raise StorageError(
            f"Refusing atomic overwrite through symlink: {path}", code="unsafe_symlink"
        )

    fd, tmp_name = tempfile.mkstemp(prefix=f".{path.name}.tmp.", dir=str(parent))
    tmp_path = Path(tmp_name)
    try:
        with os.fdopen(fd, "wb") as handle:
            handle.write(data)
            handle.flush()
            os.fsync(handle.fileno())
        if os.name == "posix":
            os.chmod(tmp_path, mode)
        os.replace(tmp_path, path)
        ensure_private_file(path, mode=mode)
    except BaseException:
        try:
            tmp_path.unlink(missing_ok=True)
        except OSError:
            pass
        raise
    return path


def atomic_write_text(path: Path, text: str, *, encoding: str = "utf-8", mode: int = 0o600) -> Path:
    """Atomically write UTF-8 text to disk."""
    return atomic_write_bytes(path, text.encode(encoding), mode=mode)
