"""Temporary one-time migration from legacy XDG config/data dirs to ~/.siopechat.

Delete this module and its call in ``client.py`` once legacy installs are no longer supported.
"""

from __future__ import annotations

import os
import shutil
from pathlib import Path

from platformdirs import user_config_dir, user_data_dir

from .paths import APP_AUTHOR, APP_NAME, AppPaths


def _move_dir_contents(src_dir: Path, dst_dir: Path) -> None:
    if not src_dir.is_dir():
        return
    dst_dir.mkdir(parents=True, exist_ok=True)
    if os.name == "posix":
        try:
            os.chmod(dst_dir, 0o700)
        except OSError:
            pass
    for item in list(src_dir.iterdir()):
        target = dst_dir / item.name
        if not target.exists():
            shutil.move(str(item), str(target))
    try:
        src_dir.rmdir()
    except OSError:
        pass


def migrate_legacy_xdg_paths(paths: AppPaths) -> None:
    """Move legacy XDG config/data files into ~/.siopechat when using the default layout."""
    default_home = (Path.home() / ".siopechat").resolve()
    pairs: list[tuple[Path, Path]] = []

    if paths.config_dir == (default_home / "config").resolve():
        legacy_cfg = Path(user_config_dir(APP_NAME, APP_AUTHOR)).resolve()
        if legacy_cfg != paths.config_dir and legacy_cfg.exists():
            pairs.append((legacy_cfg, paths.config_dir))

    if paths.data_dir == (default_home / "data").resolve():
        legacy_data = Path(user_data_dir(APP_NAME, APP_AUTHOR)).resolve()
        if legacy_data != paths.data_dir and legacy_data.exists():
            pairs.append((legacy_data, paths.data_dir))

    if not pairs:
        return

    for legacy_dir, target_dir in pairs:
        _move_dir_contents(legacy_dir, target_dir)
