"""Application directory layout with platformdirs, overrides, and 0o700 permissions."""

from __future__ import annotations

import os
from dataclasses import dataclass
from pathlib import Path

from platformdirs import user_cache_dir, user_config_dir, user_data_dir

APP_NAME = "siopechat"
APP_AUTHOR = "TahsinCr"


@dataclass(frozen=True, slots=True)
class AppPaths:
    """Resolved filesystem paths used by SiopeBackend."""

    config_dir: Path
    data_dir: Path
    cache_dir: Path
    downloads_dir: Path
    artifacts_dir: Path
    sessions_dir: Path
    db_path: Path
    settings_path: Path

    @classmethod
    def resolve(
        cls,
        root: str | os.PathLike[str] | None = None,
        *,
        downloads_dir: str | os.PathLike[str] | None = None,
    ) -> AppPaths:
        """Resolve paths from explicit root, SIOPECHAT_* env vars, or OS XDG directories."""
        env_root = os.environ.get("SIOPECHAT_HOME")
        base_root = (
            Path(root).expanduser()
            if root is not None
            else (Path(env_root).expanduser() if env_root else None)
        )

        if base_root is not None:
            config_dir = base_root / "config"
            data_dir = base_root / "data"
            cache_dir = base_root / "cache"
        else:
            config_env = os.environ.get("SIOPECHAT_CONFIG_DIR")
            data_env = os.environ.get("SIOPECHAT_DATA_DIR")
            cache_env = os.environ.get("SIOPECHAT_CACHE_DIR")
            config_dir = (
                Path(config_env).expanduser()
                if config_env
                else Path(user_config_dir(APP_NAME, APP_AUTHOR))
            )
            data_dir = (
                Path(data_env).expanduser()
                if data_env
                else Path(user_data_dir(APP_NAME, APP_AUTHOR))
            )
            cache_dir = (
                Path(cache_env).expanduser()
                if cache_env
                else Path(user_cache_dir(APP_NAME, APP_AUTHOR))
            )

        downloads_env = os.environ.get("SIOPECHAT_DOWNLOADS_DIR")
        if downloads_dir is not None:
            resolved_downloads = Path(downloads_dir).expanduser()
        elif downloads_env:
            resolved_downloads = Path(downloads_env).expanduser()
        else:
            resolved_downloads = data_dir / "downloads"

        return cls(
            config_dir=config_dir.resolve(),
            data_dir=data_dir.resolve(),
            cache_dir=cache_dir.resolve(),
            downloads_dir=resolved_downloads.resolve(),
            artifacts_dir=(data_dir / "artifacts").resolve(),
            sessions_dir=(data_dir / "sessions").resolve(),
            db_path=(data_dir / "siopechat.sqlite3").resolve(),
            settings_path=(config_dir / "config.json").resolve(),
        )

    def ensure(self) -> AppPaths:
        """Create required directories with owner-only 0o700 permissions on POSIX."""
        for directory in (
            self.config_dir,
            self.data_dir,
            self.cache_dir,
            self.downloads_dir,
            self.artifacts_dir,
            self.sessions_dir,
        ):
            directory.mkdir(parents=True, exist_ok=True)
            if os.name == "posix":
                try:
                    os.chmod(directory, 0o700)
                except OSError:
                    pass
        return self
