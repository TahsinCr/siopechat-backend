"""Application directory layout with platformdirs, overrides, and 0o700 permissions."""

from __future__ import annotations

import os
from dataclasses import dataclass
from pathlib import Path

from platformdirs import user_cache_dir, user_config_dir, user_data_dir, user_downloads_dir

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
        portable_flag = os.environ.get("SIOPECHAT_PORTABLE", "").strip().lower() in {
            "1",
            "true",
            "yes",
        }
        portable_base = os.environ.get("SIOPECHAT_PORTABLE_ROOT")
        base_root = (
            Path(root).expanduser()
            if root is not None
            else (
                Path(env_root).expanduser()
                if env_root
                else (
                    (Path(portable_base).expanduser() if portable_base else Path.cwd())
                    / ".siopechat"
                    if portable_flag
                    else None
                )
            )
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
        elif base_root is not None:
            resolved_downloads = base_root / "downloads"
        else:
            resolved_downloads = Path(user_downloads_dir()) / "SiopeChat"

        artifacts_env = os.environ.get("SIOPECHAT_ARTIFACTS_DIR")
        sessions_env = os.environ.get("SIOPECHAT_SESSIONS_DIR")
        resolved_artifacts = (
            Path(artifacts_env).expanduser() if artifacts_env else data_dir / "artifacts"
        )
        resolved_sessions = (
            Path(sessions_env).expanduser() if sessions_env else data_dir / "sessions"
        )

        return cls(
            config_dir=config_dir.resolve(),
            data_dir=data_dir.resolve(),
            cache_dir=cache_dir.resolve(),
            downloads_dir=resolved_downloads.resolve(),
            artifacts_dir=resolved_artifacts.resolve(),
            sessions_dir=resolved_sessions.resolve(),
            db_path=(data_dir / "siopechat.sqlite3").resolve(),
            settings_path=(config_dir / "config.json").resolve(),
        )

    def ensure(self) -> AppPaths:
        """Create required directories, applying 0o700 permissions to internal state dirs on POSIX."""
        for directory in (
            self.config_dir,
            self.data_dir,
            self.cache_dir,
            self.artifacts_dir,
            self.sessions_dir,
        ):
            directory.mkdir(parents=True, exist_ok=True)
            if os.name == "posix":
                try:
                    os.chmod(directory, 0o700)
                except OSError:
                    pass
        self.downloads_dir.mkdir(parents=True, exist_ok=True)
        return self
