"""Installation-method detection and non-blocking update check service."""

from __future__ import annotations

import asyncio
import importlib.metadata
import json
import os
import re
import sys
import urllib.request
from collections.abc import Awaitable, Callable
from pathlib import Path
from typing import Any

from ..types import UpdateInfo, UpdateMethod

JsonFetcher = Callable[[str], Awaitable[dict[str, Any]]]


_PEP440_RE = re.compile(
    r"^\s*v?"
    r"(?:(?P<epoch>\d+)!)?"
    r"(?P<release>\d+(?:\.\d+)*)"
    r"(?P<pre>[-_.]?(?P<pre_l>a|alpha|b|beta|c|rc)[-_.]?(?P<pre_n>\d*))?"
    r"(?P<post>[-_.]?(?:post|rev|r)[-_.]?(?P<post_n>\d*))?"
    r"(?P<dev>[-_.]?dev[-_.]?(?P<dev_n>\d*))?"
    r"(?:\+.*)?\s*$",
    re.IGNORECASE,
)
_PRE_STAGE = {"a": 0, "alpha": 0, "b": 1, "beta": 1, "c": 2, "rc": 2}


def _parse_version_tuple(version: str) -> tuple[Any, ...]:
    """Parse a PEP 440 version string into a comparable ordering key."""
    match = _PEP440_RE.match(version)
    if match is None:
        parts = [int(p) for p in re.findall(r"\d+", version)]
        return (0, tuple(parts), (1, 0, 0), (0, 0), (1, 0))
    epoch = int(match.group("epoch") or 0)
    release = [int(x) for x in match.group("release").split(".")]
    while len(release) > 1 and release[-1] == 0:
        release.pop()
    pre_l = match.group("pre_l")
    post_g = match.group("post")
    dev_g = match.group("dev")
    if pre_l:
        pre_key: tuple[int, ...] = (0, _PRE_STAGE[pre_l.lower()], int(match.group("pre_n") or 0))
    elif dev_g and not post_g:
        pre_key = (-2, 0, 0)
    else:
        pre_key = (1, 0, 0)
    post_key = (1, int(match.group("post_n") or 0)) if post_g else (0, 0)
    dev_key = (0, int(match.group("dev_n") or 0)) if dev_g else (1, 0)
    return (epoch, tuple(release), pre_key, post_key, dev_key)


async def _default_json_fetch(url: str) -> dict[str, Any]:
    def _sync_fetch() -> dict[str, Any]:
        req = urllib.request.Request(
            url,
            headers={"Accept": "application/json", "User-Agent": "siopechat-backend-updater"},
        )
        with urllib.request.urlopen(req, timeout=8.0) as resp:  # noqa: S310 - HTTPS PyPI/GitHub endpoint
            data = json.loads(resp.read().decode("utf-8"))
        return data if isinstance(data, dict) else {}

    return await asyncio.to_thread(_sync_fetch)


class UpdaterService:
    """Detects package install method and checks upstream releases asynchronously."""

    def __init__(self, *, fetcher: JsonFetcher | None = None) -> None:
        self._fetcher: JsonFetcher = fetcher or _default_json_fetch

    _ENV_METHOD_ALIASES: dict[str, UpdateMethod] = {
        "aur": "aur",
        "yay": "aur",
        "paru": "aur",
        "homebrew": "homebrew",
        "brew": "homebrew",
        "uv_tool": "uv_tool",
        "uv": "uv_tool",
        "pipx": "pipx",
        "pip": "pip",
        "winget": "winget",
        "msi": "msi",
        "windows": "msi",
        "windows_installer": "msi",
        "portable": "portable",
        "git": "git",
    }

    def detect_install_method(
        self,
        package_name: str = "siopechat-backend",
        *,
        executable_path: str | None = None,
        module_path: str | None = None,
    ) -> UpdateMethod:
        """Infer how the package was installed so clients can display exact upgrade advice."""
        env_method = (
            os.environ.get("SIOPECHAT_INSTALL_METHOD", "").strip().lower().replace("-", "_")
        )
        if env_method in self._ENV_METHOD_ALIASES:
            return self._ENV_METHOD_ALIASES[env_method]
        if os.environ.get("SIOPECHAT_PORTABLE") == "1":
            return "portable"

        exe = (executable_path or sys.executable or "").replace("\\", "/")
        mod = (module_path or str(Path(__file__).resolve())).replace("\\", "/")

        if "/uv/tools/" in exe or "/uv/tools/" in mod:
            return "uv_tool"
        if "/pipx/venvs/" in exe or "/pipx/venvs/" in mod:
            return "pipx"
        if any(
            marker in exe or marker in mod
            for marker in ("/opt/homebrew/", "/usr/local/Cellar/", "/home/linuxbrew/")
        ):
            return "homebrew"
        if Path("/etc/arch-release").exists() and (
            mod.startswith("/usr/lib/python")
            or exe.startswith("/usr/bin/")
            or "/opt/siopechat" in exe
            or "/opt/siopechat" in mod
        ):
            return "aur"

        try:
            dist = importlib.metadata.distribution(package_name)
            direct_url = dist.read_text("direct_url.json")
            if direct_url:
                info = json.loads(direct_url)
                if info.get("dir_info", {}).get("editable"):
                    return "git"
        except importlib.metadata.PackageNotFoundError:
            pass
        except Exception:
            pass

        if exe:
            return "pip"
        return "unknown"

    def upgrade_command_for(self, package_name: str, method: UpdateMethod) -> str | None:
        """Return recommended CLI upgrade command for a detected install method."""
        mapping: dict[UpdateMethod, str] = {
            "uv_tool": f"uv tool upgrade {package_name}",
            "pipx": f"pipx upgrade {package_name}",
            "pip": f"python -m pip install -U {package_name}",
            "homebrew": f"brew upgrade {package_name}",
            "aur": f"yay -Syu {package_name}",
            "winget": "winget upgrade TahsinCr.SiopeChat",
            "git": "git pull --ff-only && uv sync",
        }
        return mapping.get(method)

    def can_self_upgrade(self, method: UpdateMethod) -> bool:
        """Return True when in-app self-upgrade is safe without locking or breaking OS packages."""
        if method in {"uv_tool", "pipx"}:
            return True
        return method == "pip" and os.name != "nt"

    async def check_update(
        self,
        package_name: str = "siopechat-backend",
        *,
        current_version: str,
        method: UpdateMethod | None = None,
        pypi_url: str | None = None,
    ) -> UpdateInfo:
        """Fetch latest release metadata from PyPI cleanly without blocking the event loop."""
        detected = method or self.detect_install_method(package_name)
        upgrade_cmd = self.upgrade_command_for(package_name, detected)
        url = pypi_url or f"https://pypi.org/pypi/{package_name}/json"

        try:
            data = await self._fetcher(url)
            latest = str(data.get("info", {}).get("version") or "").strip() or None
            available = latest is not None and _parse_version_tuple(latest) > _parse_version_tuple(
                current_version
            )
            release_url = (
                data.get("info", {}).get("package_url")
                or f"https://pypi.org/project/{package_name}/"
            )
            return UpdateInfo(
                package_name=package_name,
                current_version=current_version,
                latest_version=latest,
                update_available=available,
                install_method=detected,
                upgrade_command=upgrade_cmd,
                release_url=release_url,
            )
        except Exception as exc:
            return UpdateInfo(
                package_name=package_name,
                current_version=current_version,
                latest_version=None,
                update_available=False,
                install_method=detected,
                upgrade_command=upgrade_cmd,
                error=str(exc),
            )
