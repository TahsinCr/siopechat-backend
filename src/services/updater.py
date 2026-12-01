"""Installation-method detection and non-blocking update check service."""

from __future__ import annotations

import asyncio
import importlib.metadata
import json
import sys
import urllib.request
from collections.abc import Awaitable, Callable
from pathlib import Path
from typing import Any

from ..types import UpdateInfo, UpdateMethod

JsonFetcher = Callable[[str], Awaitable[dict[str, Any]]]


def _parse_version_tuple(version: str) -> tuple[int, ...]:
    parts: list[int] = []
    for piece in version.lstrip("vV").split("."):
        digits = ""
        for ch in piece:
            if ch.isdigit():
                digits += ch
            else:
                break
        if digits:
            parts.append(int(digits))
        else:
            break
    return tuple(parts)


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

    def detect_install_method(
        self,
        package_name: str = "siopechat-backend",
        *,
        executable_path: str | None = None,
        module_path: str | None = None,
    ) -> UpdateMethod:
        """Infer how the package was installed so clients can display exact upgrade advice."""
        exe = (executable_path or sys.executable or "").replace("\\", "/")
        mod = (module_path or str(Path(__file__).resolve())).replace("\\", "/")

        if "/uv/tools/" in exe or "/uv/tools/" in mod:
            return "uv_tool"
        if "/pipx/venvs/" in exe or "/pipx/venvs/" in mod:
            return "pipx"
        if Path("/etc/arch-release").exists() and (
            mod.startswith("/usr/lib/python") or exe.startswith("/usr/bin/")
        ):
            return "pacman"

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
            "pacman": f"sudo pacman -Syu {package_name}",
            "aur": f"yay -Syu {package_name}",
            "git": "git pull --ff-only && uv sync",
        }
        return mapping.get(method)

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
