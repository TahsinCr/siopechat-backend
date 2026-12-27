"""Locate the bundled `siopechat-daemon` binary and run one-shot `auth-extract`."""

from __future__ import annotations

import asyncio
import json
import os
import shutil
import sysconfig
from pathlib import Path
from typing import Any

from .types import BackendError, RawCookie


def find_daemon_binary() -> str:
    env_bin = os.environ.get("SIOPECHAT_DAEMON_BIN")
    if env_bin and Path(env_bin).is_file():
        return env_bin

    exe_name = "siopechat-daemon.exe" if os.name == "nt" else "siopechat-daemon"

    # 1. Bundled alongside this Python package (maturin bindings="bin" or repo checkout).
    pkg_dir = Path(__file__).resolve().parent
    for cand in (
        pkg_dir / exe_name,
        pkg_dir.parent / "bin" / exe_name,
        pkg_dir.parent / "Scripts" / exe_name,
        Path(sysconfig.get_path("scripts")) / exe_name,
        pkg_dir.parents[2] / "target" / "release" / exe_name,
        pkg_dir.parents[2] / "target" / "debug" / exe_name,
    ):
        if cand.is_file():
            return str(cand)

    # 2. Installed on PATH (uv tool / pip / brew / aur).
    found = shutil.which("siopechat-daemon")
    if found:
        return found

    return exe_name


async def auth_extract(
    provider: str,
    *,
    browser: str | None = None,
    profile_id: str | None = None,
    login: bool = False,
    daemon_bin: str | None = None,
) -> list[RawCookie]:
    """Run one-shot local browser cookie extraction or CDP login without starting a daemon."""
    cmd = [daemon_bin or find_daemon_binary(), "auth-extract", "--provider", provider]
    if browser:
        cmd.extend(["--browser", browser])
    if profile_id:
        cmd.extend(["--profile", profile_id])
    if login:
        cmd.append("--login")

    proc = await asyncio.create_subprocess_exec(
        *cmd,
        stdout=asyncio.subprocess.PIPE,
        stderr=asyncio.subprocess.PIPE,
    )
    stdout, stderr = await proc.communicate()
    if proc.returncode != 0:
        err_text = stderr.decode("utf-8", errors="replace").strip()
        try:
            err_obj: dict[str, Any] = json.loads(err_text)
            raise BackendError(
                str(err_obj.get("message") or err_text),
                code=str(err_obj.get("code") or "auth_error"),
            )
        except json.JSONDecodeError:
            raise BackendError(err_text or "auth-extract failed", code="auth_error") from None

    items = json.loads(stdout.decode("utf-8"))
    return [RawCookie(**c) for c in items]
