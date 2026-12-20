"""Run the v2 daemon contract test suite for the thin Python SDK."""

from __future__ import annotations

import unittest
from pathlib import Path


def main() -> int:
    project_root = Path(__file__).resolve().parent
    suite = unittest.defaultTestLoader.discover(
        start_dir=str(project_root / "tests"),
        pattern="test_daemon_v2.py",
        top_level_dir=str(project_root),
    )
    result = unittest.TextTestRunner(verbosity=2).run(suite)
    return 0 if result.wasSuccessful() else 1


if __name__ == "__main__":
    raise SystemExit(main())
