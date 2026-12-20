"""Run the boundary-only Python SDK test suite in `bindings/python/tests`."""

from __future__ import annotations

import sys
import unittest
from pathlib import Path


def main() -> int:
    project_root = Path(__file__).resolve().parent
    py_root = project_root / "bindings" / "python"
    sys.path.insert(0, str(py_root))
    suite = unittest.defaultTestLoader.discover(
        start_dir=str(py_root / "tests"),
        pattern="test_*.py",
        top_level_dir=str(py_root),
    )
    result = unittest.TextTestRunner(verbosity=2).run(suite)
    return 0 if result.wasSuccessful() else 1


if __name__ == "__main__":
    raise SystemExit(main())
