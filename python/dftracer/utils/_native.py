# SPDX-License-Identifier: MIT
"""Load the extension first, and name the missing package when its libraries are absent."""

from __future__ import annotations

import importlib.util
from pathlib import Path

NATIVE_DIR = "dftracer_utils_native"


def has_libraries(extension: Path) -> bool:
    """True when a library folder is where the extension at ``extension`` looks for it."""
    package = extension.parent.parent
    return (package / "lib").is_dir() or (package.parent / NATIVE_DIR / "lib").is_dir()


try:
    from . import dftracer_utils_ext  # noqa: F401
except ImportError as exc:
    spec = importlib.util.find_spec(f"{__package__}.dftracer_utils_ext")
    if spec is None or spec.origin is None or has_libraries(Path(spec.origin)):
        raise
    raise ImportError(
        "the libraries of dftracer-utils are not beside it in "
        f"{Path(spec.origin).parents[2]}; reinstall both packages in one environment: "
        f"pip install --force-reinstall dftracer-utils dftracer-utils-native ({exc})"
    ) from exc
