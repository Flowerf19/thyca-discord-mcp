"""Read and upsert project-local ``.env`` files without extra dependencies."""

from __future__ import annotations

import os
import tempfile
from pathlib import Path


def read_env_map(path: Path) -> dict[str, str]:
    """Parse KEY=VALUE assignments; comments and blank lines are ignored."""
    if not path.is_file():
        return {}
    values: dict[str, str] = {}
    for raw in path.read_text(encoding="utf-8").splitlines():
        line = raw.strip()
        if not line or line.startswith("#") or "=" not in line:
            continue
        key, _, value = line.partition("=")
        key = key.strip()
        if key:
            values[key] = value
    return values


def mask_secret(value: str) -> str:
    """Human-readable mask; never returns the full secret."""
    if not value:
        return "not set"
    if len(value) <= 4:
        return "set"
    return f"set (…{value[-4:]})"


def upsert_env(path: Path, updates: dict[str, str], *, mode: int = 0o600) -> None:
    """Create or update keys in ``path``, preserving unrelated lines and comments.

    Writes atomically via a same-directory tempfile, then sets ``mode``
    (default 0600). Values are written as plain ``KEY=value`` (no quoting).
    """
    if not updates:
        return

    path = Path(path)
    path.parent.mkdir(parents=True, exist_ok=True)

    if path.is_file():
        raw_lines = path.read_text(encoding="utf-8").splitlines(keepends=True)
    else:
        raw_lines = []

    remaining = dict(updates)
    out: list[str] = []
    for line in raw_lines:
        stripped = line.strip()
        if stripped and not stripped.startswith("#") and "=" in stripped:
            key = stripped.partition("=")[0].strip()
            if key in remaining:
                out.append(f"{key}={remaining.pop(key)}\n")
                continue
        out.append(line if line.endswith("\n") else f"{line}\n")

    for key, value in remaining.items():
        out.append(f"{key}={value}\n")

    text = "".join(out)
    fd, tmp_name = tempfile.mkstemp(
        prefix=f".{path.name}.",
        suffix=".tmp",
        dir=str(path.parent),
    )
    tmp_path = Path(tmp_name)
    try:
        with os.fdopen(fd, "w", encoding="utf-8") as handle:
            handle.write(text)
            handle.flush()
            os.fsync(handle.fileno())
        os.chmod(tmp_path, mode)
        os.replace(tmp_path, path)
        os.chmod(path, mode)
    except Exception:
        tmp_path.unlink(missing_ok=True)
        raise


def remove_env_keys(path: Path, keys: set[str], *, mode: int = 0o600) -> None:
    """Drop assignments for ``keys`` while preserving other lines/comments."""
    if not keys or not path.is_file():
        return
    raw_lines = path.read_text(encoding="utf-8").splitlines(keepends=True)
    out: list[str] = []
    changed = False
    for line in raw_lines:
        stripped = line.strip()
        if stripped and not stripped.startswith("#") and "=" in stripped:
            key = stripped.partition("=")[0].strip()
            if key in keys:
                changed = True
                continue
        out.append(line if line.endswith("\n") else f"{line}\n")
    if not changed:
        return
    text = "".join(out)
    fd, tmp_name = tempfile.mkstemp(
        prefix=f".{path.name}.",
        suffix=".tmp",
        dir=str(path.parent),
    )
    tmp_path = Path(tmp_name)
    try:
        with os.fdopen(fd, "w", encoding="utf-8") as handle:
            handle.write(text)
            handle.flush()
            os.fsync(handle.fileno())
        os.chmod(tmp_path, mode)
        os.replace(tmp_path, path)
        os.chmod(path, mode)
    except Exception:
        tmp_path.unlink(missing_ok=True)
        raise
