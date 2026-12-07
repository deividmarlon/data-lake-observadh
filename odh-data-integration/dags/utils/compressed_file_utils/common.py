from __future__ import annotations

import os
import sys
import shutil
import fnmatch
import tarfile
import tempfile
import subprocess
from pathlib import Path
from typing import List, Optional, Sequence, Tuple, Literal

PathLike = str | os.PathLike
ArchiveType = Literal["zip", "rar", "7z", "tar", "gz", "unknown"]

def _ensure_dir(path: PathLike) -> Path:
    p = Path(path); p.mkdir(parents=True, exist_ok=True); return p

def _safe_join(base_dir: Path, target: str) -> Path:
    dest = (Path(base_dir) / target).resolve()
    base = Path(base_dir).resolve()
    if os.path.commonpath([str(dest), str(base)]) != str(base):
        raise ValueError(f"Tentativa de path traversal: {dest}")
    return dest

def _normalize_member_name(name: str) -> str:
    return name.replace("\\", "/")

def _read_magic(path: PathLike, n: int = 8) -> bytes:
    try:
        with open(path, "rb") as f:
            return f.read(n)
    except Exception:
        return b""

def _guess_by_extension(path: PathLike) -> ArchiveType:
    p = str(path).lower()
    if p.endswith(".zip"): return "zip"
    if p.endswith(".rar"): return "rar"
    if p.endswith(".7z"):  return "7z"
    if (p.endswith(".tar") or p.endswith(".tar.gz") or p.endswith(".tgz")
        or p.endswith(".tar.bz2") or p.endswith(".tbz2")
        or p.endswith(".tar.xz") or p.endswith(".txz")):
        return "tar"
    if p.endswith(".gz"):  return "gz"
    return "unknown"

def _guess_by_magic(path: PathLike) -> ArchiveType:
    sig = _read_magic(path, 8)
    if sig.startswith(b"PK\x03\x04") or sig.startswith(b"PK\x05\x06") or sig.startswith(b"PK\x07\x08"):
        return "zip"
    if sig.startswith(b"Rar!\x1A\x07\x00") or sig.startswith(b"Rar!\x1A\x07\x01\x00"):
        return "rar"
    if sig.startswith(b"7z\xBC\xAF\x27\x1C"):
        return "7z"
    if sig.startswith(b"\x1F\x8B\x08"):
        return "gz"
    try:
        if tarfile.is_tarfile(path):
            return "tar"
    except Exception:
        pass
    return "unknown"

def guess_archive_type(path: PathLike) -> ArchiveType:
    t = _guess_by_extension(path)
    return t if t != "unknown" else _guess_by_magic(path)


