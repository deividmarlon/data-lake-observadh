from __future__ import annotations

import fnmatch
import shutil
import subprocess
from pathlib import Path
from typing import List, Optional, Sequence, Tuple, Dict

from utils.compressed_file_utils.common import (
    PathLike,
    _ensure_dir,
    _safe_join,
    _normalize_member_name,
)

_7ZZ_BIN = shutil.which("7zz") or shutil.which("7z")


def _has_7zz() -> bool:
    return bool(_7ZZ_BIN)


def _run_7zz(args: List[str]) -> subprocess.CompletedProcess:
    if not _has_7zz():
        raise RuntimeError("Binário 7zz/7z não encontrado no sistema.")

    cmd = [_7ZZ_BIN, *args]

    return subprocess.run(
        cmd,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True,
        check=False,
    )


def _parse_7zz_list_output(output: str) -> List[str]:
    names: List[str] = []

    for line in output.splitlines():
        line = line.strip()
        if not line.startswith("Path = "):
            continue

        name = line[len("Path = "):].strip()
        if not name:
            continue

        norm = _normalize_member_name(name)

        if norm.endswith("/"):
            continue

        names.append(norm)

    seen = set()
    unique_names = []
    for n in names:
        if n not in seen:
            seen.add(n)
            unique_names.append(n)

    return unique_names

def get_7z_members_expected_sizes(file_path: PathLike) -> Dict[str, int]:
    p = Path(file_path)

    if not p.exists() or not p.is_file():
        return {}

    if not _has_7zz():
        return {}

    try:
        result = _run_7zz(["l", "-slt", str(p)])
        if result.returncode != 0:
            print(f"ERROR: {result.stderr or result.stdout}")
            return {}

        expected_sizes: Dict[str, int] = {}

        current_path: Optional[str] = None
        current_size: Optional[int] = None
        current_is_dir = False

        for raw_line in result.stdout.splitlines():
            line = raw_line.strip()

            if not line:
                if current_path and not current_is_dir and current_size is not None:
                    expected_sizes[_normalize_member_name(current_path)] = current_size
                current_path = None
                current_size = None
                current_is_dir = False
                continue

            if line.startswith("Path = "):
                current_path = line[len("Path = "):].strip()
                current_size = None
                current_is_dir = False
                continue

            if line.startswith("Size = "):
                size_str = line[len("Size = "):].strip()
                if size_str.isdigit():
                    current_size = int(size_str)
                continue

            if line.startswith("Attributes = "):
                attr = line[len("Attributes = "):].strip().upper()
                if "D" in attr:
                    current_is_dir = True
                continue

            if line.startswith("Folder = "):
                folder_str = line[len("Folder = "):].strip()
                if folder_str == "+":
                    current_is_dir = True
                continue

        if current_path and not current_is_dir and current_size is not None:
            expected_sizes[_normalize_member_name(current_path)] = current_size

        return expected_sizes

    except Exception as e:
        print(f"ERROR ao obter tamanhos esperados do 7z: {e}")
        return {}
    
def calculate_extracted_file_loss(
    expected_bytes: Optional[int],
    extracted_file_path: PathLike,
) -> Dict[str, Optional[float]]:
    extracted = Path(extracted_file_path)

    actual_bytes = extracted.stat().st_size if extracted.exists() and extracted.is_file() else 0

    if expected_bytes is None:
        return {
            "expected_bytes": None,
            "actual_bytes": actual_bytes,
            "lost_bytes": None,
            "lost_pct": None,
        }

    lost_bytes = max(0, expected_bytes - actual_bytes)
    lost_pct = (lost_bytes / expected_bytes * 100.0) if expected_bytes > 0 else 0.0

    return {
        "expected_bytes": expected_bytes,
        "actual_bytes": actual_bytes,
        "lost_bytes": lost_bytes,
        "lost_pct": lost_pct,
    }

def log_7z_file_loss(member_name: str, expected_bytes: Optional[int], extracted_file_path: PathLike) -> None:
    stats = calculate_extracted_file_loss(expected_bytes, extracted_file_path)
    lost_pct = stats["lost_pct"]
    lost_pct_str = f"{lost_pct:.6f}" if lost_pct is not None else "None"

    print(
        f"[7ZZ][STATS] file={member_name} "
        f"expected_bytes={stats['expected_bytes']} "
        f"actual_bytes={stats['actual_bytes']} "
        f"lost_bytes={stats['lost_bytes']} "
        f"lost_pct={lost_pct_str}"
    )

def is_valid_7z(file_path: PathLike) -> Tuple[bool, Optional[str]]:
    p = Path(file_path)

    if not p.exists() or not p.is_file():
        return False, "Arquivo não encontrado."

    if not _has_7zz():
        return False, "7zz não instalado."

    try:
        result = _run_7zz(["l", str(p)])

        if result.returncode == 0:
            return True, None

        msg = result.stderr or result.stdout
        return False, msg.strip()

    except Exception as e:
        return False, str(e)


def list_7z_contents(file_path: PathLike) -> List[str]:
    ok, err = is_valid_7z(file_path)
    if not ok:
        print(f"ERROR: {err}")
        return []

    try:
        result = _run_7zz(["l", "-ba", "-slt", str(file_path)])

        if result.returncode != 0:
            print(f"ERROR: {result.stderr or result.stdout}")
            return []

        return _parse_7zz_list_output(result.stdout)

    except Exception as e:
        print(f"ERROR: {e}")
        return []

def extract_selected_from_7z(
    file_path: PathLike,
    folder_destination: PathLike,
    member_names: Sequence[str],
    overwrite: bool = False,
) -> List[str]:
    ok, err = is_valid_7z(file_path)
    if not ok:
        print(f"ERROR: {err}")
        return []

    if not member_names:
        return []

    outputs: List[str] = []

    try:
        base = _ensure_dir(folder_destination)
        base_path = Path(base)

        expected_sizes = get_7z_members_expected_sizes(file_path)

        targets: List[str] = []
        for m in member_names:
            normalized = _normalize_member_name(m)
            target_path = _safe_join(base_path, normalized)

            if target_path.exists() and not overwrite:
                outputs.append(str(target_path))
            else:
                targets.append(normalized)

        if not targets:
            for out in outputs:
                out_path = Path(out)
                member_name = _normalize_member_name(str(out_path.relative_to(base_path)))
                log_7z_file_loss(
                    member_name=member_name,
                    expected_bytes=expected_sizes.get(member_name),
                    extracted_file_path=out_path,
                )
            return outputs

        args = ["x", str(file_path), f"-o{base}", "-y"]
        args.append("-aoa" if overwrite else "-aos")
        args.extend(targets)

        result = _run_7zz(args)

        print(f"[7ZZ] returncode={result.returncode}")
        if result.stdout:
            print(f"[7ZZ] stdout:\n{result.stdout}")
        if result.stderr:
            print(f"[7ZZ] stderr:\n{result.stderr}")

        extracted_now: List[str] = []

        for m in targets:
            out_path = _safe_join(base_path, m)
            if out_path.exists():
                extracted_now.append(str(out_path))
                outputs.append(str(out_path))

        for out in extracted_now:
            out_path = Path(out)
            member_name = _normalize_member_name(str(out_path.relative_to(base_path)))
            log_7z_file_loss(
                member_name=member_name,
                expected_bytes=expected_sizes.get(member_name),
                extracted_file_path=out_path,
            )

        if result.returncode != 0:
            if outputs:
                print(
                    f"[WARN] 7zz retornou código {result.returncode}, "
                    f"mas {len(outputs)} arquivo(s) foram extraídos com sucesso."
                )
                return outputs

            print(f"ERROR: {result.stderr or result.stdout}")
            return []

        return outputs

    except Exception as e:
        print(f"ERROR: {e}")
        return outputs

def extract_all_from_7z(
    file_path: PathLike,
    folder_destination: PathLike,
    overwrite: bool = False,
    patterns: Optional[Sequence[str]] = None,
    suffixes: Optional[Sequence[str]] = None,
) -> List[str]:
    outputs: List[str] = []

    try:
        base = _ensure_dir(folder_destination)
        base_path = Path(base)

        names = list_7z_contents(file_path)
        if not names:
            return []

        if patterns:
            names = [n for n in names if any(fnmatch.fnmatch(n, p) for p in patterns)]

        if suffixes:
            low = tuple(s.lower() for s in suffixes)
            names = [n for n in names if n.lower().endswith(low)]

        expected_sizes = get_7z_members_expected_sizes(file_path)

        to_extract: List[str] = []
        for n in names:
            target_path = _safe_join(base_path, n)
            if target_path.exists() and not overwrite:
                outputs.append(str(target_path))
            else:
                to_extract.append(n)

        if not to_extract:
            for out in outputs:
                out_path = Path(out)
                member_name = _normalize_member_name(str(out_path.relative_to(base_path)))
                log_7z_file_loss(
                    member_name=member_name,
                    expected_bytes=expected_sizes.get(member_name),
                    extracted_file_path=out_path,
                )
            return outputs

        args = ["x", str(file_path), f"-o{base}", "-y"]
        args.append("-aoa" if overwrite else "-aos")
        args.extend(to_extract)

        result = _run_7zz(args)

        print(f"[7ZZ] returncode={result.returncode}")

        if result.stderr:
            print(f"[7ZZ] stderr:\n{result.stderr}")

        extracted_now: List[str] = []

        for n in to_extract:
            out_path = _safe_join(base_path, n)
            if out_path.exists():
                extracted_now.append(str(out_path))
                outputs.append(str(out_path))

        for out in extracted_now:
            out_path = Path(out)
            member_name = _normalize_member_name(str(out_path.relative_to(base_path)))
            log_7z_file_loss(
                member_name=member_name,
                expected_bytes=expected_sizes.get(member_name),
                extracted_file_path=out_path,
            )

        if result.returncode != 0:
            if outputs:
                print(
                    f"[WARN] 7zz retornou código {result.returncode}, "
                    f"mas {len(outputs)} arquivo(s) foram extraídos."
                )
                return outputs

            print(f"ERROR: {result.stderr or result.stdout}")
            return []

        return outputs

    except Exception as e:
        print(f"ERROR: {e}")
        return []