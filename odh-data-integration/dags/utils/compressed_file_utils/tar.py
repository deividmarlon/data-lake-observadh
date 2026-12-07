from __future__ import annotations
import fnmatch, tarfile, shutil
from pathlib import Path
from typing import List, Optional, Sequence, Tuple

from utils.compressed_file_utils.common import PathLike, _ensure_dir, _safe_join, _normalize_member_name

def is_valid_tar(file_path: PathLike) -> Tuple[bool, Optional[str]]:
    p = Path(file_path)
    if not p.exists() or not p.is_file():
        return False, "Arquivo não encontrado ou inválido."
    try:
        if not tarfile.is_tarfile(str(p)):
            return False, "Estrutura TAR inválida."
        with tarfile.open(str(p), mode="r:*") as tf:
            tf.getmembers()
        return True, None
    except Exception as e:
        return False, f"TAR inválido/corrompido: {e}"

def list_tar_contents(file_path: PathLike) -> List[str]:
    ok, _ = is_valid_tar(file_path)
    if not ok: return []
    try:
        with tarfile.open(str(file_path), mode="r:*") as tf:
            out = []
            for m in tf.getmembers():
                if m.isdir(): continue
                out.append(_normalize_member_name(m.name))
            return out
    except Exception:
        return []

def extract_selected_from_tar(
    file_path: PathLike,
    folder_destination: PathLike,
    member_names: Sequence[str],
    overwrite: bool = False,
) -> List[str]:
    ok, _ = is_valid_tar(file_path)
    if not ok or not member_names: return []
    outputs: List[str] = []
    try:
        base = _ensure_dir(folder_destination)
        with tarfile.open(str(file_path), mode="r:*") as tf:
            index = {}
            for m in tf.getmembers():
                if m.isdir(): continue
                index[_normalize_member_name(m.name)] = m
            for wanted in member_names:
                if wanted not in index: continue
                m = index[wanted]
                target_path = _safe_join(Path(base), wanted)
                _ensure_dir(target_path.parent)
                if target_path.exists() and not overwrite:
                    outputs.append(str(target_path)); continue
                src = tf.extractfile(m)
                if src is None: continue
                with src, open(target_path, "wb") as out:
                    shutil.copyfileobj(src, out)
                outputs.append(str(target_path))
        return outputs
    except Exception:
        return []

def extract_all_from_tar(
    file_path: PathLike,
    folder_destination: PathLike,
    overwrite: bool = False,
    patterns: Optional[Sequence[str]] = None,
    suffixes: Optional[Sequence[str]] = None,
) -> List[str]:
    ok, _ = is_valid_tar(file_path)
    if not ok: return []
    outputs: List[str] = []
    try:
        base = _ensure_dir(folder_destination)
        with tarfile.open(str(file_path), mode="r:*") as tf:
            members = [m for m in tf.getmembers() if not m.isdir()]
            sel = []
            for m in members:
                norm = _normalize_member_name(m.name)
                if patterns and not any(fnmatch.fnmatch(norm, p) for p in patterns):
                    continue
                if suffixes and (not norm.lower().endswith(tuple(s.lower() for s in suffixes))):
                    continue
                sel.append((norm, m))
            if not patterns and not suffixes:
                sel = [(_normalize_member_name(m.name), m) for m in members]
            for norm, m in sel:
                target_path = _safe_join(Path(base), norm)
                _ensure_dir(target_path.parent)
                if target_path.exists() and not overwrite:
                    outputs.append(str(target_path)); continue
                src = tf.extractfile(m)
                if src is None: continue
                with src, open(target_path, "wb") as out:
                    shutil.copyfileobj(src, out)
                outputs.append(str(target_path))
        return outputs
    except Exception:
        return []

def _mk_demo_files(root: Path) -> None:
    (root / "subdir").mkdir(parents=True, exist_ok=True)
    (root / "a.txt").write_text("alpha\n", encoding="utf-8")
    (root / "b.csv").write_text("col1,col2\n1,2\n3,4\n", encoding="utf-8")
    (root / "subdir" / "d.md").write_text("# hello\n", encoding="utf-8")

def _mk_tar(src_dir: Path, out_tar: Path, mode="w:gz") -> None:
    with tarfile.open(out_tar, mode) as tf:
        tf.add(src_dir, arcname=".")

def _assert(c: bool, m: str) -> None:
    if not c: raise AssertionError(m)

def testes_tar() -> None:
    print("Executando testes .tar")

    import tempfile
    tmp = Path(tempfile.mkdtemp())
    work = tmp/"tar"; src=work/"src"; out=work/"out"
    src.mkdir(parents=True, exist_ok=True); out.mkdir(parents=True, exist_ok=True)
    _mk_demo_files(src)
    tgz = work/"demo.tar.gz"; _mk_tar(src, tgz, "w:gz")

    ok, err = is_valid_tar(tgz); print("is_valid_tar:", ok, err); _assert(ok, "válido")
    names = list_tar_contents(tgz); print("names:", names); _assert(len(names)>=3, "lista")
    ext = extract_all_from_tar(tgz, out, suffixes=[".csv"]); _assert(any(p.endswith("b.csv") for p in ext), "csv")
    target = [n for n in names if n.endswith("d.md")][0]
    sel = extract_selected_from_tar(tgz, out, [target]); _assert(sel, "selected")
    
    print("Testes finalizados")

if __name__ == "__main__":
    testes_tar()
