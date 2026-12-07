from __future__ import annotations
import fnmatch
from pathlib import Path
from typing import List, Optional, Sequence, Tuple
from zipfile import ZipFile, is_zipfile, BadZipFile

from utils.compressed_file_utils.common import PathLike, _ensure_dir, _safe_join, _normalize_member_name

def is_valid_zip(file_path: PathLike) -> Tuple[bool, Optional[str]]:
    try:
        p = Path(file_path)
        if not p.exists():
            return False, "Arquivo não encontrado."
        if not p.is_file():
            return False, "O caminho informado não é um arquivo."
        if not is_zipfile(p):
            return False, "Estrutura ZIP inválida."
        try:
            with ZipFile(p, "r") as zf:
                corrupt = zf.testzip()
                if corrupt is not None:
                    return False, f"ZIP corrompido (membro: {corrupt})."
        except BadZipFile:
            return False, "ZIP corrompido."
        except Exception as e:
            return False, f"Falha ao abrir ZIP: {e}"
        return True, None
    except Exception as e:
        return False, f"Erro inesperado: {e}"

def list_zip_contents(file_path: PathLike) -> List[str]:
    ok, _ = is_valid_zip(file_path)
    if not ok:
        return []
    try:
        with ZipFile(file_path, "r") as zf:
            out: List[str] = []
            for info in zf.infolist():
                if info.is_dir():
                    continue
                out.append(_normalize_member_name(info.filename))
            return out
    except Exception:
        return []

def extract_selected_from_zip(
    file_path: PathLike,
    folder_destination: PathLike,
    member_names: Sequence[str],
    overwrite: bool = False,
) -> List[str]:
    ok, _ = is_valid_zip(file_path)
    if not ok or not member_names:
        return []
    outputs: List[str] = []
    try:
        base = _ensure_dir(folder_destination)
        with ZipFile(file_path, "r") as zf:
            name_map = {}
            for info in zf.infolist():
                if info.is_dir():
                    continue
                raw = info.filename
                norm = _normalize_member_name(raw)
                name_map[norm] = raw
            for m in member_names:
                if m not in name_map:
                    continue
                raw = name_map[m]
                target_path = _safe_join(base, m)
                _ensure_dir(target_path.parent)
                if target_path.exists() and not overwrite:
                    outputs.append(str(target_path)); continue
                with zf.open(raw, "r") as src, open(target_path, "wb") as out:
                    for chunk in iter(lambda: src.read(1024 * 1024), b""):
                        out.write(chunk)
                outputs.append(str(target_path))
        return outputs
    except Exception:
        return []

def extract_all_from_zip(
    file_path: PathLike,
    folder_destination: PathLike,
    overwrite: bool = False,
    patterns: Optional[Sequence[str]] = None,
    suffixes: Optional[Sequence[str]] = None,
) -> List[str]:
    ok, _ = is_valid_zip(file_path)
    if not ok:
        return []
    outputs: List[str] = []
    try:
        base = _ensure_dir(folder_destination)
        with ZipFile(file_path, "r") as zf:
            members = []
            for info in zf.infolist():
                if info.is_dir():
                    continue
                norm = _normalize_member_name(info.filename)
                members.append((norm, info.filename))
            if patterns:
                members = [(n, r) for (n, r) in members if any(fnmatch.fnmatch(n, p) for p in patterns)]
            if suffixes:
                low = tuple(s.lower() for s in suffixes)
                members = [(n, r) for (n, r) in members if n.lower().endswith(low)]
            for norm, raw in members:
                target_path = _safe_join(base, norm)
                _ensure_dir(target_path.parent)
                if target_path.exists() and not overwrite:
                    outputs.append(str(target_path)); continue
                with zf.open(raw, "r") as src, open(target_path, "wb") as out:
                    for chunk in iter(lambda: src.read(1024 * 1024), b""):
                        out.write(chunk)
                outputs.append(str(target_path))
        return outputs
    except Exception:
        return []

def _mk_demo_files(root: Path) -> None:
    (root / "subdir").mkdir(parents=True, exist_ok=True)
    (root / "a.txt").write_text("alpha\n", encoding="utf-8")
    (root / "b.csv").write_text("col1,col2\n1,2\n3,4\n", encoding="utf-8")
    (root / "subdir" / "c.dbc").write_bytes(b"DBCFAKE\x00\x01")
    (root / "subdir" / "d.md").write_text("# hello\n", encoding="utf-8")

def _mk_zip(src_dir: Path, out_zip: Path) -> None:
    from zipfile import ZipFile, ZIP_DEFLATED
    with ZipFile(out_zip, "w", ZIP_DEFLATED) as zf:
        for p in src_dir.rglob("*"):
            if p.is_file():
                zf.write(p, p.relative_to(src_dir).as_posix())

def _assert(cond: bool, m: str) -> None:
    if not cond:
        raise AssertionError(m)

def testes_zip() -> None:
    print("Executando testes .zip")

    import tempfile
    tmp = Path(tempfile.mkdtemp())
    work = tmp / "zip"; src = work/"src"; out = work/"out"
    src.mkdir(parents=True, exist_ok=True); out.mkdir(parents=True, exist_ok=True)
    _mk_demo_files(src)
    zf = work/"demo.zip"; _mk_zip(src, zf)

    ok, err = is_valid_zip(zf); print("is_valid_zip:", ok, err); _assert(ok, "ZIP válido")
    names = list_zip_contents(zf); print("list_zip_contents:", names); _assert(len(names)>=3, "lista membros")

    ext = extract_all_from_zip(zf, out, suffixes=[".md"]); print("extract_all .md:", ext); _assert(any(p.endswith("d.md") for p in ext), "extrai .md")
    target = [n for n in names if n.endswith("b.csv")][0]
    sel = extract_selected_from_zip(zf, out, [target], overwrite=False); print("extract_selected b.csv:", sel); _assert(sel, "sel ok")

    print("Testes finalizados")

if __name__ == "__main__":
    testes_zip()
