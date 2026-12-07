from __future__ import annotations
import gzip, shutil
from pathlib import Path
from typing import List, Optional, Tuple

from utils.compressed_file_utils.common import PathLike, _ensure_dir, _safe_join, _normalize_member_name

def is_valid_gz(file_path: PathLike) -> Tuple[bool, Optional[str]]:
    p = Path(file_path)
    if not p.exists() or not p.is_file():
        return False, "Arquivo não encontrado ou inválido."
    try:
        with gzip.open(str(p), "rb") as f:
            f.read(1)
        return True, None
    except Exception as e:
        return False, f"GZ inválido/corrompido: {e}"

def list_gz_contents(file_path: PathLike) -> List[str]:
    ok, _ = is_valid_gz(file_path)
    if not ok: return []
    p = Path(file_path)
    base = p.name
    if base.lower().endswith(".gz"):
        base = base[:-3] or "decompressed"
    return [base]

def extract_gz(
    file_path: PathLike,
    folder_destination: PathLike,
    target_name: Optional[str] = None,
    overwrite: bool = False,
) -> List[str]:
    ok, _ = is_valid_gz(file_path)
    if not ok: return []
    try:
        base = _ensure_dir(folder_destination)
        if target_name is None:
            target_name = list_gz_contents(file_path)[0]
        target_path = _safe_join(Path(base), _normalize_member_name(target_name))
        if target_path.exists() and not overwrite:
            return [str(target_path)]
        with gzip.open(str(file_path), "rb") as src, open(target_path, "wb") as out:
            shutil.copyfileobj(src, out)
        return [str(target_path)]
    except Exception:
        return []

def _mk_gz(single_file: Path, out_gz: Path) -> None:
    with open(single_file, "rb") as src, gzip.open(out_gz, "wb") as gz:
        shutil.copyfileobj(src, gz)

def _assert(c: bool, m: str) -> None:
    if not c: raise AssertionError(m)

def testes_gz() -> None:
    print("Executando testes .gz")

    import tempfile
    tmp = Path(tempfile.mkdtemp())
    work = tmp/"gz"; src=work/"src"; out=work/"out"
    src.mkdir(parents=True, exist_ok=True); out.mkdir(parents=True, exist_ok=True)
    source = src/"bigfile.dat"; source.write_bytes(b"x"*1024*10)
    gz = work/"bigfile.dat.gz"; _mk_gz(source, gz)

    ok, err = is_valid_gz(gz); _assert(ok, "gz válido")
    names = list_gz_contents(gz); _assert(names and names[0].endswith("bigfile.dat"), "nome sugerido")
    out1 = extract_gz(gz, out); _assert(out1 and Path(out1[0]).exists(), "descomprime")

    print("Testes finalizados")

if __name__ == "__main__":
    testes_gz()
