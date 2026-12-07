from __future__ import annotations
import fnmatch
import traceback
import subprocess
from pathlib import Path
from typing import List, Optional, Sequence, Tuple

from utils.compressed_file_utils.common import PathLike, _ensure_dir, _safe_join, _normalize_member_name

try:
    import rarfile
    print(f"_HAS_RARFILE")
    rarfile.TOOL_PATH = "7z" 
    _HAS_RARFILE = True
except Exception as e:
    print(f"ERROR: {e}")
    _HAS_RARFILE = False

def is_valid_rar(file_path: PathLike) -> Tuple[bool, Optional[str]]:
    if not _HAS_RARFILE:
        return False, "Dependência 'rarfile' não instalada."
    p = Path(file_path)
    if not p.exists() or not p.is_file():
        return False, "Arquivo não encontrado ou inválido."
    try:
        if not rarfile.is_rarfile(str(p)):
            return False, "Estrutura RAR inválida."
        with rarfile.RarFile(str(p), "r") as rf:
            _ = rf.infolist()
        return True, None
    except rarfile.RarCannotExec as e:
        return False, f"Backend RAR ausente. Instale 'unar' ou 'unrar'. Detalhes: {e}"
    except rarfile.Error as e:
        return False, f"RAR inválido/corrompido: {e}"
    except Exception as e:
        print(f"ERROR: {e}")
        return False, f"Erro inesperado: {e}"

def list_rar_contents(file_path: PathLike) -> List[str]:
    ok, _ = is_valid_rar(file_path)
    if not ok: return []
    try:
        with rarfile.RarFile(str(file_path), "r") as rf:
            out = []
            for info in rf.infolist():
                if info.isdir(): continue
                out.append(_normalize_member_name(info.filename))
            return out
    except Exception as e:
        print(f"ERROR: {e}")
        return []

def extract_selected_from_rar(
    file_path: PathLike,
    folder_destination: PathLike,
    member_names: Sequence[str],
    overwrite: bool = False,
) -> List[str]:
    ok, _ = is_valid_rar(file_path)
    if not ok or not member_names: return []
    outputs: List[str] = []
    try:
        base = _ensure_dir(folder_destination)
        with rarfile.RarFile(str(file_path), "r") as rf:
            name_set = set(member_names)
            for info in rf.infolist():
                if info.isdir(): continue
                norm = _normalize_member_name(info.filename)
                if norm not in name_set: continue
                target_path = _safe_join(base, norm)
                _ensure_dir(target_path.parent)
                if target_path.exists() and not overwrite:
                    outputs.append(str(target_path)); continue
                with rf.open(info) as src, open(target_path, "wb") as out:
                    for chunk in iter(lambda: src.read(1024*1024), b""):
                        out.write(chunk)
                outputs.append(str(target_path))
        return outputs
    except Exception as e:
        print(f"ERROR: {e}")
        return []

def extract_all_from_rar(
    file_path: PathLike,
    folder_destination: PathLike,
    overwrite: bool = False,
    patterns: Optional[Sequence[str]] = None,
    suffixes: Optional[Sequence[str]] = None,
) -> List[str]:
    base = Path(_ensure_dir(folder_destination))
    rar_path = str(Path(file_path))

    ao_flag = "-aoa" if overwrite else "-aos"

    cmd = ["7zz", "x", rar_path, f"-o{str(base)}", "-y", ao_flag]

    p = subprocess.run(cmd, stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True)
    if p.returncode != 0:
        raise RuntimeError(
            f"Falha ao extrair RAR com 7zz (code={p.returncode}).\n"
            f"CMD: {cmd}\n"
            f"STDOUT:\n{p.stdout}\n"
            f"STDERR:\n{p.stderr}\n"
        )

    extracted = [str(x) for x in base.rglob("*") if x.is_file()]

    if suffixes:
        suffixes_l = tuple(s.lower() for s in suffixes)
        extracted = [p for p in extracted if p.lower().endswith(suffixes_l)]

    if patterns:
        import fnmatch
        extracted = [p for p in extracted if any(fnmatch.fnmatch(Path(p).name, pat) for pat in patterns)]

    return extracted

def _check_rar_backend_available() -> bool:
    if not _HAS_RARFILE:
        return False
    try:
        rarfile.custom_check([rarfile.UNAR_TOOL, rarfile.UNRAR_TOOL, rarfile.BSDTAR_TOOL])
        return True
    except Exception as e:
        print(f"ERROR: {e}")
        return False

def _mk_demo_files(root: Path) -> None:
    (root / "subdir").mkdir(parents=True, exist_ok=True)
    (root / "a.txt").write_text("alpha\n", encoding="utf-8")
    (root / "b.csv").write_text("col1,col2\n1,2\n3,4\n", encoding="utf-8")
    (root / "subdir" / "c.dbc").write_bytes(b"DBCFAKE\x00\x01")
    (root / "subdir" / "d.md").write_text("# hello\n", encoding="utf-8")

def _mk_rar(src_dir: Path, out_rar: Path) -> bool:
    rar_cmd = shutil.which("rar") or shutil.which("rar.exe")
    if not rar_cmd:
        return False
    try:
        members = [str(p.relative_to(src_dir)) for p in src_dir.rglob("*") if p.is_file()]
        if not members:
            return False
        cmd = [rar_cmd, "a", "-r", str(out_rar)] + members
        subprocess.run(cmd, cwd=str(src_dir), check=True, stdout=subprocess.PIPE, stderr=subprocess.PIPE)
        return True
    except Exception as e:
        print(f"ERROR: {e}")
        return False

def _mk_corrupt_file(path: Path, size: int = 64) -> None:
    path.write_bytes(os.urandom(size))

def _assert(c: bool, m: str) -> None:
    if not c: raise AssertionError(m)

def testes_rar() -> None:
    print("Executando testes .rar")

    import tempfile
    tmp = Path(tempfile.mkdtemp())
    work = tmp / "rar"
    src = work / "src"
    out = work / "out"
    src.mkdir(parents=True, exist_ok=True)
    out.mkdir(parents=True, exist_ok=True)
    _mk_demo_files(src)

    backend_ok = _check_rar_backend_available()
    print(f"\n== RAR == (backend_ok={backend_ok}, rarfile_instalado={_HAS_RARFILE})")

    rar_path = work / "demo.rar"
    created = _mk_rar(src, rar_path)

    if not created:
        print("\n== RAR (sem CLI 'rar') ==")
        ok, err = is_valid_rar(rar_path)
        print("is_valid_rar(arquivo inexistente):", ok, err)
        _assert(not ok, "RAR inexistente deveria falhar")

        bad = work / "bad.rar"
        _mk_corrupt_file(bad)
        ok2, err2 = is_valid_rar(bad)
        print("is_valid_rar(arquivo corrompido):", ok2, err2)
        _assert(not ok2, "RAR corrompido deveria falhar")
        print("testes_rar (caminhos de erro) ok")
        return

    print("\n== RAR (caminho feliz) ==")
    ok, err = is_valid_rar(rar_path)
    print("is_valid_rar:", ok, err)
    _assert(ok, "RAR deveria ser válido (com backend disponível)")

    names = list_rar_contents(rar_path)
    print("list_rar_contents (até 10):", names[:10], f"... (total {len(names)})")
    _assert(len(names) >= 3, "RAR deveria listar membros")

    ext_all_csv = extract_all_from_rar(rar_path, out, overwrite=False, suffixes=[".csv"])
    print("extract_all_from_rar suffix .csv:", ext_all_csv)
    _assert(any(p.endswith("b.csv") for p in ext_all_csv), "Deveria extrair b.csv")

    target = next(n for n in names if n.endswith("d.md"))
    ext_sel = extract_selected_from_rar(rar_path, out, [target], overwrite=False)
    print("extract_selected_from_rar d.md:", ext_sel)
    _assert(any(p.endswith("d.md") for p in ext_sel), "Deveria extrair d.md")

    ext_sel2 = extract_selected_from_rar(rar_path, out, [target], overwrite=False)
    print("extract_selected_from_rar d.md (no overwrite):", ext_sel2)
    _assert(len(ext_sel2) == 1 and ext_sel2[0] == ext_sel[0], "Sem overwrite, deve retornar o caminho existente")

    print("Testes finalizados")
if __name__ == "__main__":
    testes_rar()
