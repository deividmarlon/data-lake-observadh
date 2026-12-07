from pathlib import Path
from typing import List, Optional, Sequence, Tuple

from utils.compressed_file_utils.common import PathLike

from utils.compressed_file_utils.common import guess_archive_type

from utils.compressed_file_utils.zip import (
    is_valid_zip,
    list_zip_contents,
    extract_selected_from_zip,
    extract_all_from_zip,
)
from utils.compressed_file_utils.rar import (
    is_valid_rar,
    list_rar_contents,
    extract_selected_from_rar,
    extract_all_from_rar,
)
from utils.compressed_file_utils.seven_zip import (
    is_valid_7z,
    list_7z_contents,
    extract_selected_from_7z,
    extract_all_from_7z,
)
from utils.compressed_file_utils.tar import (
    is_valid_tar,
    list_tar_contents,
    extract_selected_from_tar,
    extract_all_from_tar,
)
from utils.compressed_file_utils.gz import (
    is_valid_gz,
    list_gz_contents,
    extract_gz,
)

_COMPRESSED_ARCHIVE_SUFFIXES = ( ".zip", ".rar", ".7z", ".tar", ".gz")

def is_compressed(path: PathLike) -> bool:
    p = Path(path)
    name = p.name.lower()

    if name.endswith(_COMPRESSED_ARCHIVE_SUFFIXES):
        return True

    return False
    
def is_valid_compressed_archive(file_path: PathLike) -> Tuple[bool, Optional[str]]:
    t = guess_archive_type(file_path)
    if t == "zip":
        return is_valid_zip(file_path)
    if t == "rar":
        return is_valid_rar(file_path)
    if t == "7z":
        return is_valid_7z(file_path)
    if t == "tar":
        return is_valid_tar(file_path)
    if t == "gz":
        return is_valid_gz(file_path)
    return False, "Formato não suportado ou desconhecido."

def list_compressed_archive_contents(file_path: PathLike) -> List[str]:
    t = guess_archive_type(file_path)
    if t == "zip": return list_zip_contents(file_path)
    if t == "rar": return list_rar_contents(file_path)
    if t == "7z":  return list_7z_contents(file_path)
    if t == "tar": return list_tar_contents(file_path)
    if t == "gz":  return list_gz_contents(file_path)
    return []

def extract_selected_from_compressed_archive(
    file_path: PathLike,
    folder_destination: PathLike,
    member_names: Sequence[str],
    overwrite: bool = False,
) -> List[str]:
    t = guess_archive_type(file_path)
    if t == "zip":
        return extract_selected_from_zip(file_path, folder_destination, member_names, overwrite)
    if t == "rar":
        return extract_selected_from_rar(file_path, folder_destination, member_names, overwrite)
    if t == "7z":
        return extract_selected_from_7z(file_path, folder_destination, member_names, overwrite)
    if t == "tar":
        return extract_selected_from_tar(file_path, folder_destination, member_names, overwrite)
    if t == "gz":
        target = member_names[0] if member_names else None
        return extract_gz(file_path, folder_destination, target, overwrite)
    return []


def extract_all_from_compressed_archive(
    file_path: PathLike,
    folder_destination: PathLike,
    overwrite: bool = False,
    patterns: Optional[Sequence[str]] = None,
    suffixes: Optional[Sequence[str]] = None,
    recursive: bool = False,
    keep_archives: bool = False,
    max_depth: int = 5,
    _depth: int = 0,
) -> List[str]:

    if recursive and _depth > max_depth:
        return []

    t = guess_archive_type(file_path)

    if t == "zip":
        extracted = extract_all_from_zip(
            file_path, folder_destination, overwrite, patterns, suffixes
        )
    elif t == "rar":
        extracted = extract_all_from_rar(
            file_path, folder_destination, overwrite, patterns, suffixes
        )
    elif t == "7z":
        extracted = extract_all_from_7z(
            file_path, folder_destination, overwrite, patterns, suffixes
        )
    elif t == "tar":
        extracted = extract_all_from_tar(
            file_path, folder_destination, overwrite, patterns, suffixes
        )
    elif t == "gz":
        extracted = extract_gz(
            file_path, folder_destination, None, overwrite
        )
    else:
        return []

    if not recursive:
        return extracted
    
    all_outputs: List[str] = list(extracted)

    for path in extracted: 
        if not is_compressed(path):
            continue
        try:
            child_outputs = extract_all_from_compressed_archive(
                path,
                Path(path).parent,
                overwrite=overwrite,
                patterns=patterns,
                suffixes=suffixes,
                recursive=True,
                keep_archives=keep_archives,
                max_depth=max_depth,
                _depth=_depth + 1,
            )
            all_outputs.extend(child_outputs)
        except Exception as e:
            print("Falha ao extrair recursivamente %s: %s", path, e)
            raise

    return all_outputs