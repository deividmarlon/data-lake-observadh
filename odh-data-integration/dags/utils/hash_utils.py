from io import BytesIO
from pathlib import Path
import hashlib
from utils.database_utils.alch import fetch_one, insert, update  
from typing import Tuple, Optional 

def compute_file_hash(source, chunk_size=4096):
    hasher = hashlib.sha256()

    if isinstance(source, (str, Path)):
        with open(source, 'rb') as f:
            for chunk in iter(lambda: f.read(chunk_size), b''):
                hasher.update(chunk)
    elif isinstance(source, bytes):
        stream = BytesIO(source)
        for chunk in iter(lambda: stream.read(chunk_size), b''):
            hasher.update(chunk)
    elif hasattr(source, 'read'):
        for chunk in iter(lambda: source.read(chunk_size), b''):
            hasher.update(chunk)
    else:
        raise TypeError("source deve ser um caminho de arquivo, bytes, ou objeto tipo arquivo com .read()")

    return hasher.hexdigest()

def compute_directory_hash(directory_path: str) -> str:
    sha256_hash = hashlib.sha256()
    
    for root, dirs, files in sorted(os.walk(directory_path)):
        dirs.sort()
        files.sort()
        for filename in files:
            file_path = os.path.join(root, filename)
            try:
                with open(file_path, "rb") as f:
                    for byte_block in iter(lambda: f.read(4096), b""):
                        sha256_hash.update(byte_block)
            except IOError:
                continue
                
    return sha256_hash.hexdigest()
    
def get_existing_hash_record(eng, source_id, path_in_bucket, object_name) -> Tuple[bool, Optional[dict]]:
    return fetch_one(
        eng,
        "SELECT * FROM data_lake_control.raw_layer_control "
        "WHERE fk_source = :fk_source "
        "AND path_in_bucket = :path_in_bucket "
        "AND object_name = :object_name "
        "AND is_current = :is_current",
        {
            "fk_source": source_id,
            "path_in_bucket": path_in_bucket,
            "object_name": object_name,
            "is_current": True
        }
    )

def is_hash_equal(existing_hash: str, new_hash: str) -> bool:
    return existing_hash == new_hash

