import os
import gc
import shutil
from typing import Optional, Dict, Any, Union
from sqlalchemy.engine import Engine
from minio import Minio
from botocore.client import BaseClient

from utils.cloud_utils import (
    upload_to_cloud_from_memory, upload_to_cloud_from_disk,
    upload_directory_to_cloud 
)

from utils.database_utils.alch import fetch_one, insert, update  

from utils.hash_utils import (
    compute_file_hash, compute_directory_hash, get_existing_hash_record, is_hash_equal
)

LAYER_ID = 1

def _insert_new_hash_record(eng, id_source, path_in_bucket, object_name, hash_str, version_str, is_base) -> bool:
    return insert(
        eng,
        "INSERT INTO data_lake_control.raw_layer_control (fk_source, fk_layer, path_in_bucket, object_name, hash, version, is_base, is_current) "
        "VALUES (:fk_source, :fk_layer, :path_in_bucket, :object_name, :hash, :version, :is_base, :is_current)",
        {
            "fk_source": id_source,
            "fk_layer": LAYER_ID,
            "path_in_bucket": path_in_bucket,
            "object_name": object_name,
            "hash": hash_str,
            "version": version_str,
            "is_base": is_base,
            "is_current": True
        }
    )

def _invalidate_old_hash_record(eng, record_id) -> bool:
    return update(
        eng,
        "UPDATE data_lake_control.raw_layer_control SET is_current = :is_current, is_standard_processed = :is_standard_processed WHERE id = :id",
        {"is_current": False, "id": record_id, "is_standard_processed": False}
    )

def _upload_and_register(
    cloud_client: Union[Minio, BaseClient],
    database_client: Engine,
    *,
    bucket: str,
    folder: str,
    source_id: int,
    object_name: str,
    object_hash: str,
    data: Optional[bytes] = None,
    local_path: Optional[str] = None,
    is_base: bool
) -> bool:
    if data is not None:
        upload_status, created_id = upload_to_cloud_from_memory(
            folder_destination=folder,
            file_bytes=data,
            bucket_name=bucket,
            object_name=object_name,
            client=cloud_client,
        )
    elif local_path is not None:
        upload_status, created_id = upload_to_cloud_from_disk(
            folder_destination=folder,
            file_path=local_path,
            bucket_name=bucket,
            object_name=object_name,
            client=cloud_client,
        )
    else:
        raise ValueError("Forneça 'data' ou 'local_path'.")

    if not upload_status:
        print("Erro ao fazer upload para o cloud storage.")
        return False

    if not _insert_new_hash_record(
        database_client,
        source_id,
        folder,
        object_name,
        object_hash,
        created_id,
        is_base
    ):
        print("Erro ao inserir novo hash no banco de dados.")
        return False

    return True


def _upsert_object_by_hash(
    cloud_client: Union[Minio, BaseClient],
    database_client: Engine,
    *,
    bucket: str,
    folder: str,
    source_id: int,
    object_name: str,
    object_hash: str,
    data: Optional[bytes] = None,
    local_path: Optional[str] = None,
    is_base: bool
) -> None:
    fetch_status, record = get_existing_hash_record(
        database_client, source_id, folder, object_name
    )

    if fetch_status and record:
        if is_hash_equal(object_hash, record["hash"]):
            print(f"'{object_name}': hash idêntico. Nenhuma ação.")
            return
        
        print(f"'{object_name}': hash diferente. Atualizando...")
        if not _upload_and_register(
            cloud_client,
            database_client,
            bucket=bucket,
            folder=folder,
            source_id=source_id,
            object_name=object_name,
            object_hash=object_hash,
            data=data,
            local_path=local_path,
            is_base=is_base
        ):
            raise RuntimeError(f"Falha no upload/registro da nova versão de '{object_name}'.")
        if not _invalidate_old_hash_record(database_client, record["id"]):
            print(f"[WARN] '{object_name}': nova versão registrada, mas falhou ao invalidar o registro antigo id={record['id']}.")
        return

    print(f"'{object_name}': não registrado. Fazendo upload e inserção...")
    if not _upload_and_register(
        cloud_client,
        database_client,
        bucket=bucket,
        folder=folder,
        source_id=source_id,
        object_name=object_name,
        object_hash=object_hash,
        data=data,
        local_path=local_path,
        is_base=is_base
    ):
        raise RuntimeError(f"Falha no upload/registro de '{object_name}'.")


def handle_register_and_store_file(
    *,
    file_name: str,
    cloud_client: Union[Minio, BaseClient],
    database_client: Engine,
    source_id: int,
    bucket: str,
    folder: str,
    data: Optional[bytes] = None,
    file_path: Optional[str] = None,
    is_base: bool,
    delete_local_on_finish: bool = True,
) -> None:
    if data is None and file_path is None:
        raise ValueError("Forneça 'data' (bytes) ou 'file_path'.")

    print(f"[ARQUIVO] {file_name}")

    file_hash = compute_file_hash(data if data is not None else file_path)

    try:
        _upsert_object_by_hash(
            cloud_client,
            database_client,
            bucket=bucket,
            folder=folder,
            source_id=source_id,
            object_name=file_name,
            object_hash=file_hash,
            data=data,
            local_path=file_path,
            is_base=is_base
        )
    finally:
        if delete_local_on_finish and file_path:
            try:
                os.remove(file_path)
            except Exception as e:
                print(f"Aviso: falha ao remover '{file_path}': {e}")

        if data is not None:
            del data
            gc.collect()