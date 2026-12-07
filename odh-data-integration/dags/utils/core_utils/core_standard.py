import os
import gc
import shutil
from typing import Optional, Dict, Any, Union, List, Tuple
from sqlalchemy.engine import Engine, Row
from minio import Minio
from botocore.client import BaseClient

from datetime import datetime, timezone

from utils.cloud_utils import (
    upload_to_cloud_from_memory, upload_to_cloud_from_disk,
    upload_directory_to_cloud , delete_from_cloud
)

from utils.database_utils.alch import fetch_all, insert, update, delete

LAYER_ID = 2

def update_is_standard_processed_at_raw(
    engine: Engine,
    raw_control_id: int,
)-> None:
    sql = """
        UPDATE data_lake_control.raw_layer_control 
            SET is_standard_processed = :is_standard_processed
            WHERE id = :raw_control_id;
    """
    rows = update(
        engine,
        sql,
        {"is_standard_processed": True, "raw_control_id": raw_control_id}
    )
    if not rows:
        raise RuntimeError(f"[DB] Falha ao marcar is_standard_processed=True para raw id={raw_control_id}.")

def update_erased_from_standard_at_raw(
    engine: Engine,
    raw_control_ids: List[int],
) -> None:
    sql = """
        UPDATE data_lake_control.raw_layer_control
           SET erased_from_standard = :erased_from_standard
         WHERE id = ANY(:raw_control_ids);
    """
    update(
        engine,
        sql,
        {
            "erased_from_standard": True,
            "raw_control_ids": raw_control_ids,
        }
    ) 

def register_standard_control(
    engine: Engine,
    raw_control_id: int,
    prefix: str,
    object_name: str,    
    processed_at: Optional[datetime] = None,
) -> bool:
    try:
        return insert(
            engine,
            "INSERT INTO data_lake_control.standard_layer_control (fk_raw, path_in_bucket, object_name, fk_layer) "
            "VALUES (:fk_raw, :prefix, :object_name, :fk_layer)",
            {
                "fk_raw": raw_control_id,
                "prefix": prefix,
                "object_name": object_name,                
                "fk_layer": LAYER_ID
            }
        )
    except Exception as e:
        print(f"[DB] Falha ao registrar na standard_layer_control para raw id={raw_control_id}: {e}")
        return False

def get_non_current_records(
    database_client: Engine,
    source_id: int,
) -> List[Row]:
    sql = """
        SELECT id, path_in_bucket, object_name
        FROM data_lake_control.raw_layer_control 
        WHERE is_current = :is_current
          AND fk_source = :fk_source
          AND is_standard_processed = :is_standard_processed
          AND erased_from_standard = :erased_from_standard
          AND is_base = :is_base
    """
    ok, rows = fetch_all(
            database_client,
            sql,
        {
            "is_current": False,
            "fk_source": source_id,
            "is_standard_processed": False,
            "erased_from_standard": False,
            "is_base": True
        }
    )
    return rows if ok else []

def get_partially_standardized_records(
    database_client: Engine,
    source_id: int,
) -> List[Row]:
    sql = """
        SELECT DISTINCT
            r.id,
            r.path_in_bucket,
            r.object_name
        FROM data_lake_control.raw_layer_control r
        INNER JOIN data_lake_control.standard_layer_control s
            ON s.fk_raw = r.id
        WHERE r.is_current = :is_current
          AND r.fk_source = :fk_source
          AND r.is_standard_processed = :is_standard_processed
          AND r.erased_from_standard = :erased_from_standard
          AND r.is_base = :is_base
    """
    ok, rows = fetch_all(
        database_client,
        sql,
        {
            "is_current": True,
            "fk_source": source_id,
            "is_standard_processed": False,
            "erased_from_standard": False,
            "is_base": True,
        },
    )
    return rows if ok else []

def delete_invalid_records_from_standard_control(
    database_client: Engine,
    invalid_ids: List[int],
    *,
    partially: Optional[bool] = False
) -> None:

    if not invalid_ids:
        print("[INFO] Nenhum ID inválido para deletar no standard_layer_control.")
        return

    ids = [int(x) for x in invalid_ids]

    sql = """
        DELETE FROM data_lake_control.standard_layer_control 
        WHERE fk_raw = ANY(:ids)
    """

    delete(database_client, sql, {"ids": ids})

    if not partially:
        update_erased_from_standard_at_raw(database_client, invalid_ids)

def get_standard_artifacts_by_raw_ids(
    database_client: Engine,
    raw_ids: List[int],
) -> List[Row]:
    if not raw_ids:
        return []

    sql = """
        SELECT fk_raw, path_in_bucket, object_name
        FROM data_lake_control.standard_layer_control
        WHERE fk_raw = ANY(:raw_ids)
    """
    ok, rows = fetch_all(
        database_client,
        sql,
        {"raw_ids": [int(x) for x in raw_ids]},
    )
    if not ok:
        raise RuntimeError("[DB] Falha ao consultar artefatos na standard_layer_control.")
    return rows

def discard_standard_artifacts(
    database_client: Engine,
    cloud_client: Union[Minio, BaseClient],
    bucket: str,
    raw_ids: List[int],
    *,
    mark_erased: bool = False,
) -> None:
    if not raw_ids:
        return

    artifacts = get_standard_artifacts_by_raw_ids(database_client, raw_ids)

    for item in artifacts:
        prefix = f"{item['path_in_bucket']}/{item['object_name']}/"
        print(f"[STANDARD] Removendo artefatos (fk_raw={item['fk_raw']}): {prefix}")
        delete_from_cloud(cloud_client, bucket, prefix)

    delete_invalid_records_from_standard_control(
        database_client, raw_ids, partially=not mark_erased
    )

def handle_invalid_records(
    source_id: int,
    database_client: Engine,
    cloud_client: Union[Minio, BaseClient],
    bucket: str,
) -> None:
    non_current = get_non_current_records(database_client, source_id)
    partially_standardized = get_partially_standardized_records(database_client, source_id)

    discard_standard_artifacts(
        database_client, cloud_client, bucket,
        [r["id"] for r in non_current],
        mark_erased=True,
    )

    discard_standard_artifacts(
        database_client, cloud_client, bucket,
        [r["id"] for r in partially_standardized],
        mark_erased=False,
    )

def handle_register_and_store_directory(
    *,
    raw_control_id: int,                         
    object_name: str,                        
    prefix: str,                             
    bucket: str,
    local_dir: str,                          
    cloud_client: Union[Minio, BaseClient],
    database_client: Engine,
    processed_at: Optional[datetime] = None, 
) -> None:
    if not os.path.isdir(local_dir):
        raise ValueError(f"'{local_dir}' não é um diretório válido.")

    print(f"[UPLOAD] {local_dir} → s3://{bucket}/{prefix}/{object_name}")

    upload_ok, created_id = upload_directory_to_cloud(
        client=cloud_client,
        bucket_name=bucket,
        local_directory=local_dir,
        folder_destination=prefix,
    )

    if not upload_ok:
        raise RuntimeError(f"Upload do diretório Parquet falhou: s3://{bucket}/{prefix}")

    prefix = prefix.removesuffix(f"/{object_name}")

    if register_standard_control(database_client, raw_control_id, prefix, object_name, processed_at):
        print(f"[OK] Registro na standard_control criado com sucesso.")
    else:
        raise RuntimeError(f"Upload ok, mas falhou ao registrar na standard_layer_control (raw id={raw_control_id}).")

def get_target_raw_files(
    database_client: Engine,
    source_id: int,
) -> List[Row]:
    sql = """
        SELECT id, path_in_bucket, object_name, version
        FROM data_lake_control.raw_layer_control 
        WHERE is_current = :is_current
          AND is_base IS :is_base
          AND is_standard_processed IS :is_standard_processed
          AND fk_source = :fk_source
    """
    ok, rows = fetch_all(
        database_client,
        sql,
        {
            "is_current": True,
            "is_base": True,
            "is_standard_processed": False,
            "fk_source": source_id
        }
    )
    return rows if ok else []


def get_raw_files_by_ids(
    database_client: Engine,
    file_ids: List[int],
) -> List[Row]:
    if not file_ids:
        return []

    sql = """
        SELECT id, path_in_bucket, object_name, version
        FROM data_lake_control.raw_layer_control
        WHERE id = ANY(:file_ids)
    """
    ok, rows = fetch_all(
        database_client,
        sql,
        {"file_ids": [int(x) for x in file_ids]}
    )
    return rows if ok else []