import os
import gc
import shutil
import logging
import traceback
import clickhouse_connect

from clickhouse_connect.driver.client import Client

from collections import defaultdict
from typing import Sequence, Optional, Dict, Any, Union, List, Tuple, DefaultDict

from sqlalchemy import text
from sqlalchemy.engine import Engine, Row

from minio import Minio
from botocore.client import BaseClient

from datetime import datetime, timezone

from utils.cloud_utils import download_folder

from utils.database_utils.ch import execute_command, wait_mutations_done

from utils.database_utils.alch import execute_query, fetch_all, delete, insert, update

LAYER_ID = 3

def update_is_clean_processed_at_raw(
    engine: Engine,
    standard_control_id: int,
)-> None:
    sql = """
        UPDATE data_lake_control.standard_layer_control 
            SET is_clean_processed = :is_clean_processed
            WHERE id = :standard_control_id;
    """
    rows = update(
        engine,
        sql,
        {"is_clean_processed": True, "standard_control_id": standard_control_id}
    )
    if not rows:
        raise RuntimeError(f"[DB] Falha ao marcar is_clean_processed=True para standard id={standard_control_id}.")

def register_clean_control(
    engine: Engine,
    standard_control_id: int,
    base_table_name: str,
    processed_at: Optional[datetime] = None,
) -> bool:
    try:
        return insert(
            engine,
            "INSERT INTO data_lake_control.clean_layer_control (fk_standard, fk_layer, base_table) "
            "VALUES (:fk_standard, :fk_layer, :base_table)",
            {
                "fk_standard": standard_control_id,
                "fk_layer": LAYER_ID,
                "base_table": base_table_name,
            }
        )
    except Exception as e:
        print(f"[DB] Falha ao atualizar clean_insert_date para id={standard_control_id}: {e}")
        return False

def handle_register(
    *,
    standard_control_id: int,
    base_table_name: str,
    database_client: Engine,
    processed_at: Optional[datetime] = None,
) -> None:

    if register_clean_control(database_client, standard_control_id, base_table_name, processed_at):
        update_is_clean_processed_at_raw(database_client, standard_control_id)
        print(f"[OK] Registrado na clean_layer_control e is_clean_processed=True para standard id={standard_control_id}.")
    else:
        raise RuntimeError(f"Dados carregados, mas falhou ao registrar na clean_layer_control (standard id={standard_control_id}).")

def get_target_standart_parquet_files(
    database_client: Engine,
    source_id: int,
) -> List[Row]:
    sql = """

    SELECT rlc.id as raw_id, slc.id as standard_id, slc.path_in_bucket, slc.object_name, rlc.is_current, slc.is_clean_processed
    FROM data_lake_control.raw_layer_control AS rlc
    INNER JOIN data_lake_control.standard_layer_control AS slc
        ON slc.fk_raw = rlc.id
    WHERE rlc.is_current = :is_current 
        AND rlc.is_standard_processed = :is_standard_processed
        AND slc.is_clean_processed = :is_clean_processed    
        AND fk_source = :fk_source

    """
    ok, rows = fetch_all(
        database_client,
        sql,
        {
            "is_current": True,
            "is_standard_processed": True,
            "is_clean_processed": False,
            "fk_source": source_id
        }
    )
    return rows if ok else []

def get_non_current_records(
    database_client: Engine,
    source_id: int,
) -> List[Row]:
    sql = """
    SELECT rlc.id as raw_id, slc.id as standard_id, clc.base_table
    FROM data_lake_control.raw_layer_control AS rlc
    INNER JOIN data_lake_control.standard_layer_control AS slc
        ON slc.fk_raw = rlc.id
    INNER JOIN data_lake_control.clean_layer_control as clc   
        ON slc.id = clc.fk_standard 
    WHERE rlc.is_current = :is_current
        AND fk_source = :fk_source 
    """
    ok, rows = fetch_all(
        database_client,
        sql,
        {
            "is_current": False,
            "fk_source": source_id
        }
    )
    return rows if ok else []

def get_partially_cleaned_records(
    database_client: Engine,
    source_id: int,
) -> List[Row]:
    sql = """
    SELECT rlc.id AS raw_id,
           slc.id AS standard_id,
           clc.base_table
    FROM data_lake_control.raw_layer_control AS rlc
    INNER JOIN data_lake_control.standard_layer_control AS slc
        ON slc.fk_raw = rlc.id
    INNER JOIN data_lake_control.clean_layer_control AS clc
        ON slc.id = clc.fk_standard
    WHERE slc.is_clean_processed = :is_clean_processed
      AND rlc.fk_source = :fk_source
    """

    ok, rows = fetch_all(
        database_client,
        sql,
        {
            "is_clean_processed": False,
            "fk_source": source_id,
        }
    )

    return rows if ok else []    

def delete_invalid_records_from_clean_control(
    database_client: Engine,
    invalid_ids: List[int],
) -> None:

    if not invalid_ids:
        print("[INFO] Nenhum ID inválido para deletar no clean_layer_control.")
        return

    ids = [int(x) for x in invalid_ids]

    sql = """
        DELETE FROM data_lake_control.clean_layer_control 
        WHERE fk_standard = ANY(:ids)
    """
    delete(database_client, sql, {"ids": ids})
    print(f"[INFO] Removidos {len(ids)} registros do clean_layer_control.")

def delete_invalid_records_from_clean_base(
    clickhouse_client: Client,
    invalid_ids: Sequence[int],
    base_table_name: str,
    chunk_size: int = 1000,
    wait_done: bool = True,
    logger: Optional[logging.Logger] = None,
    is_partitioned: bool = False
) -> None:
    if not invalid_ids:
        (logger.info if logger else print)(
            f"[INFO] Nenhum ID inválido para deletar em {base_table_name}."
        )
        return

    ids = [int(i) for i in invalid_ids]
    db, table = base_table_name.split(".", 1)

    if is_partitioned:
        for sid in ids:
            sql = f"ALTER TABLE {base_table_name} DROP PARTITION {sid}"

            ok, err = execute_command(
                clickhouse_client,
                sql,
                params=None,         
                logger=logger,
            )

            if not ok:
                raise RuntimeError(
                    f"Falha ao limpar partição {sid} em {base_table_name}: {err}"
                )

    else:
        for i in range(0, len(ids), chunk_size):
            chunk = ids[i:i + chunk_size]
            ids_sql = ", ".join(str(x) for x in chunk)

            sql = f"""
                ALTER TABLE {base_table_name}
                DELETE WHERE standard_id IN ({ids_sql})
            """

            ok, err = execute_command(
                clickhouse_client,
                sql,
                params=None,         
                logger=logger,
            )

            if not ok:
                raise RuntimeError(
                    f"Falha ao limpar {base_table_name} "
                    f"(ids {i}–{i + chunk_size - 1}): {err}"
                )

        if wait_done:
            wait_mutations_done(
                clickhouse_client,
                db=db,
                table=table
            )
            
    print(f"[INFO] Removidos {len(ids)} registros/partições de {base_table_name} (ClickHouse).")

def handle_invalid_records(
    source_id: int,
    db_bases_client: Client,
    db_control_client: Engine,
    is_partitioned: bool = False
) -> None:

    non_current = get_non_current_records(db_control_client, source_id)
    partial = get_partially_cleaned_records(db_control_client, source_id)

    invalid_records = (non_current or []) + (partial or [])

    if not invalid_records:
        return

    print(invalid_records)

    def _get(r: Any, key: str):
        return getattr(r, key, None) if hasattr(r, key) else r.get(key)

    seen: set[Tuple[int, str]] = set()
    items: List[Dict[str, Any]] = []

    for r in invalid_records:
        standard_id = _get(r, "standard_id")
        base_table = _get(r, "base_table")

        if standard_id is None or base_table is None:
            continue  

        key = (int(standard_id), str(base_table))
        if key in seen:
            continue

        seen.add(key)
        items.append({"standard_id": int(standard_id), "base_table": str(base_table)})

    if not items:
        return

    ids_by_table: DefaultDict[str, List[int]] = defaultdict(list)
    for item in items:
        ids_by_table[item["base_table"]].append(item["standard_id"])

    try:
        for base_table, ids in ids_by_table.items():
            delete_invalid_records_from_clean_base(
                db_bases_client,
                ids,
                base_table,
                chunk_size=1000,
                is_partitioned=is_partitioned
            )
    except Exception as e:
        print(f"[ERROR] Falha ao limpar base clean (ClickHouse): {e}")
        print("[WARN] Limpeza do clean_layer_control ABORTADA para evitar inconsistência.")
        raise  

    invalid_standard_ids = sorted({item["standard_id"] for item in items})
    delete_invalid_records_from_clean_control(db_control_client, invalid_standard_ids)


def handle_source_schema(database_client: Engine, schema_name: str):
    if not schema_name.replace("_", "").isalnum():
        raise ValueError(f"Nome de schema inválido: {schema_name}")

    query = f'CREATE SCHEMA IF NOT EXISTS "{schema_name}"'

    status, error_message = execute_query(database_client, query)

    if not status:
        raise RuntimeError(f"Erro ao criar schema '{schema_name}': {error_message}")

def read_parquet_from_standard(
    spark,
    cloud_client,
    bucket: str,
    remote_path: str,          
    shared_dir: str = "/opt/shared",
) -> Tuple[str, "DataFrame"]:

    s3a_path = f"s3a://{bucket}/{remote_path}".rstrip("/")
    try:
        df = spark.read.parquet(s3a_path)
        print(f"[OK] Leitura via Hadoop/S3A: {s3a_path}")
        return df, s3a_path
    except Exception as e:
        print(f"[ERRO] Falha ao ler parquet via Hadoop/S3A: {s3a_path}")
        print(f"[DETAIL] {type(e).__name__}: {e}")
        traceback.print_exc()

    print("[FALLBACK] Baixando com SDK para leitura local...")

    try:
        local_dir, downloaded, failures = download_folder(
            client=cloud_client,
            bucket=bucket,
            prefix=remote_path,
            shared_tmp_dir=shared_dir,
            recursive=True,
            overwrite=True,
            include_suffixes=[".parquet"]
        )

        if failures:
            raise RuntimeError(f"Falhas no download: {failures}")

        df = spark.read.parquet(local_dir)
        print(f"[OK] Leitura local após fallback: {local_dir}")
        return df, local_dir 

    except Exception as e2:
        print("[FATAL] Fallback por SDK também falhou.")
        print(f"[DETAIL] {type(e2).__name__}: {e2}")
        traceback.print_exc()
        raise

def get_standard_parquets_by_ids(
    database_client: Engine,
    file_ids: List[int],
) -> List[Row]:
    if not file_ids:
        return []

    sql = """
        SELECT rlc.id as raw_id, slc.id as standard_id, slc.path_in_bucket, slc.object_name,
               rlc.is_current, slc.is_clean_processed
        FROM data_lake_control.raw_layer_control AS rlc
        INNER JOIN data_lake_control.standard_layer_control AS slc
            ON slc.fk_raw = rlc.id
        WHERE slc.id = ANY(:file_ids)
    """
    ok, rows = fetch_all(
        database_client,
        sql,
        {"file_ids": [int(x) for x in file_ids]}
    )
    return rows if ok else []