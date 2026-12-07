import sys
sys.path.insert(0, '/opt/airflow/dags')

import os
import re
import gc
import time
import json
import shutil
import argparse
import unicodedata

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import StringType

from utils.cloud_utils import dispose_cloud_client
from utils.database_utils.alch import dispose_engine
from utils.core_utils.common import get_layer_clients, apply_default_treatments, apply_default_sanitize_header
from utils.core_utils.core_report import LayerRunReport, write_report

from utils.database_utils.ch import (
    optimize_table,
    get_insert_partition_func,
    dispose_clickhouse_client,
    wait_for_clickhouse_health,
    ensure_clickhouse_table_exists
)

from utils.core_utils.core_clean import (
    handle_register,
    read_parquet_from_standard,
    get_standard_parquets_by_ids,
    delete_invalid_records_from_clean_base,
    delete_invalid_records_from_clean_control
)

BASE_TABLE_NAME = "base_fonte_23_censoedubas"
DB_NAME         = "odh"


def parse_args():
    parser = argparse.ArgumentParser()
    parser.add_argument("--dag-config",   dest="dag_config",   required=True)
    parser.add_argument("--cloud-config", dest="cloud_config", required=True)
    parser.add_argument("--db-config",    dest="db_config",    required=True)
    return parser.parse_args()

def clear_shared_tmp_dir(shared_tmp_dir="/opt/shared"):
    try:
        for filename in os.listdir(shared_tmp_dir):
            file_path = os.path.join(shared_tmp_dir, filename)
            if os.path.isfile(file_path) or os.path.islink(file_path):
                os.remove(file_path)
                print(f"[INFO] Arquivo removido: {file_path}")
            elif os.path.isdir(file_path):
                shutil.rmtree(file_path)
                print(f"[INFO] Diretório removido: {file_path}")
    except Exception as e:
        print(f"[WARN] Falha ao limpar arquivos temporários: {e}")

def get_retry_configs():
    return [
        {"attempt": 0, "batch_size": 50000, "target_partitions": 1},
        {"attempt": 1, "batch_size": 20000, "target_partitions": 1},
        {"attempt": 2, "batch_size": 2000,  "target_partitions": 1},
        {"attempt": 3, "batch_size": 10,    "target_partitions": 1},
    ]

def apply_attempt_config(df, attempt, configs):
    cfg = next((c for c in configs if c["attempt"] == attempt), configs[-1])
    target     = cfg.get("target_partitions")
    batch_size = cfg.get("batch_size")

    if target is not None:
        current = df.rdd.getNumPartitions()
        if target > current:
            df = df.repartition(target)
        elif target < current:
            df = df.coalesce(target)

    partitions = df.rdd.getNumPartitions()
    return df, partitions, batch_size

def apply_source_treatments(df, standard_id, remote_path):

    obj_basename = os.path.splitext(os.path.basename(remote_path))[0]

    df = (
        df.withColumn("standard_id", F.lit(standard_id).cast("long"))
            .withColumn("arquivo_origem", F.lit(obj_basename))
            .withColumn("formclass", F.col("arquivo_origem"))
            .withColumn(
                "ano_arquivo",
                F.regexp_extract(F.lit(obj_basename), r"((?:19|20)\d{2})", 1)
            )
    )

    return df

def process_file(
    standard_id,
    cloud_client,
    bucket,
    remote_path,
    database_control_client,
    spark,
    shared_dir,
    clickhouse_client,
    attempt
):
    t_total = time.time()
    full_table_name = f"{DB_NAME}.{BASE_TABLE_NAME}"

    print(f"\nArquivo: {remote_path}")
    print(f"Tabela destino: {full_table_name}")

    delete_invalid_records_from_clean_base(
        clickhouse_client=clickhouse_client,
        invalid_ids=[standard_id],
        base_table_name=full_table_name,
        is_partitioned=True
    )
    delete_invalid_records_from_clean_control(database_control_client, [standard_id])

    t0 = time.time()
    df_spark, used_path = read_parquet_from_standard(
        spark, cloud_client, bucket, remote_path, shared_dir
    )
    print(f"[TIMER] leitura: {time.time()-t0:.1f}s | path: {used_path}")

    t0 = time.time()
    count = df_spark.count()
    print(f"[TIMER] count(): {time.time()-t0:.1f}s | linhas: {count}")

    if count == 0:
        handle_register(
            standard_control_id=standard_id,
            base_table_name=full_table_name,
            database_client=database_control_client
        )
        print(f"[INFO] DataFrame vazio. Registrado e finalizado.")
        return 0

    t0 = time.time()

    df_spark = apply_source_treatments(df_spark, standard_id, remote_path)

    df_spark = apply_default_treatments(df_spark)
    
    df_clean = apply_default_sanitize_header(df_spark)

    print(f"[TIMER] transformacoes (lazy): {time.time()-t0:.3f}s")

    print(f"Quantidade de linhas: {count}")
    print(f"Quantidade de colunas originais: {len(df_clean.columns)}")

    print("[INFO] Empacotando colunas dinâmicas em JSON...")
    t0 = time.time()
    colunas_base = ["standard_id"]
    colunas_dinamicas = [c for c in df_clean.columns if c not in colunas_base]

    df_out = df_clean.withColumn(
        "dados", 
        F.to_json(F.struct([F.col(c) for c in colunas_dinamicas]))
    ).select(*colunas_base, "dados")
    print(f"[TIMER] Empacotamento JSON: {time.time()-t0:.1f}s")

    configs = get_retry_configs()
    df_out, partitions, batch_size = apply_attempt_config(df_out, attempt, configs)
    print(f"[INFO] Tentativa {attempt+1} | Partições: {partitions} | BatchSize: {batch_size}")

    t0 = time.time()
    
    insert_func = get_insert_partition_func(
        table_name=BASE_TABLE_NAME,
        batch_size=batch_size,
        column_names=["standard_id", "dados"]
    )

    df_out.rdd.foreachPartition(insert_func)
    print(f"[TIMER] escrita clickhouse-connect: {time.time()-t0:.1f}s")

    handle_register(
        standard_control_id=standard_id,
        base_table_name=full_table_name,
        database_client=database_control_client
    )

    print(f"[TIMER] TOTAL arquivo: {time.time()-t_total:.1f}s")

    del df_spark, df_clean, df_out
    return count

def main(dag_configs, cloud_configs, db_configs):
    report                  = None
    cloud_client            = None
    database_control_client = None
    clickhouse_client       = None
    spark                   = None
    shared_dir              = None

    try:
        spark = (
            SparkSession.builder
                .config("spark.executorEnv.PYTHONPATH", "/opt/airflow/dags")
                .getOrCreate()
        )
        spark.sparkContext.setLogLevel("ERROR")

        shared_dir   = dag_configs.get("shared_dir")
        file_ids     = [int(i) for i in dag_configs.get("file_ids", [])]
        chunk_idx    = dag_configs.get("chunk_idx", 0)
        global_start = dag_configs.get("global_start", 0)
        global_end   = dag_configs.get("global_end", "?")
        total        = dag_configs.get("total", "?")

        bucket = cloud_configs.get("bucket_src") or os.getenv("MINIO_BUCKET_STANDARD")
        if not bucket:
            raise RuntimeError(
                "Bucket da Standard não definido: MINIO_BUCKET_STANDARD está vazia "
                "no ambiente do Airflow (confira o .env e recrie os containers)."
            )

        cloud_client, database_control_client, clickhouse_client = get_layer_clients("clean", cloud_configs, db_configs)

        target_parquets = sorted(
            get_standard_parquets_by_ids(database_control_client, file_ids),
            key=lambda f: f["standard_id"],
        )

        print(
            f"\n[CHUNK {chunk_idx}] arquivos {global_start + 1} a {global_end} "
            f"de {total} | {len(target_parquets)} arquivo(s) neste chunk"
        )

        print(f"Garantindo existência da tabela ClickHouse: {DB_NAME}.{BASE_TABLE_NAME}")
        table_columns = {
            "standard_id": "Int64",
            "dados": "JSON"
        }

        ensure_clickhouse_table_exists(
            client=clickhouse_client,
            db_name=DB_NAME,
            table_name=BASE_TABLE_NAME,
            engine="MergeTree",
            columns=table_columns
        )

        total_rows_processed = 0
        report = LayerRunReport("clean", total=len(file_ids))

        found_ids = {int(f["standard_id"]) for f in target_parquets}
        for sid in file_ids:
            if sid not in found_ids:
                report.add_failure(f"standard_id {sid}", "não encontrado na standard_layer_control")

        for local_idx, file_item in enumerate(target_parquets, start=1):
            attempts = 0
            sucesso  = False
            ultimo_erro = None

            object_name = file_item["object_name"]
            path_in_bucket = file_item["path_in_bucket"]

            file = f"{path_in_bucket}/{object_name}"
            global_idx = global_start + local_idx

            while attempts < 3 and not sucesso:
                try:
                    wait_for_clickhouse_health(clickhouse_client, 0, 0.80)

                    print(
                        f"\n[FILE {global_idx}/{total}][CHUNK {chunk_idx} | {local_idx}/{len(target_parquets)}]"
                        f" Tentativa {attempts + 1}/3 — {file}"
                    )

                    count_lines = process_file(
                        file_item["standard_id"],
                        cloud_client,
                        bucket,
                        file,
                        database_control_client,
                        spark,
                        shared_dir,
                        clickhouse_client,
                        attempts
                    )

                    report.add_success()
                    total_rows_processed  += count_lines

                    print(f"Arquivo processado com sucesso: {file}")
                    print(f"[CHUNK {chunk_idx}] processados: {report.processed}/{report.total} | Linhas: {total_rows_processed}")

                    if report.processed % 3 == 0:
                        optimize_table(
                            clickhouse_client, DB_NAME, BASE_TABLE_NAME,
                            reason=f"periódico #{report.processed}"
                        )

                    sucesso = True

                except Exception as e:
                    print(f"[ERRO][FILE {global_idx}/{total}] Tentativa {attempts+1} falhou para {file}: {e}")
                    attempts += 1
                    ultimo_erro = e

                    if attempts < 3:
                        if cloud_client:
                            dispose_cloud_client(cloud_client)
                        if database_control_client:
                            dispose_engine(database_control_client)
                        if clickhouse_client:
                            dispose_clickhouse_client(clickhouse_client)
                        espera = 60 * attempts
                        print(f"Aguardando {espera}s antes da nova tentativa...")
                        time.sleep(espera)

                        print("Reconectando...")
                        cloud_client, database_control_client, clickhouse_client = get_layer_clients(
                            "clean", cloud_configs, db_configs
                        )
                        optimize_table(
                            clickhouse_client, DB_NAME, BASE_TABLE_NAME,
                            reason=f"pré-retry tentativa {attempts+1}"
                        )
                    else:
                        print(f"Arquivo ignorado após 3 falhas: {file}")
                        report.add_failure(file, ultimo_erro)

                finally:
                    gc.collect()
                    if shared_dir and os.path.isdir(shared_dir):
                        clear_shared_tmp_dir(shared_dir)

        write_report(dag_configs["dag_id"], dag_configs["run_id"], report, part=chunk_idx)
        sys.exit(0)

    except Exception as e:
        print(f"Erro durante a execução do PySpark: {e}")
        sys.exit(1)

    finally:
        if report is not None:
            print(f"\nExecução finalizada. Arquivos com erro: {len(report.failures)}")
            for f in report.failures:
                print(f"  {f['file']} -> {f['error']}")

        if shared_dir and os.path.exists(shared_dir):
            try:
                shutil.rmtree(shared_dir)
            except Exception as e:
                print(f"Erro ao remover shared_dir: {e}")

        print("Liberando conexões...")
        if database_control_client:
            dispose_engine(database_control_client)
        if cloud_client:
            dispose_cloud_client(cloud_client)
        if clickhouse_client:
            dispose_clickhouse_client(clickhouse_client)
        if spark:
            print("Parando SparkSession...")
            spark.stop()
            print("SparkSession parada.")


if __name__ == "__main__":
    args = parse_args()

    if args.dag_config and args.cloud_config and args.db_config:
        dag_config    = json.loads(args.dag_config)
        cloud_configs = json.loads(args.cloud_config)
        db_configs    = json.loads(args.db_config)
        main(dag_config, cloud_configs, db_configs)
    else:
        print("INIT ERRO - parâmetros obrigatórios não informados")
        sys.exit(1)