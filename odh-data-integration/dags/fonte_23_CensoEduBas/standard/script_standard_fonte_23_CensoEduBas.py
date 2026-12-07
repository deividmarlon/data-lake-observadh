import sys
sys.path.insert(0, '/opt/airflow/dags')

import os
import gc
import re
import csv
import codecs
import json
import time
import shutil
import argparse
import unicodedata
from typing import List

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from utils.cloud_utils import download_file, dispose_cloud_client

from utils.database_utils.alch import dispose_engine

from utils.core_utils.common import get_layer_clients, apply_default_sanitize_header, apply_default_sanitize_file_path

from utils.core_utils.core_report import LayerRunReport, write_report

from utils.core_utils.core_standard import get_raw_files_by_ids, handle_register_and_store_directory, update_is_standard_processed_at_raw, discard_standard_artifacts

from utils.compressed_file_utils.compressed import (
    extract_all_from_compressed_archive,
    is_valid_compressed_archive,
)

MAX_TENTATIVAS = 3

def parse_args():
    p = argparse.ArgumentParser()
    p.add_argument("--dag-config", type=str, required=False, default=None)     
    p.add_argument("--cloud-config", type=str, required=False, default=None)
    p.add_argument("--db-config", type=str, required=False, default=None)
    return p.parse_args()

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

def detectar_delimitador(path: str, encoding: str, amostra: int = 64 * 1024) -> str:
    with open(path, "r", encoding=encoding, errors="ignore") as f:
        sample = f.read(amostra)
    try:
        return csv.Sniffer().sniff(sample, delimiters=[",", ";", "|", "\t"]).delimiter
    except Exception:
        header = sample.splitlines()[0] if sample else ""
        counts = {d: header.count(d) for d in [";", ",", "|", "\t"]}
        chosen = max(counts, key=counts.get)
        return chosen if counts[chosen] > 0 else ","


def detectar_encoding(path: str, amostra: int = 1024 * 1024) -> str:
    with open(path, "rb") as f:
        sample = f.read(amostra)
    try:
        codecs.getincrementaldecoder("utf-8")().decode(sample, final=False)
        return "UTF-8"
    except UnicodeDecodeError:
        return "ISO-8859-1"


def nomes_unicos(csv_files: List[str], base_dir: str) -> List[tuple]:
    rels = [os.path.relpath(p, base_dir).replace(os.sep, "/") for p in csv_files]
    basenames = [r.rsplit("/", 1)[-1] for r in rels]
    out = []
    for path, rel, name in zip(csv_files, rels, basenames):
        if basenames.count(name) > 1:
            name = rel.replace("/", "_")
        out.append((path, name, rel))
    return out


def csv_to_spark_df(spark: SparkSession, csv_path: str):
    encoding = detectar_encoding(csv_path)
    delim = detectar_delimitador(csv_path, encoding="utf-8" if encoding == "UTF-8" else "latin1")
    print(f"[INFO] Encoding: {encoding} | Delimitador: {delim!r}")

    return (spark.read
        .option("header", "true")
        .option("inferSchema", "false")
        .option("encoding", encoding)
        .option("delimiter", delim)
        .option("quote", '"')
        .option("escape", '"')
        .option("multiLine", "false")
        .csv(csv_path)
    )


def apply_source_treatments(df, source_file_name):

    df = df.withColumn("nome_arquivo_origem", F.lit(source_file_name))

    return df


def process_file(spark, cloud_client, bucket_src, prefix, object_name, object_version, bucket_dst, database_client, raw_control_id, shared_dir):
    remote_path = f"{prefix}/{object_name}"
    print(f"\nProcessando arquivo: {remote_path}")

    downloaded_file_path = download_file(cloud_client, bucket_src, remote_path, shared_tmp_dir=shared_dir)

    is_valid, err = is_valid_compressed_archive(downloaded_file_path)
    if not is_valid:
        raise ValueError(f"Arquivo compactado inválido ({remote_path}): {err}")

    extract_dir = os.path.join(shared_dir, "extraido")
    csv_files = extract_all_from_compressed_archive(
        file_path=downloaded_file_path,
        folder_destination=extract_dir,
        overwrite=True,
        suffixes=[".csv"],
    )
    os.remove(downloaded_file_path)

    if not csv_files:
        raise FileNotFoundError(f"Nenhum CSV encontrado em {remote_path}")

    csv_files = sorted(csv_files)
    print(f"[INFO] {len(csv_files)} CSV(s) no arquivo: {[os.path.relpath(c, extract_dir) for c in csv_files]}")

    for i, (csv_path, csv_name, csv_rel) in enumerate(nomes_unicos(csv_files, extract_dir)):
        print(f"\n[CSV {i + 1}/{len(csv_files)}] {csv_rel} -> {csv_name}")

        local_csv = os.path.join(shared_dir, f"entrada_{i}.csv")
        shutil.move(csv_path, local_csv)

        df = csv_to_spark_df(spark, local_csv)

        if not df.columns or df.limit(1).count() == 0:
            print(f"[INFO] CSV vazio. Ignorando: {csv_name}")
            os.remove(local_csv)
            continue

        df = apply_source_treatments(df, f"{remote_path}/{csv_rel}")
        df = apply_default_sanitize_header(df)

        df.show(5, truncate=30)

        new_object_name = apply_default_sanitize_file_path(csv_name)
        new_prefix = apply_default_sanitize_file_path(f"{remote_path}/{csv_name}")

        local_parquet_dir = os.path.join(shared_dir, f"parquet_{i}")
        print(f"Salvando dataset Parquet em paralelo em: {local_parquet_dir}")
        df.write.mode("overwrite").parquet(local_parquet_dir)

        handle_register_and_store_directory(
            raw_control_id = raw_control_id,
            object_name = new_object_name,
            prefix = new_prefix,
            bucket = bucket_dst,
            local_dir = local_parquet_dir,
            cloud_client = cloud_client,
            database_client = database_client
        )

        del df
        shutil.rmtree(local_parquet_dir, ignore_errors=True)
        os.remove(local_csv)
        gc.collect()

def main(dag_configs, cloud_configs, db_configs): 
    spark = (SparkSession.builder
        .config("spark.executorEnv.PYTHONPATH", "/opt/airflow/dags")
        .getOrCreate()
    )

    spark.sparkContext.setLogLevel("ERROR")
    
    shared_dir      = dag_configs["shared_dir"]
    file_ids        = dag_configs.get("file_ids", [])
    chunk_idx       = dag_configs.get("chunk_idx", 0)
    global_start    = dag_configs.get("global_start", 0)
    global_end      = dag_configs.get("global_end", "?")
    total           = dag_configs.get("total", "?")
    
    bucket_src = os.getenv('MINIO_BUCKET_RAW')
    bucket_dst = os.getenv('MINIO_BUCKET_STANDARD')

    cloud_client, database_client = None, None

    try:
        cloud_client, database_client = get_layer_clients("standard", cloud_configs, db_configs)

        target_files = sorted(get_raw_files_by_ids(database_client, file_ids), key=lambda f: f["id"])

        print(
            f"\n[CHUNK {chunk_idx}] arquivos {global_start + 1} a {global_end} "
            f"de {total} | {len(target_files)} arquivo(s) neste chunk"
        )

        report = LayerRunReport("standard", total=len(target_files))

        for local_idx, file_item in enumerate(target_files, start=1):

            tentativas = 0
            sucesso = False
            ultimo_erro = None
          
            prefix = file_item['path_in_bucket']
            object_name = file_item['object_name']
            object_version = file_item['version']

            file = f"{prefix}/{object_name}"
            global_idx = global_start + local_idx

            raw_control_id = file_item['id']

            while tentativas < MAX_TENTATIVAS and not sucesso:
                try:
                    print(
                        f"\n[FILE {global_idx}/{total}][CHUNK {chunk_idx} | {local_idx}/{report.total}]"
                        f" Tentativa {tentativas + 1}/{MAX_TENTATIVAS} — {file}"
                    )

                    discard_standard_artifacts(database_client, cloud_client, bucket_dst, [raw_control_id])

                    process_file(spark, cloud_client, bucket_src, prefix, object_name, object_version, bucket_dst, database_client, raw_control_id, shared_dir)
                    update_is_standard_processed_at_raw(database_client, raw_control_id)
                    report.add_success()

                    print(f"Arquivo processado com sucesso: {file}")
                    print(f"[CHUNK {chunk_idx}] processados: {report.processed}/{report.total}")

                    sucesso = True

                except Exception as e:
                    tentativas += 1
                    ultimo_erro = e
                    print(f"[ERRO][FILE {global_idx}/{total}] Tentativa {tentativas}/{MAX_TENTATIVAS} falhou para {file}: {e}")

                    if tentativas < MAX_TENTATIVAS:
                        espera = 30 * tentativas
                        print(f"[WAIT] Aguardando {espera}s antes da nova tentativa...")
                        time.sleep(espera)

                        print("[RECONNECT] Reconectando banco e cloud...")
                        dispose_cloud_client(cloud_client)
                        dispose_engine(database_client)
                        cloud_client, database_client = get_layer_clients("standard", cloud_configs, db_configs)

                    else:
                        print(f"[SKIP] Arquivo ignorado após {MAX_TENTATIVAS} falhas: {file}")
                        report.add_failure(file, ultimo_erro)

                finally:
                    gc.collect()
                    clear_shared_tmp_dir(shared_dir) 

        write_report(dag_configs["dag_id"], dag_configs["run_id"], report, part=chunk_idx)

        print(f"[CHUNK {chunk_idx}] Falhas: {len(report.failures)}")
        for f in report.failures:
            print(f"  {f['file']} -> {f['error']}")

    finally:
        if os.path.exists(shared_dir): 
            shutil.rmtree(shared_dir, ignore_errors=True)
        if database_client is not None:
            dispose_engine(database_client)
        if cloud_client is not None:
            dispose_cloud_client(cloud_client)
        
if __name__ == "__main__":
    args = parse_args()
    if not (args.dag_config and args.cloud_config and args.db_config):
        print("INIT ERRO - parâmetros obrigatórios não informados (--dag-config, --cloud-config, --db-config)")
        sys.exit(1)

    dag_config = json.loads(args.dag_config)
    cloud_configs = json.loads(args.cloud_config)
    db_configs = json.loads(args.db_config)

    main(dag_config, cloud_configs, db_configs)
