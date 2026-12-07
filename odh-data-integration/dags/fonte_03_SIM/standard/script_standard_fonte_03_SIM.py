import sys
sys.path.insert(0, '/opt/airflow/dags')

import os
import gc
import re
import csv
import json
import time
import shutil
import argparse
import unicodedata
from typing import List

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import StructType, StructField, StringType

from utils.cloud_utils import download_file, dispose_cloud_client

from utils.database_utils.alch import dispose_engine

from utils.core_utils.common import get_layer_clients, apply_default_sanitize_header, apply_default_sanitize_file_path

from utils.core_utils.core_report import LayerRunReport, write_report

from utils.core_utils.core_standard import get_raw_files_by_ids, handle_register_and_store_directory, update_is_standard_processed_at_raw, discard_standard_artifacts

from dbctodbf import DBCDecompress
from dbfread import DBF, FieldParser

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

class AllTextFieldParser(FieldParser):
    def _to_str(self, data):
        if data is None:
            return ""
        if isinstance(data, bytes):
            return data.decode("latin1", errors="strict")
        return str(data)

    def parseC(self, field, data):
        return self._to_str(data)

    def parseN(self, field, data):
        return self._to_str(data)

    def parseF(self, field, data):
        return self._to_str(data)

    def parseD(self, field, data):
        return self._to_str(data)

    def parseL(self, field, data):
        return self._to_str(data)

    def parseI(self, field, data):
        return self._to_str(data)

    def parseM(self, field, data):
        return self._to_str(data)

def dbc_to_spark_df(
    dbc_path: str,
    spark_session: SparkSession,
    shared_tmp_dir: str = "/opt/shared",
    dbc_encoding: str = "latin1"
):
    print("Iniciando descompressão do arquivo DBC...")
    with open(dbc_path, "rb") as f:
        raw_data = f.read()

    dbf_bytes = DBCDecompress().decompress(raw_data)
    del raw_data
    print("Descompressão concluída. Memória do arquivo bruto liberada.")

    dbf_tmp_path = os.path.join(shared_tmp_dir, "data.dbf")
    csv_tmp_path = os.path.join(shared_tmp_dir, "data.csv")

    print(f"Escrevendo arquivo DBF temporário em: {dbf_tmp_path}")
    with open(dbf_tmp_path, "wb") as tmp:
        tmp.write(dbf_bytes)
    del dbf_bytes
    print("Arquivo DBF escrito. Memória dos bytes descomprimidos liberada.")

    table = DBF(
        dbf_tmp_path,
        encoding=dbc_encoding,
        load=False,
        ignore_missing_memofile=True,
        parserclass=AllTextFieldParser
    )

    field_names: List[str] = list(table.field_names)

    print(f"Iniciando streaming de DBF para CSV em: {csv_tmp_path}")
    with open(csv_tmp_path, "w", newline="", encoding="utf-8") as csv_file:
        writer = csv.writer(
            csv_file,
            quoting=csv.QUOTE_ALL,
            lineterminator="\n",
            escapechar="\\"
        )
        writer.writerow(field_names)

        for record in table:
            row = [record.get(col, None) if record.get(col, None) not in ("", None) else None for col in field_names]
            writer.writerow(row)
    print("Streaming para CSV concluído.")

    spark_schema = StructType([
        StructField(col, StringType(), True) for col in field_names
    ])

    print("Iniciando leitura do CSV com Spark (tudo como string)...")
    spark_df = spark_session.read.csv(
        csv_tmp_path,
        header=True,
        schema=spark_schema,
        inferSchema=False,
        multiLine=False,
        escape="\\",
        quote='"',
        encoding="utf-8"
    )
    print("DataFrame Spark criado com sucesso (todas as colunas são string).")

    return spark_df

def apply_source_treatments(df, source_file_name):

    df = df.withColumn("nome_arquivo_origem", F.lit(source_file_name))

    base_name, _ = os.path.splitext(os.path.basename(source_file_name).upper())
    ano = base_name[-4:]
    estado = base_name[-6:-4]

    df = df.withColumn("estado", F.lit(estado)) \
           .withColumn("ano", F.lit(ano))

    return df

def process_file(spark, cloud_client, bucket_src, prefix, object_name, object_version, bucket_dst, database_client, raw_control_id, shared_dir): 
    prefix = f"{prefix}/{object_name}"
    print(f"\nProcessando arquivo: {prefix}")
    
    downloaded_file_path = download_file(cloud_client, bucket_src, prefix, shared_tmp_dir=shared_dir) 
    df = dbc_to_spark_df(downloaded_file_path, spark, shared_tmp_dir = shared_dir) 

    count = df.count()

    if count == 0:
        print(f"[INFO] DataFrame vazio. Ignorando...")
        return

    df = apply_source_treatments(df, prefix)
    
    df = apply_default_sanitize_header(df)

    df.show(10, truncate=False)  

    new_prefix = apply_default_sanitize_file_path(prefix)
    new_object_name = apply_default_sanitize_file_path(object_name)

    temp_parquet_dirname = f"{os.path.basename(new_prefix).replace('.dbc', '')}"
    local_parquet_dir = os.path.join(shared_dir, temp_parquet_dirname) 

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
    del downloaded_file_path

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
