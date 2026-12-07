import os
import math
from json import dumps
from datetime import datetime
from typing import List, Dict

from airflow.decorators import dag, task
from airflow.operators.python import get_current_context
from airflow.utils.trigger_rule import TriggerRule
from airflow.providers.apache.spark.operators.spark_submit import SparkSubmitOperator

from utils.cloud_utils import dispose_cloud_client
from utils.database_utils.alch import dispose_engine
from utils.spark_autotune_utils import get_spark_conf_auto_detected
from utils.spark_config_utils import get_jars_conf
from utils.core_utils.common import get_layer_clients
from utils.core_utils.core_standard import get_target_raw_files, handle_invalid_records
from utils.core_utils.core_report import evaluate_chunked_spark_layer_run

DEFAULT_ARGS = {
    'owner': 'airflow',
    'start_date': datetime(2024, 1, 1),
    'retries': 0,
}

ID_SOURCE_INDEX = 24
DAG_ID          = "fonte_23_CensoEduBas_dag_02_standard"
SHARED_TEMP_DIR = "/opt/shared"

N_PARALLEL_TASKS = 32

CLOUD_URL             = os.getenv('MINIO_URL')
CLOUD_ACCESS_KEY      = os.getenv('MINIO_ACCESS_KEY')
CLOUD_SECRET_KEY      = os.getenv('MINIO_SECRET_KEY')
CLOUD_BUCKET_RAW      = os.getenv('MINIO_BUCKET_RAW')
CLOUD_BUCKET_STANDARD = os.getenv('MINIO_BUCKET_STANDARD')

DB_CONTROL_HOST     = os.getenv('DB_CONTROL_HOST')
DB_CONTROL_PORT     = os.getenv('DB_CONTROL_PORT')
DB_CONTROL_USER     = os.getenv('DB_CONTROL_USER')
DB_CONTROL_PASSWORD = os.getenv('DB_CONTROL_PASSWORD')
DB_CONTROL_NAME     = os.getenv('DB_CONTROL_NAME')
DB_CONTROL_CONN_STR = (
    f"postgresql://{DB_CONTROL_USER}:{DB_CONTROL_PASSWORD}"
    f"@{DB_CONTROL_HOST}:{DB_CONTROL_PORT}/{DB_CONTROL_NAME}"
)

CHUNKS_TASK_ID = "listar_arquivos_e_gerar_chunks"


@task(task_id="print_auto_spark_conf")
def print_auto_spark_conf_task() -> None:
    conf = get_spark_conf_auto_detected()
    print("\n[INFO] Spark configs geradas pelo autotune:")
    for k, v in conf.items():
        print(f"  {k} = {v}")


@task(task_id="handle_invalid_records")
def handle_invalid_records_task(
    cloud_configs: dict,
    db_configs: dict,
    id_source_index: int,
) -> None:
    cloud_client, database_client = get_layer_clients("standard", cloud_configs, db_configs)
    try:
        handle_invalid_records(
            id_source_index,
            database_client,
            cloud_client,
            CLOUD_BUCKET_STANDARD,
        )
        print(f"[INFO] handle_invalid_records concluído para source_id={id_source_index}")
    finally:
        dispose_engine(database_client)
        dispose_cloud_client(cloud_client)


@task(task_id=CHUNKS_TASK_ID)
def listar_arquivos_e_gerar_chunks(
    db_configs: dict,
    cloud_configs: dict,
    id_source_index: int,
    n_tasks: int,
) -> List[Dict]:
    cloud_client, database_client = get_layer_clients("standard", cloud_configs, db_configs)
    try:
        target_files = get_target_raw_files(database_client, id_source_index)
    finally:
        dispose_engine(database_client)
        dispose_cloud_client(cloud_client)

    if not target_files:
        print("[INFO] Nenhum arquivo pendente encontrado.")
        return []

    all_ids = [f["id"] for f in sorted(target_files, key=lambda f: f["id"])]
    total = len(all_ids)

    n_tasks = max(1, n_tasks)
    chunk_size = math.ceil(total / n_tasks)

    chunks = []
    for idx, start in enumerate(range(0, total, chunk_size)):
        end = min(total, start + chunk_size)
        chunk_ids = all_ids[start:end]
        chunks.append({
            "chunk_idx":    idx,
            "file_ids":     chunk_ids,
            "global_start": start,
            "global_end":   end,
            "total":        total,
        })
        print(
            f"[CHUNK {idx:>3}] arquivos {start + 1:>5} a {end:>5} "
            f"de {total} ({len(chunk_ids)} arquivo(s)) "
            f"| IDs: {chunk_ids[0]} → {chunk_ids[-1]}"
        )

    print(f"\n[INFO] Total: {total} arquivo(s) divididos em {len(chunks)} chunk(s) (tamanho≈{chunk_size})")
    return chunks


@task(task_id="build_spark_args")
def build_spark_args(
    chunk: Dict,
    id_source_index: int,
    cloud_configs: dict,
    db_configs: dict,
) -> List[str]:
    run_id = get_current_context()["run_id"]
    return [
        "--dag-config", dumps({
            "id_source_index": id_source_index,
            "shared_dir":   f"{SHARED_TEMP_DIR}/source_id_{id_source_index}_chunk_{chunk['chunk_idx']}",
            "file_ids":     chunk["file_ids"],
            "chunk_idx":    chunk["chunk_idx"],
            "global_start": chunk["global_start"],
            "global_end":   chunk["global_end"],
            "total":        chunk["total"],
            "dag_id":       DAG_ID,
            "run_id":       run_id,
        }, separators=(',', ':')),
        "--cloud-config", dumps({
            "url":         cloud_configs["url"],
            "client_type": "minio",
            "access_key":  cloud_configs["access_key"],
            "secret_key":  cloud_configs["secret_key"],
            "secure":      False,
        }, separators=(',', ':')),
        "--db-config", dumps({
            "conn_str": db_configs["conn_str"],
        }, separators=(',', ':')),
    ]


@task(task_id="avaliar_resultado", trigger_rule=TriggerRule.ALL_DONE)
def avaliar_resultado():
    return evaluate_chunked_spark_layer_run(
        chunks_task_id=CHUNKS_TASK_ID, layer="standard", **get_current_context()
    )


@dag(
    dag_id=DAG_ID,
    default_args=DEFAULT_ARGS,
    schedule_interval=None,
    catchup=False,
    max_active_runs=1,
    tags=["data lake control", "spark", "tuning", "paralelo"],
)
def dag_standard_paralela():
    auto_conf = get_spark_conf_auto_detected()

    MAX_ACTIVE_SPARK_TASKS = (
        int(auto_conf.get("spark.executor.instances", 1)) *
        int(auto_conf.get("spark.executor.cores", 1))
    )
    print(f"[INFO] MAX_ACTIVE_SPARK_TASKS calculado pelo autotune: {MAX_ACTIVE_SPARK_TASKS}")

    cloud_configs = {
        "url": CLOUD_URL,
        "access_key": CLOUD_ACCESS_KEY,
        "secret_key": CLOUD_SECRET_KEY,
        "client_type": "minio",
        "secure": False,
    }

    db_configs = {"conn_str": DB_CONTROL_CONN_STR}

    print_conf = print_auto_spark_conf_task()

    invalid_task = handle_invalid_records_task(
        cloud_configs=cloud_configs,
        db_configs=db_configs,
        id_source_index=ID_SOURCE_INDEX,
    )

    chunks = listar_arquivos_e_gerar_chunks(
        db_configs=db_configs,
        cloud_configs=cloud_configs,
        id_source_index=ID_SOURCE_INDEX,
        n_tasks=N_PARALLEL_TASKS,
    )

    spark_args_list = build_spark_args.partial(
        id_source_index=ID_SOURCE_INDEX,
        cloud_configs=cloud_configs,
        db_configs=db_configs,
    ).expand(chunk=chunks)

    spark_tasks = SparkSubmitOperator.partial(
        task_id="run_standard_chunk",
        application="/opt/airflow/dags/fonte_23_CensoEduBas/standard/script_standard_fonte_23_CensoEduBas.py",
        conn_id="my_spark_conn",
        conf={
            **auto_conf,
            **get_jars_conf(["org.postgresql:postgresql:42.5.4"]),
            "spark.cores.max": "1",
            "spark.executor.cores": "1",
        },
        max_active_tis_per_dag=MAX_ACTIVE_SPARK_TASKS,
    ).expand(application_args=spark_args_list)

    resultado = avaliar_resultado()

    print_conf >> invalid_task >> chunks >> spark_args_list >> spark_tasks >> resultado


dag = dag_standard_paralela()
