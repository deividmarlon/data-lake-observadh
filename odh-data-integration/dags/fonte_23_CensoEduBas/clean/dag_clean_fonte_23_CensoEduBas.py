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
from utils.database_utils.ch import dispose_clickhouse_client
from utils.spark_config_utils import get_clean_layer_conf
from utils.core_utils.common import get_layer_clients
from utils.core_utils.core_clean import handle_invalid_records, get_target_standart_parquet_files
from utils.core_utils.core_report import evaluate_chunked_spark_layer_run

DEFAULT_ARGS = {
    'owner': 'airflow',
    'start_date': datetime(2024, 1, 1),
    'retries': 0,
}

ID_SOURCE_INDEX = 24
DAG_ID          = "fonte_23_CensoEduBas_dag_03_clean"
SHARED_DIR      = "/opt/shared"

N_PARALLEL_TASKS = 1

CLOUD_URL             = os.getenv('MINIO_URL')
CLOUD_ACCESS_KEY      = os.getenv('MINIO_ACCESS_KEY')
CLOUD_SECRET_KEY      = os.getenv('MINIO_SECRET_KEY')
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

DB_BASE_HOST     = os.getenv('CLICKHOUSE_HOST')
DB_BASE_PORT     = os.getenv('CLICKHOUSE_HTTP_PORT')
DB_BASE_USER     = os.getenv('CLICKHOUSE_USER')
DB_BASE_PASSWORD = os.getenv('CLICKHOUSE_PASSWORD')
DB_BASE_NAME     = os.getenv('CLICKHOUSE_DB')

CHUNKS_TASK_ID = "listar_arquivos_e_gerar_chunks"


def _get_clean_conf() -> dict:
    return get_clean_layer_conf(
        cloud_configs={
            "url":        CLOUD_URL,
            "access_key": CLOUD_ACCESS_KEY,
            "secret_key": CLOUD_SECRET_KEY,
            "secure":     False,
        },
        base_db_configs={
            "db":       DB_BASE_NAME,
            "host":     DB_BASE_HOST,
            "port":     DB_BASE_PORT,
            "user":     DB_BASE_USER,
            "password": DB_BASE_PASSWORD,
        }
    )


def _dispose_clean_clients(cloud_client, database_client, clickhouse_client) -> None:
    if clickhouse_client is not None:
        dispose_clickhouse_client(clickhouse_client)
    if database_client is not None:
        dispose_engine(database_client)
    if cloud_client is not None:
        dispose_cloud_client(cloud_client)


@task(task_id="print_auto_spark_conf")
def print_auto_spark_conf_task() -> None:
    print("\n[INFO] Spark configs geradas pelo autotune (clean):")
    for k, v in _get_clean_conf().items():
        print(f"  {k} = {v}")


@task(task_id="handle_invalid_records")
def handle_invalid_records_task(
    cloud_configs: dict,
    db_configs: dict,
    id_source_index: int,
) -> None:
    cloud_client, database_client, clickhouse_client = get_layer_clients(
        "clean", cloud_configs, db_configs
    )
    try:
        handle_invalid_records(
            source_id=id_source_index,
            db_bases_client=clickhouse_client,
            db_control_client=database_client,
            is_partitioned=True,
        )
        print(f"[INFO] handle_invalid_records concluído para source_id={id_source_index}")
    finally:
        _dispose_clean_clients(cloud_client, database_client, clickhouse_client)


@task(task_id=CHUNKS_TASK_ID)
def listar_arquivos_e_gerar_chunks(
    cloud_configs: dict,
    db_configs: dict,
    id_source_index: int,
    n_tasks: int,
) -> List[Dict]:
    dag_run = get_current_context().get("dag_run")
    conf = (dag_run.conf if dag_run else None) or {}
    if conf.get("just_clean_invalids") is True:
        print(
            "[INFO] just_clean_invalids=true (Clean pré do pipeline): só limpeza, nenhuma carga. "
            "Os Parquets pendentes serão carregados pela Clean pós."
        )
        return []
    if not cloud_configs.get("bucket_src"):
        raise ValueError(
            "MINIO_BUCKET_STANDARD está vazia no ambiente do Airflow: confira o .env "
            "e recrie os containers (docker compose up -d)."
        )

    cloud_client, database_client, clickhouse_client = get_layer_clients(
        "clean", cloud_configs, db_configs
    )
    try:
        target_files = get_target_standart_parquet_files(database_client, id_source_index)
    finally:
        _dispose_clean_clients(cloud_client, database_client, clickhouse_client)

    if not target_files:
        print("[INFO] Nenhum arquivo pendente encontrado.")
        return []

    all_ids = sorted(f["standard_id"] for f in target_files)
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
            "shared_dir":   f"{SHARED_DIR}/source_id_{id_source_index}_clean_chunk_{chunk['chunk_idx']}",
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
            "bucket_src":  cloud_configs["bucket_src"],
            "secure":      False,
        }, separators=(',', ':')),
        "--db-config", dumps({
            "conn_str":    db_configs["conn_str"],
            "ch_host":     db_configs["ch_host"],
            "ch_port":     db_configs["ch_port"],
            "ch_user":     db_configs["ch_user"],
            "ch_password": db_configs["ch_password"],
            "ch_db":       db_configs["ch_db"],
        }, separators=(',', ':')),
    ]


@task(task_id="avaliar_resultado", trigger_rule=TriggerRule.ALL_DONE)
def avaliar_resultado():
    return evaluate_chunked_spark_layer_run(
        chunks_task_id=CHUNKS_TASK_ID, layer="clean", **get_current_context()
    )


@dag(
    dag_id=DAG_ID,
    default_args=DEFAULT_ARGS,
    schedule_interval=None,
    catchup=False,
    max_active_runs=1,
    tags=["data lake control", "spark", "tuning", "clickhouse", "paralelo"],
)
def dag_clean_paralela():
    auto_conf = _get_clean_conf()

    MAX_ACTIVE_SPARK_TASKS = (
        int(auto_conf.get("spark.executor.instances", 1)) *
        int(auto_conf.get("spark.executor.cores", 1))
    )
    print(f"[INFO] MAX_ACTIVE_SPARK_TASKS calculado pelo autotune: {MAX_ACTIVE_SPARK_TASKS}")

    cloud_configs = {
        "url":         CLOUD_URL,
        "access_key":  CLOUD_ACCESS_KEY,
        "secret_key":  CLOUD_SECRET_KEY,
        "client_type": "minio",
        "secure":      False,
        "bucket_src":  CLOUD_BUCKET_STANDARD,
    }
    db_configs = {
        "conn_str":    DB_CONTROL_CONN_STR,
        "ch_host":     DB_BASE_HOST,
        "ch_port":     DB_BASE_PORT,
        "ch_user":     DB_BASE_USER,
        "ch_password": DB_BASE_PASSWORD,
        "ch_db":       DB_BASE_NAME,
    }

    print_conf = print_auto_spark_conf_task()

    invalid_task = handle_invalid_records_task(
        cloud_configs=cloud_configs,
        db_configs=db_configs,
        id_source_index=ID_SOURCE_INDEX,
    )

    chunks = listar_arquivos_e_gerar_chunks(
        cloud_configs=cloud_configs,
        db_configs=db_configs,
        id_source_index=ID_SOURCE_INDEX,
        n_tasks=N_PARALLEL_TASKS,
    )

    spark_args_list = build_spark_args.partial(
        id_source_index=ID_SOURCE_INDEX,
        cloud_configs=cloud_configs,
        db_configs=db_configs,
    ).expand(chunk=chunks)

    spark_tasks = SparkSubmitOperator.partial(
        task_id="run_clean_chunk",
        application="/opt/airflow/dags/fonte_23_CensoEduBas/clean/script_clean_fonte_23_CensoEduBas.py",
        conn_id="my_spark_conn",
        conf={
            **auto_conf,
            "spark.cores.max":      "1",
            "spark.executor.cores": "1",
        },
        max_active_tis_per_dag=MAX_ACTIVE_SPARK_TASKS,
    ).expand(application_args=spark_args_list)

    resultado = avaliar_resultado()

    print_conf >> invalid_task >> chunks >> spark_args_list >> spark_tasks >> resultado


dag = dag_clean_paralela()
