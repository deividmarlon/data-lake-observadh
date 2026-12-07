import os
import gc
import json
import time
import math
import shutil
from datetime import datetime
from typing import List, Dict

from airflow.decorators import dag, task
from airflow.operators.python import get_current_context
from airflow.utils.trigger_rule import TriggerRule

from utils.http_utils.get import download_file_from_http, http_head_exists, HTTPCheckError
from utils.core_utils.common import get_layer_clients
from utils.core_utils.core_raw import handle_register_and_store_file
from utils.core_utils.core_report import LayerRunReport, evaluate_mapped_layer_run

MAX_ACTIVE_TASKS_PER_DAG = 4
TARGET_TASKS = 96
MIN_CHUNK_SIZE = 1
MAX_CHUNK_SIZE = 1000

DEFAULT_ARGS = {
    'owner': 'airflow',
    'start_date': datetime(2024, 1, 1),
    'retries': 0
}
ID_SOURCE_INDEX = 24
DAG_ID = "fonte_23_CensoEduBas_dag_01_raw"
SHARED_TEMP_DIR = "/opt/shared"

HTTP_BASE_URL_TEMPLATE = "https://download.inep.gov.br/dados_abertos/microdados_censo_escolar_{year}.zip"
HTTP_FIRST_YEAR = 1995

AMOSTRA = {"anos": [2023]}

CLOUD_URL = os.getenv('MINIO_URL')
CLOUD_ACCESS_KEY = os.getenv('MINIO_ACCESS_KEY')
CLOUD_SECRET_KEY = os.getenv('MINIO_SECRET_KEY')
CLOUD_BUCKET = os.getenv('MINIO_BUCKET_RAW')
CLOUD_FOLDER_DESTINATION = 'fonte_23_CensoEduBas'

DB_CONTROL_HOST= os.getenv('DB_CONTROL_HOST')
DB_CONTROL_PORT= os.getenv('DB_CONTROL_PORT')
DB_CONTROL_USER= os.getenv('DB_CONTROL_USER')
DB_CONTROL_PASSWORD= os.getenv('DB_CONTROL_PASSWORD')
DB_CONTROL_NAME= os.getenv('DB_CONTROL_NAME')
DB_CONTROL_CONN_STR = f"postgresql://{DB_CONTROL_USER}:{DB_CONTROL_PASSWORD}@{DB_CONTROL_HOST}:{DB_CONTROL_PORT}/{DB_CONTROL_NAME}"

def should_be_base(file_name: str) -> bool:
    return file_name.lower().endswith(".zip")

def _safe_rmtree(p: str):
    try:
        if p and os.path.exists(p):
            shutil.rmtree(p, ignore_errors=True)
    except Exception:
        pass


def _split_ranges(total: int, chunk_size: int) -> List[Dict[str, int]]:
    if total <= 0:
        return []
    chunk_size = max(1, int(chunk_size))
    out = []
    i = 0
    while i < total:
        j = min(total, i + chunk_size)
        out.append({"start": i, "end": j})
        i = j
    return out

def build_remote_objects(http_configs: dict) -> List[dict]:
    if AMOSTRA:
        years = sorted(int(a) for a in AMOSTRA["anos"])
        print(f"[AMOSTRA] Ativa: verificando só os anos {years}")
    else:
        years = list(range(http_configs["first_year"], datetime.now().year + 1))

    remote_objects = []
    for year in years:
        url = http_configs["base_url_template"].format(year=year)
        if not http_head_exists(url, timeout=30.0, raise_on_error=True):
            print(f"[SKIP] Não publicado (404): {url}")
            continue
        remote_objects.append({
            "url": url,
            "year": year,
            "file_name": url.rsplit("/", 1)[-1],
        })

    print(f"[PLAN] {len(remote_objects)} arquivo(s) para baixar, de {len(years)} ano(s) verificados")
    return remote_objects

@task(task_id="listar_arquivos_http_e_salvar_manifesto")
def listar_arquivos_http_e_salvar_manifesto(http_configs: dict, cloud_configs: dict) -> dict:
    target_files = None
    tentativas = 0
    while target_files is None:
        try:
            target_files = build_remote_objects(http_configs)
        except HTTPCheckError as e:
            tentativas += 1
            print(f"[ERRO] Listagem HTTP falhou (tentativa {tentativas}/3): {e}")
            if tentativas >= 3:
                raise
            espera = 30 * tentativas
            print(f"[WAIT] Aguardando {espera}s...")
            time.sleep(espera)

    run_ts = datetime.now().strftime("%Y%m%dT%H%M%SZ")

    temp_dir = f"{SHARED_TEMP_DIR}/{DAG_ID}"
    os.makedirs(temp_dir, exist_ok=True)

    manifest_path = os.path.join(temp_dir, f"http_manifest_{run_ts}.json")

    with open(manifest_path, "w", encoding="utf-8") as f:
        json.dump(target_files, f, ensure_ascii=False)

    print(f"Total de arquivos encontrados: {len(target_files)}")
    print(f"Manifesto salvo em: {manifest_path}")

    return {
        "manifest_path": manifest_path,
        "total": len(target_files),
        "folder_destination": cloud_configs["folder_destination"],
    }


@task(task_id="gerar_chunks")
def gerar_chunks(
    manifest_info: dict,
    target_tasks: int = TARGET_TASKS,
    min_chunk_size: int = MIN_CHUNK_SIZE,
    max_chunk_size: int = MAX_CHUNK_SIZE,
) -> List[dict]:
    total = int(manifest_info["total"])

    if total <= 0:
        print("[CHUNKS] total=0 -> nenhum chunk gerado")
        return []

    target_tasks = max(1, int(target_tasks))
    min_chunk_size = max(1, int(min_chunk_size))
    max_chunk_size = max(min_chunk_size, int(max_chunk_size))

    chunk_size_effective = math.ceil(total / target_tasks)
    chunk_size_effective = max(min_chunk_size, min(chunk_size_effective, max_chunk_size))

    ranges = _split_ranges(total, chunk_size_effective)

    chunks = []
    for r in ranges:
        chunks.append(
            {
                "start": r["start"],
                "end": r["end"],
                "manifest_path": manifest_info["manifest_path"],
                "folder_destination": manifest_info["folder_destination"],
            }
        )

    print(
        "[CHUNKS] "
        f"total={total} | target_tasks={target_tasks} | "
        f"chunk_size_effective={chunk_size_effective} | n_chunks={len(chunks)}"
    )

    return chunks

@task(
    task_id="processar_chunk_http",
    max_active_tis_per_dag=MAX_ACTIVE_TASKS_PER_DAG,
    retries=0,
)
def processar_chunk_http(
    chunk_info: dict,
    id_source_index: int,
    cloud_configs: dict,
    db_configs: dict,
):
    start = int(chunk_info["start"])
    end = int(chunk_info["end"])
    manifest_path = chunk_info["manifest_path"]

    print(f"[CHUNK] start={start} end={end} manifest={manifest_path}")

    with open(manifest_path, "r", encoding="utf-8") as f:
        all_items: List[dict] = json.load(f)

    subset = all_items[start:end]
    print(f"[CHUNK] arquivos no chunk: {len(subset)}")

    report = LayerRunReport("raw", total=len(subset))

    cloud_client, database_client = get_layer_clients("raw", cloud_configs, db_configs)

    chunk_dir = os.path.join(SHARED_TEMP_DIR, DAG_ID, f"chunk_{start}_{end}")
    if os.path.exists(chunk_dir):
        print(f"[CHUNK] Limpando dir antigo: {chunk_dir}")
        shutil.rmtree(chunk_dir, ignore_errors=True)
    os.makedirs(chunk_dir, exist_ok=True)
    print(f"[CHUNK] Temp dir do chunk: {chunk_dir}")

    try:
        for idx, item in enumerate(subset, start=start):
            url = item["url"]
            object_name = item["file_name"]
            prefix = f"{cloud_configs['folder_destination'].rstrip('/')}/{item['year']}"
            is_base = should_be_base(object_name)

            print(f"[FILE {idx+1}/{len(all_items)}] {url}")
            print(f"object_name={object_name} | prefix={prefix} | is_base={is_base}")

            tentativas = 0
            sucesso = False
            ultimo_erro = None
            file_dir = os.path.join(chunk_dir, str(item["year"]))

            while tentativas < 3 and not sucesso:
                try:
                    ok, local_path = download_file_from_http(url, "disk", file_dir)
                    if not ok or not local_path:
                        raise RuntimeError(f"Download falhou: {url}")

                    handle_register_and_store_file(
                        file_name=object_name,
                        cloud_client=cloud_client,
                        database_client=database_client,
                        source_id=id_source_index,
                        bucket=cloud_configs["bucket"],
                        folder=prefix,
                        file_path=local_path,
                        is_base=is_base,
                    )
                    sucesso = True
                    print(f"[OK] Arquivo processado com sucesso: {url}")

                except Exception as e:
                    tentativas += 1
                    ultimo_erro = e
                    print(f"[ERRO] Tentativa {tentativas} falhou para {url}: {e}")

                    if tentativas < 3:
                        espera = 30 * tentativas
                        print(f"[WAIT] Aguardando {espera}s antes da nova tentativa...")
                        time.sleep(espera)
                        print("[RECONNECT] Reconectando clientes...")
                        cloud_client, database_client = get_layer_clients("raw", cloud_configs, db_configs)
                    else:
                        print(f"[SKIP] Arquivo ignorado após 3 falhas: {url}")
                        report.add_failure(url, ultimo_erro)

                finally:
                    _safe_rmtree(file_dir)
                    gc.collect()

            if sucesso:
                report.add_success()

    finally:
        try:
            if os.path.exists(chunk_dir):
                print(f"[CHUNK] Removendo pasta do chunk: {chunk_dir}")
                shutil.rmtree(chunk_dir, ignore_errors=True)
        except Exception as e:
            print(f"[WARN] Falha ao remover pasta do chunk {chunk_dir}: {e}")

    print(f"[CHUNK] Resumo: {report.processed}/{report.total} processados, {len(report.failures)} falhas")
    return report.to_dict()

@task(task_id="avaliar_resultado", trigger_rule=TriggerRule.ALL_DONE)
def avaliar_resultado():
    return evaluate_mapped_layer_run(
        chunk_task_id="processar_chunk_http", layer="raw", **get_current_context()
    )

@dag(
    dag_id=DAG_ID,
    default_args=DEFAULT_ARGS,
    schedule_interval=None,
    catchup=False,
    max_active_runs=1,
    tags=["data lake control", "distribuída", "chunks", "http"],
)
def dag_raw_chunks():
    http_configs = {
        "base_url_template": HTTP_BASE_URL_TEMPLATE,
        "first_year": HTTP_FIRST_YEAR,
    }

    cloud_configs = {
        "url": CLOUD_URL,
        "client_type": "minio",
        "access_key": CLOUD_ACCESS_KEY,
        "secret_key": CLOUD_SECRET_KEY,
        "bucket": CLOUD_BUCKET,
        "folder_destination": CLOUD_FOLDER_DESTINATION,
        "secure": False,
    }

    db_configs = {"conn_str": DB_CONTROL_CONN_STR}

    manifest_info = listar_arquivos_http_e_salvar_manifesto(
        http_configs=http_configs,
        cloud_configs=cloud_configs,
    )

    chunks = gerar_chunks(
        manifest_info=manifest_info,
        target_tasks=TARGET_TASKS,
        min_chunk_size=MIN_CHUNK_SIZE,
        max_chunk_size=MAX_CHUNK_SIZE,
    )

    chunk_tasks = processar_chunk_http.partial(
        id_source_index=ID_SOURCE_INDEX,
        cloud_configs=cloud_configs,
        db_configs=db_configs,
    ).expand(chunk_info=chunks)

    manifest_info >> chunks >> chunk_tasks >> avaliar_resultado()


dag = dag_raw_chunks()
