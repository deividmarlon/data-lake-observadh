import os
import re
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

from utils.ftp_utils import connect_to_ftp, download_file_from_ftp, list_ftp_files, FTPListingError
from utils.core_utils.common import get_layer_clients
from utils.core_utils.core_raw import handle_register_and_store_file
from utils.core_utils.core_report import LayerRunReport, evaluate_mapped_layer_run

MAX_ACTIVE_TASKS_PER_DAG = 16
TARGET_TASKS = 96 
MIN_CHUNK_SIZE = 1    
MAX_CHUNK_SIZE = 1000 

DEFAULT_ARGS = {
    'owner': 'airflow',
    'start_date': datetime(2024, 1, 1),
    'retries': 0
}
ID_SOURCE_INDEX = 1
DAG_ID = "fonte_04_SINAN_dag_01_raw"
SHARED_TEMP_DIR = "/opt/shared" 

FTP_URL = 'ftp.datasus.gov.br'
FTP_DATA_DIR = '/dissemin/publicos/SINAN/'
FTP_DICT_DIR = ''
TARGET_STRING_DATA_FILENAME = ''
TARGET_STRING_DICT_FILENAME = ''

AMOSTRA = {"subpasta": "DADOS/FINAIS", "arquivos": ["VIOLBR23"]}

CLOUD_URL = os.getenv('MINIO_URL')
CLOUD_ACCESS_KEY = os.getenv('MINIO_ACCESS_KEY')
CLOUD_SECRET_KEY = os.getenv('MINIO_SECRET_KEY')
CLOUD_BUCKET = os.getenv('MINIO_BUCKET_RAW')
CLOUD_FOLDER_DESTINATION = 'fonte_04_SINAN'

DB_CONTROL_HOST= os.getenv('DB_CONTROL_HOST')
DB_CONTROL_PORT= os.getenv('DB_CONTROL_PORT')
DB_CONTROL_USER= os.getenv('DB_CONTROL_USER')
DB_CONTROL_PASSWORD= os.getenv('DB_CONTROL_PASSWORD')
DB_CONTROL_NAME= os.getenv('DB_CONTROL_NAME')
DB_CONTROL_CONN_STR = f"postgresql://{DB_CONTROL_USER}:{DB_CONTROL_PASSWORD}@{DB_CONTROL_HOST}:{DB_CONTROL_PORT}/{DB_CONTROL_NAME}"

LOCAL_RECORD_DIR = f'/opt/airflow/logs/{DAG_ID}'
LOCAL_RECORD_PATH = os.path.join(LOCAL_RECORD_DIR, 'local_record.json')

def should_be_base(path: str) -> bool:
    is_base = path.lower().endswith(".dbc")
    return is_base

def _safe_unlink(p: str):
    try:
        if p and os.path.exists(p):
            os.remove(p)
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

@task(task_id="listar_arquivos_ftp_e_salvar_manifesto")
def listar_arquivos_ftp_e_salvar_manifesto(ftp_configs: dict, cloud_configs: dict) -> dict:
    list_dir = ftp_configs["data_dir"]
    if AMOSTRA:
        list_dir = f"{ftp_configs['data_dir'].rstrip('/')}/{AMOSTRA['subpasta'].strip('/')}"
        print(f"[AMOSTRA] Ativa: listando só {list_dir} | arquivos contendo {AMOSTRA['arquivos']}")

    target_files = None
    tentativas = 0
    while target_files is None:
        ftp = None
        try:
            ftp = connect_to_ftp(ftp_configs["url"])
            target_files = list_ftp_files(ftp, list_dir, recursive=True, strict=True)
        except Exception as e:
            tentativas += 1
            print(f"[ERRO] Listagem do FTP falhou (tentativa {tentativas}/3): {e}")
            if tentativas >= 3:
                raise FTPListingError(f"Listagem do FTP falhou após 3 tentativas: {e}") from e
            espera = 30 * tentativas
            print(f"[WAIT] Aguardando {espera}s e reconectando...")
            time.sleep(espera)
        finally:
            if ftp is not None:
                try:
                    ftp.quit()
                except Exception:
                    pass

    if AMOSTRA:
        listados = len(target_files)
        termos = [t.lower() for t in AMOSTRA["arquivos"]]
        target_files = [p for p in target_files if any(t in p.rsplit("/", 1)[-1].lower() for t in termos)]
        print(f"[AMOSTRA] {len(target_files)} de {listados} arquivos mantidos: {target_files}")

    run_ts = datetime.now().strftime("%Y%m%dT%H%M%SZ")

    temp_dir = f"{SHARED_TEMP_DIR}/{DAG_ID}"
    os.makedirs(temp_dir, exist_ok=True)

    manifest_path = os.path.join(temp_dir, f"ftp_manifest_{run_ts}.json")

    with open(manifest_path, "w", encoding="utf-8") as f:
        json.dump(target_files, f, ensure_ascii=False)

    print(f"Total de arquivos encontrados no FTP: {len(target_files)}")
    print(f"Manifesto salvo em: {manifest_path}")

    return {
        "manifest_path": manifest_path,
        "total": len(target_files),
        "folder_destination": cloud_configs["folder_destination"],
        "ftp_data_dir": ftp_configs["data_dir"],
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
                "ftp_data_dir": manifest_info["ftp_data_dir"],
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
    task_id="processar_chunk_ftp",
    max_active_tis_per_dag=MAX_ACTIVE_TASKS_PER_DAG,
    retries=0,
)
def processar_chunk_ftp(
    chunk_info: dict,
    id_source_index: int,
    cloud_configs: dict,
    ftp_configs: dict,
    db_configs: dict,
):
    start = int(chunk_info["start"])
    end = int(chunk_info["end"])
    manifest_path = chunk_info["manifest_path"]

    print(f"[CHUNK] start={start} end={end} manifest={manifest_path}")

    with open(manifest_path, "r", encoding="utf-8") as f:
        all_paths: List[str] = json.load(f)

    subset_paths = all_paths[start:end]
    print(f"[CHUNK] arquivos no chunk: {len(subset_paths)}")

    report = LayerRunReport("raw", total=len(subset_paths))

    cloud_client, database_client = get_layer_clients("raw", cloud_configs, db_configs)

    ftp = None

    chunk_dir = os.path.join(SHARED_TEMP_DIR, DAG_ID, f"chunk_{start}_{end}")

    if os.path.exists(chunk_dir):
        print(f"[CHUNK] Limpando dir antigo: {chunk_dir}")
        shutil.rmtree(chunk_dir, ignore_errors=True)

    os.makedirs(chunk_dir, exist_ok=True)
    print(f"[CHUNK] Temp dir do chunk: {chunk_dir}")

    try:
        ftp = connect_to_ftp(ftp_configs["url"])

        for idx, remote_path in enumerate(subset_paths, start=start):
            object_name = remote_path.split("/")[-1]

            prefix = remote_path.rsplit("/", 1)[0]
            prefix = prefix.replace(
                FTP_DATA_DIR.rstrip("/"),
                cloud_configs["folder_destination"].rstrip("/"),
            )

            is_base = should_be_base(remote_path)

            print(f"[FILE {idx+1}/{len(all_paths)}] {remote_path}")
            print(f"object_name={object_name}")
            print(f"prefix={prefix} | is_base={is_base}")

            tentativas = 0
            sucesso = False
            result = None
            ultimo_erro = None

            local_target = os.path.join(chunk_dir, object_name)

            while tentativas < 3 and not sucesso:
                local_tmp_path = None
                try:
                    download_status, result = download_file_from_ftp(
                        ftp=ftp,
                        remote_path=remote_path,
                        local_path=local_target,
                    )

                    if download_status and isinstance(result, bytes):
                        handle_register_and_store_file(
                            file_name=object_name,
                            cloud_client=cloud_client,
                            database_client=database_client,
                            source_id=id_source_index,
                            bucket=cloud_configs["bucket"],
                            folder=prefix,
                            data=result,
                            is_base=is_base,
                        )
                        sucesso = True

                    elif download_status and isinstance(result, str):
                        local_tmp_path = result
                        handle_register_and_store_file(
                            file_name=object_name,
                            cloud_client=cloud_client,
                            database_client=database_client,
                            source_id=id_source_index,
                            bucket=cloud_configs["bucket"],
                            folder=prefix,
                            file_path=result,
                            is_base=is_base,
                        )
                        sucesso = True

                    else:
                        raise RuntimeError(
                            f"Download falhou ou retorno inesperado para {remote_path}"
                        )

                    print(f"[OK] Arquivo processado com sucesso: {remote_path}")

                except Exception as e:
                    tentativas += 1
                    ultimo_erro = e
                    print(f"[ERRO] Tentativa {tentativas} falhou para {remote_path}: {e}")

                    if tentativas < 3:
                        espera = 30 * tentativas
                        print(f"[WAIT] Aguardando {espera}s antes da nova tentativa...")
                        time.sleep(espera)

                        print("[RECONNECT] Reconectando FTP e clientes...")
                        try:
                            if ftp is not None:
                                try:
                                    ftp.quit()
                                except Exception:
                                    pass
                        finally:
                            ftp = connect_to_ftp(ftp_configs["url"])
                        cloud_client, database_client = get_layer_clients("raw", cloud_configs, db_configs)

                    else:
                        print(f"[SKIP] Arquivo ignorado após 3 falhas: {remote_path}")
                        report.add_failure(remote_path, ultimo_erro)

                finally:
                    if local_tmp_path:
                        _safe_unlink(local_tmp_path)

                    _safe_unlink(local_target)

                    if result is not None:
                        del result
                        result = None
                    gc.collect()

            if sucesso:
                report.add_success()

    finally:
        if ftp is not None:
            try:
                ftp.quit()
            except Exception:
                pass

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
        chunk_task_id="processar_chunk_ftp", layer="raw", **get_current_context()
    )

@dag(
    dag_id=DAG_ID,
    default_args=DEFAULT_ARGS,
    schedule_interval=None,
    catchup=False,
    max_active_runs=1,
    tags=["data lake control", "dsitribuída", "chunks"],
)
def dag_raw_chunks():
    ftp_configs = {
        "url": FTP_URL,
        "data_dir": FTP_DATA_DIR,
        "target_data_filename": TARGET_STRING_DATA_FILENAME,
        "dict_dir": FTP_DICT_DIR,
        "target_dict_filename": TARGET_STRING_DICT_FILENAME,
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

    manifest_info = listar_arquivos_ftp_e_salvar_manifesto(
        ftp_configs=ftp_configs,
        cloud_configs=cloud_configs,
    )

    chunks = gerar_chunks(
        manifest_info=manifest_info,
        target_tasks=TARGET_TASKS,
        min_chunk_size=MIN_CHUNK_SIZE,
        max_chunk_size=MAX_CHUNK_SIZE,
    )

    chunk_tasks = processar_chunk_ftp.partial(
        id_source_index=ID_SOURCE_INDEX,
        cloud_configs=cloud_configs,
        ftp_configs=ftp_configs,
        db_configs=db_configs,
    ).expand(chunk_info=chunks)

    manifest_info >> chunks >> chunk_tasks >> avaliar_resultado()


dag = dag_raw_chunks()