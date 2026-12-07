import os
import re
import gc
import logging
from datetime import datetime
from typing import Any, Dict, List, Tuple, Optional

from airflow import DAG
from airflow.operators.python import PythonOperator

from utils.database_utils.alch import (
    fetch_all,
    execute_query,
    dispose_engine,
)

from utils.database_utils.ch import create_clickhouse_client,dispose_clickhouse_client

from utils.core_utils.common import get_clients

DAG_ID = "dev_01_calculate_datalake_volumetry"
default_args = {"owner": "airflow", "start_date": datetime(2024, 1, 1), "retries": 0}

logger = logging.getLogger(DAG_ID)
logger.setLevel(logging.INFO)

CLOUD_URL = os.getenv("MINIO_URL")
CLOUD_ACCESS_KEY = os.getenv("MINIO_ACCESS_KEY")
CLOUD_SECRET_KEY = os.getenv("MINIO_SECRET_KEY")

RAW_BUCKET = os.getenv("MINIO_BUCKET_RAW")
STANDARD_BUCKET = os.getenv("MINIO_BUCKET_STANDARD")

DB_CONTROL_HOST = os.getenv("DB_CONTROL_HOST")
DB_CONTROL_PORT = os.getenv("DB_CONTROL_PORT")
DB_CONTROL_USER = os.getenv("DB_CONTROL_USER")
DB_CONTROL_PASSWORD = os.getenv("DB_CONTROL_PASSWORD")
DB_CONTROL_NAME = os.getenv("DB_CONTROL_NAME")

DB_CONTROL_CONN_STR = (
    f"postgresql://{DB_CONTROL_USER}:{DB_CONTROL_PASSWORD}"
    f"@{DB_CONTROL_HOST}:{DB_CONTROL_PORT}/{DB_CONTROL_NAME}"
)

DB_BASE_HOST = os.getenv("CLICKHOUSE_HOST")
DB_BASE_PORT = os.getenv("CLICKHOUSE_HTTP_PORT")
DB_BASE_USER = os.getenv("CLICKHOUSE_USER")
DB_BASE_PASSWORD = os.getenv("CLICKHOUSE_PASSWORD")
DB_BASE_NAME = os.getenv("CLICKHOUSE_DB")

FILTER_FK_SOURCES = os.getenv("FILTER_FK_SOURCES", "")
FILTER_PREFIXES = os.getenv("FILTER_PREFIXES", "")

YEAR_MODE = os.getenv("YEAR_MODE", "raw_filename_2digits").strip().lower()

YEAR_RE_PATH = re.compile(r"(19|20)\d{2}")
YEAR_RE_FILE_4 = re.compile(r"(19|20)\d{2}")
YEAR_RE_FILE_2_AT_END = re.compile(r"(\d{2})$")

def _parse_int_list(x: Any) -> List[int]:
    if not x:
        return []
    if isinstance(x, (list, tuple)):
        return [int(v) for v in x]
    s = str(x).strip()
    s = re.sub(r"^[\(\[\{]\s*", "", s)
    s = re.sub(r"\s*[\)\]\}]\s*$", "", s)
    if not s:
        return []
    return [int(p.strip()) for p in s.split(",") if p.strip()]

def _parse_str_list(x: Any) -> List[str]:
    if not x:
        return []
    if isinstance(x, (list, tuple)):
        return [str(v).strip() for v in x if str(v).strip()]
    s = str(x).strip()
    if not s:
        return []
    return [p.strip() for p in s.split(",") if p.strip()]

def _fonte_prefix_from_key(key: str) -> str:
    return (key or "").split("/", 1)[0].strip()

def _join_object_key(path_in_bucket: str, object_name: str) -> str:
    p = (path_in_bucket or "").strip().lstrip("/")
    o = (object_name or "").strip().lstrip("/")
    if p and p.endswith("/"):
        return f"{p}{o}"
    if p:
        return f"{p}/{o}"
    return o

def _infer_year_from_raw_filename(object_name: str) -> Optional[int]:
    if not object_name:
        return None

    base = os.path.splitext(os.path.basename(object_name))[0]

    m4 = YEAR_RE_FILE_4.search(base)
    if m4:
        return int(m4.group(0))

    m2 = YEAR_RE_FILE_2_AT_END.search(base)
    if m2:
        yy = int(m2.group(1))
        return 2000 + yy if yy <= 29 else 1900 + yy

    return None

def _extract_year_from_any(key_full: str, raw_object_name: Optional[str]) -> Optional[int]:
    mp = YEAR_RE_PATH.search(key_full or "")
    if mp:
        return int(mp.group(0))

    if YEAR_MODE == "raw_filename_2digits" and raw_object_name:
        return _infer_year_from_raw_filename(raw_object_name)

    return None

def _list_objects_with_sizes(client, bucket: str, prefix: str) -> Dict[str, int]:
    sizes: Dict[str, int] = {}

    if hasattr(client, "list_objects"):
        for obj in client.list_objects(bucket, prefix=prefix, recursive=True):
            key = getattr(obj, "object_name", None)
            sz = getattr(obj, "size", 0)
            if key:
                sizes[key] = int(sz or 0)
        return sizes

    if hasattr(client, "get_paginator"):
        paginator = client.get_paginator("list_objects_v2")
        for page in paginator.paginate(Bucket=bucket, Prefix=prefix):
            for it in page.get("Contents", []) or []:
                sizes[it["Key"]] = int(it.get("Size", 0) or 0)
        return sizes

    raise ValueError(f"Cliente cloud não suportado (type={type(client)}).")

def _ensure_volumetry_table(engine, truncate: bool = False):
    
    sql = """
    CREATE SCHEMA IF NOT EXISTS data_lake_stats;

    CREATE TABLE IF NOT EXISTS data_lake_stats.volumetry (
      id            bigserial PRIMARY KEY,
      layer         text NOT NULL,
      fonte_prefix  text NOT NULL,
      fk_source     integer NULL,
      ano           integer NULL,
      file_count    bigint NOT NULL,
      total_bytes   bigint NOT NULL,
      missing_count bigint NOT NULL DEFAULT 0,
      insert_date   timestamptz NOT NULL DEFAULT now()
    );

    CREATE INDEX IF NOT EXISTS ix_dlv_layer_fonte_ano_dt
    ON data_lake_stats.volumetry(layer, fonte_prefix, ano, insert_date);
    """
    execute_query(engine, sql, logger=logger)

    if truncate:
        execute_query(
            engine,
            "TRUNCATE TABLE data_lake_stats.volumetry;",
            logger=logger
        )

def _insert_rows(engine, rows: List[Dict[str, Any]]):
    if not rows:
        return
    from sqlalchemy import text
    sql = """
      INSERT INTO data_lake_stats.volumetry
        (layer, fonte_prefix, fk_source, ano, file_count, total_bytes, missing_count)
      VALUES
        (:layer, :fonte_prefix, :fk_source, :ano, :file_count, :total_bytes, :missing_count)
    """
    with engine.begin() as conn:
        conn.execute(text(sql), rows)

def _get_clickhouse_http_base_url() -> str:
    return f"http://{DB_BASE_HOST}:{DB_BASE_PORT}"

def _fetch_clean_base_tables(engine, fk_sources: List[int], prefixes: List[str]) -> List[Dict[str, Any]]:
    sql = f"""
      SELECT DISTINCT
        r.fk_source AS fk_source,
        c.base_table AS base_table
      FROM data_lake_control.clean_layer_control c
      JOIN data_lake_control.standard_layer_control s
        ON s.id = c.fk_standard
      JOIN data_lake_control.raw_layer_control r
        ON r.id = s.fk_raw
      WHERE c.base_table IS NOT NULL
        AND TRIM(c.base_table) <> ''
        {("AND r.fk_source = ANY(:ids)") if fk_sources else ""}
    """
    params = {"ids": fk_sources} if fk_sources else None

    ok, rows = fetch_all(engine, sql, params, logger=logger)
    rows = rows or []
    if not ok:
        return []

    out: List[Dict[str, Any]] = []
    for r in rows:
        base_table = (r["base_table"] or "").strip()
        if not base_table:
            continue

        fonte_prefix = base_table
        if prefixes and not any(fonte_prefix.startswith(p) for p in prefixes):
            continue

        out.append(
            {
                "fk_source": r.get("fk_source"),
                "key": base_table,
                "fonte_prefix": fonte_prefix,
                "ano": None,
            }
        )

    return out

def _fetch_clickhouse_table_sizes() -> Dict[str, int]:

    client = create_clickhouse_client(
        host=DB_BASE_HOST,
        port=int(DB_BASE_PORT),
        username=DB_BASE_USER,
        password=DB_BASE_PASSWORD,
        database=DB_BASE_NAME,
    )

    try:
        query = f"""
            SELECT
                table,
                sum(bytes_on_disk) AS total_bytes
            FROM system.parts
            WHERE active = 1
              AND database = '{DB_BASE_NAME}'
            GROUP BY table
        """
        result = client.query(query)

        sizes = {}
        for row in result.result_rows:
            table_name = row[0]
            total_bytes = int(row[1] or 0)
            sizes[table_name] = total_bytes

        return sizes
    finally:
        try:
            dispose_clickhouse_client(client)
        except Exception:
            pass

def _get_filters() -> Tuple[List[int], List[str]]:
    return _parse_int_list(FILTER_FK_SOURCES), _parse_str_list(FILTER_PREFIXES)

def _fetch_layer_objects(engine, layer: str, fk_sources: List[int], prefixes: List[str]) -> List[Dict[str, Any]]:
    if layer == "raw":
        sql = f"""
          SELECT fk_source, path_in_bucket, object_name
          FROM data_lake_control.raw_layer_control
          WHERE is_current = true
          {("AND fk_source = ANY(:ids)") if fk_sources else ""}
        """
        params = {"ids": fk_sources} if fk_sources else None

        ok, rows = fetch_all(engine, sql, params, logger=logger)
        rows = rows or []
        if not ok:
            return []

        out: List[Dict[str, Any]] = []
        for r in rows:
            key = _join_object_key(r["path_in_bucket"], r["object_name"])
            fonte_prefix = _fonte_prefix_from_key(key)
            if prefixes and not any(fonte_prefix.startswith(p) for p in prefixes):
                continue

            ano = _extract_year_from_any(key_full=key, raw_object_name=r["object_name"])

            out.append(
                {
                    "fk_source": r.get("fk_source"),
                    "key": key.lstrip("/"),
                    "fonte_prefix": fonte_prefix,
                    "ano": ano,
                }
            )
        return out

    elif layer == "standard":
        sql = f"""
          SELECT
            r.fk_source AS fk_source,
            s.path_in_bucket AS std_path,
            s.object_name   AS std_object,
            r.path_in_bucket AS raw_path,
            r.object_name    AS raw_object
          FROM data_lake_control.standard_layer_control s
          JOIN data_lake_control.raw_layer_control r ON r.id = s.fk_raw
          WHERE r.is_current = true
          {("AND r.fk_source = ANY(:ids)") if fk_sources else ""}
        """
        params = {"ids": fk_sources} if fk_sources else None

        ok, rows = fetch_all(engine, sql, params, logger=logger)
        rows = rows or []
        if not ok:
            return []

        out: List[Dict[str, Any]] = []
        for r in rows:
            std_key = _join_object_key(r["std_path"], r["std_object"])
            fonte_prefix = _fonte_prefix_from_key(std_key)

            if prefixes and not any(fonte_prefix.startswith(p) for p in prefixes):
                continue

            raw_key = _join_object_key(r["raw_path"], r["raw_object"])
            ano = _extract_year_from_any(key_full=raw_key, raw_object_name=r["raw_object"])

            out.append(
                {
                    "fk_source": r.get("fk_source"),
                    "key": std_key.lstrip("/"),
                    "fonte_prefix": fonte_prefix,
                    "ano": ano,
                }
            )
        return out

    elif layer == "clean":
        return _fetch_clean_base_tables(engine, fk_sources=fk_sources, prefixes=prefixes)
    else:
        raise ValueError("layer deve ser 'raw', 'standard' ou 'clean'.")


def compute_volumetry(**context) -> None:
    local_engine = None
    cloud_client = None

    try:
        cloud_configs = {
            "url": CLOUD_URL,
            "client_type": "minio",
            "access_key": CLOUD_ACCESS_KEY,
            "secret_key": CLOUD_SECRET_KEY,
            "folder_destination": "",
            "secure": False,
        }
        db_configs = {"conn_str": DB_CONTROL_CONN_STR}

        cloud_client, local_engine = get_clients(cloud_configs, db_configs)

        _ensure_volumetry_table(local_engine)

        fk_sources, prefixes = _get_filters()
        logger.info(f"[VOL] filtros | fk_sources={fk_sources or '[]'} | prefixes={prefixes or '[]'} | YEAR_MODE={YEAR_MODE}")

        all_inserts: List[Dict[str, Any]] = []
        clickhouse_sizes: Optional[Dict[str, int]] = None

        for layer, bucket in (
            ("raw", RAW_BUCKET),
            ("standard", STANDARD_BUCKET),
            ("clean", None)
        ):
            objs = _fetch_layer_objects(local_engine, layer=layer, fk_sources=fk_sources, prefixes=prefixes)
            if not objs:
                logger.info(f"[VOL] layer={layer}: nenhum objeto após filtros.")
                continue

            by_fonte: Dict[str, List[Dict[str, Any]]] = {}
            for o in objs:
                by_fonte.setdefault(o["fonte_prefix"], []).append(o)

            logger.info(f"[VOL] layer={layer}: fontes={len(by_fonte)} | objetos={len(objs)}")

            if layer == "clean" and clickhouse_sizes is None:
                clickhouse_sizes = _fetch_clickhouse_table_sizes()

            for fonte_prefix, items in by_fonte.items():
                if layer in ("raw", "standard"):
                    logger.info(f"[VOL] listando bucket={bucket} prefix={fonte_prefix}/")
                    sizes = _list_objects_with_sizes(cloud_client, bucket=bucket, prefix=f"{fonte_prefix}/")
                else:
                    sizes = clickhouse_sizes or {}

                agg: Dict[Tuple[str, Optional[int], Optional[int]], Dict[str, int]] = {}
                missing_total = 0

                for it in items:
                    key = it["key"]
                    ano = it["ano"]
                    fk = it.get("fk_source")

                    bytes_item = 0
                    missing = 0

                    if layer == "raw":
                        bytes_item = int(sizes.get(key, 0) or 0)
                        if key not in sizes:
                            missing = 1
                    elif layer == "standard":
                        prefix_key = key.rstrip("/") + "/"
                        bytes_item = sum(v for k, v in sizes.items() if k.startswith(prefix_key))
                        if bytes_item == 0:
                            missing = 1
                    elif layer == "clean":
                        table_name = key.split(".")[-1].strip()
                        bytes_item = int(sizes.get(table_name, 0) or 0)
                        if table_name not in sizes:
                            missing = 1

                    missing_total += missing

                    if layer == "clean":
                        keys_to_update = [(fonte_prefix, None, fk)]
                    else:
                        keys_to_update = [(fonte_prefix, ano, fk), (fonte_prefix, None, fk)]

                    for kk in keys_to_update:
                        if kk not in agg:
                            agg[kk] = {"count": 0, "bytes": 0, "missing": 0}
                        agg[kk]["count"] += 1
                        agg[kk]["bytes"] += int(bytes_item)
                        agg[kk]["missing"] += int(missing)

                for (fp, ano, fk), v in agg.items():
                    all_inserts.append(
                        {
                            "layer": layer,
                            "fonte_prefix": fp,
                            "fk_source": fk,
                            "ano": ano,
                            "file_count": int(v["count"]),
                            "total_bytes": int(v["bytes"]),
                            "missing_count": int(v["missing"]),
                        }
                    )

                anos_distintos = sorted({it["ano"] for it in items if it["ano"] is not None})
                logger.info(
                    f"[VOL] layer={layer} fonte={fonte_prefix}: agregados={len(agg)} "
                    f"| listed_keys={len(sizes)} | missing_total={missing_total} | anos={anos_distintos[:20]}"
                )

        _insert_rows(local_engine, all_inserts)
        logger.info(f"[VOL] inserts realizados: {len(all_inserts)}")

    finally:
        dispose_engine(local_engine, logger=logger)
        try:
            from utils.cloud_utils import dispose_cloud_client
            if cloud_client is not None:
                dispose_cloud_client(cloud_client)
        except Exception:
            pass
        gc.collect()

def print_layer_analysis(**context):
    from sqlalchemy import text

    engine = None

    try:
        cloud_configs = {
            "url": CLOUD_URL,
            "client_type": "minio",
            "access_key": CLOUD_ACCESS_KEY,
            "secret_key": CLOUD_SECRET_KEY,
            "folder_destination": "",
            "secure": False,
        }
        db_configs = {"conn_str": DB_CONTROL_CONN_STR}

        _, engine = get_clients(cloud_configs, db_configs)

        fk_sources = _parse_int_list(FILTER_FK_SOURCES)

        sql_all = """
        WITH last_run AS (
          SELECT MAX(insert_date) AS dt
          FROM data_lake_stats.volumetry
        ),
        agg AS (
          SELECT
            v.fk_source,
            v.layer,
            SUM(v.file_count)  AS files,
            SUM(v.total_bytes) AS bytes
          FROM data_lake_stats.volumetry v
          JOIN last_run lr ON v.insert_date = lr.dt
          WHERE v.ano IS NULL
          GROUP BY v.fk_source, v.layer
        )
        SELECT
          fk_source,
          layer,
          files,
          bytes,
          ROUND(bytes / 1024.0^2, 2) AS mb,
          ROUND(bytes / 1024.0^3, 2) AS gb
        FROM agg
        ORDER BY fk_source, layer;
        """

        sql_filtered = """
        WITH last_run AS (
          SELECT MAX(insert_date) AS dt
          FROM data_lake_stats.volumetry
        ),
        agg AS (
          SELECT
            v.fk_source,
            v.layer,
            SUM(v.file_count)  AS files,
            SUM(v.total_bytes) AS bytes
          FROM data_lake_stats.volumetry v
          JOIN last_run lr ON v.insert_date = lr.dt
          WHERE v.ano IS NULL
            AND v.fk_source = ANY(:ids)
          GROUP BY v.fk_source, v.layer
        )
        SELECT
          fk_source,
          layer,
          files,
          bytes,
          ROUND(bytes / 1024.0^2, 2) AS mb,
          ROUND(bytes / 1024.0^3, 2) AS gb
        FROM agg
        ORDER BY fk_source, layer;
        """

        if fk_sources:
            logger.info(f"\n===== LAYER CONSOLIDADO (RAW x STANDARD) | fk_sources={fk_sources} =====")
            with engine.connect() as conn:
                rows = conn.execute(text(sql_filtered), {"ids": fk_sources}).mappings().all()
        else:
            logger.info("\n===== LAYER CONSOLIDADO (RAW x STANDARD) | TODOS =====")
            with engine.connect() as conn:
                rows = conn.execute(text(sql_all)).mappings().all()

        for r in rows:
            logger.info(dict(r))

    finally:
        dispose_engine(engine, logger=logger)

def build_layer_analysis_table(**context):
    from sqlalchemy import text

    engine = None
    try:
        cloud_configs = {
            "url": CLOUD_URL,
            "client_type": "minio",
            "access_key": CLOUD_ACCESS_KEY,
            "secret_key": CLOUD_SECRET_KEY,
            "folder_destination": "",
            "secure": False,
        }
        db_configs = {"conn_str": DB_CONTROL_CONN_STR}
        _, engine = get_clients(cloud_configs, db_configs)

        fk_sources = _parse_int_list(FILTER_FK_SOURCES)

        sql_ddl = """
        CREATE SCHEMA IF NOT EXISTS data_lake_stats;

        CREATE TABLE IF NOT EXISTS data_lake_stats.volumetry_layer_analysis (
          id          bigserial PRIMARY KEY,
          insert_date timestamptz NOT NULL,
          fk_source   integer NOT NULL,
          layer       text NOT NULL,
          files       bigint NOT NULL,
          bytes       bigint NOT NULL,
          mb          numeric(18,2) NOT NULL,
          gb          numeric(18,2) NOT NULL
        );

        CREATE INDEX IF NOT EXISTS ix_dlv_layer_dt_fk
          ON data_lake_stats.volumetry_layer_analysis(insert_date, fk_source, layer);
        """
        execute_query(engine, sql_ddl, logger=logger)

        execute_query(
            engine,
            "TRUNCATE TABLE data_lake_stats.volumetry_layer_analysis;",
            logger=logger
        )
        ok, rows = fetch_all(
            engine,
            "SELECT MAX(insert_date) AS dt FROM data_lake_stats.volumetry;",
            None,
            logger=logger
        )
        last_dt = (rows[0]["dt"] if rows else None)
        if not last_dt:
            logger.info("[ANALYSIS] Nenhum insert_date encontrado em data_lake_stats.volumetry.")
            return

        if fk_sources:
            execute_query(
                engine,
                """
                DELETE FROM data_lake_stats.volumetry_layer_analysis
                WHERE insert_date = :dt AND fk_source = ANY(:ids);
                """,
                params={"dt": last_dt, "ids": fk_sources},
                logger=logger,
            )
        else:
            execute_query(
                engine,
                """
                DELETE FROM data_lake_stats.volumetry_layer_analysis
                WHERE insert_date = :dt;
                """,
                params={"dt": last_dt},
                logger=logger,
            )

        if fk_sources:
            sql_insert = """
            INSERT INTO data_lake_stats.volumetry_layer_analysis
              (insert_date, fk_source, layer, files, bytes, mb, gb)
            WITH agg AS (
              SELECT
                fk_source,
                layer,
                SUM(file_count)  AS files,
                SUM(total_bytes) AS bytes
              FROM data_lake_stats.volumetry
              WHERE insert_date = :dt
                AND ano IS NULL              -- consolidado geral da fonte
                AND fk_source = ANY(:ids)
              GROUP BY fk_source, layer
            )
            SELECT
              :dt AS insert_date,
              fk_source,
              layer,
              files,
              bytes,
              ROUND(bytes / 1024.0^2, 2) AS mb,
              ROUND(bytes / 1024.0^3, 2) AS gb
            FROM agg
            ORDER BY fk_source, layer;
            """
            execute_query(engine, sql_insert, params={"dt": last_dt, "ids": fk_sources}, logger=logger)
        else:
            sql_insert = """
            INSERT INTO data_lake_stats.volumetry_layer_analysis
              (insert_date, fk_source, layer, files, bytes, mb, gb)
            WITH agg AS (
              SELECT
                fk_source,
                layer,
                SUM(file_count)  AS files,
                SUM(total_bytes) AS bytes
              FROM data_lake_stats.volumetry
              WHERE insert_date = :dt
                AND ano IS NULL              -- consolidado geral da fonte
              GROUP BY fk_source, layer
            )
            SELECT
              :dt AS insert_date,
              fk_source,
              layer,
              files,
              bytes,
              ROUND(bytes / 1024.0^2, 2) AS mb,
              ROUND(bytes / 1024.0^3, 2) AS gb
            FROM agg
            ORDER BY fk_source, layer;
            """
            execute_query(engine, sql_insert, params={"dt": last_dt}, logger=logger)

        logger.info(
            f"[ANALYSIS] OK: data_lake_stats.volumetry_layer_analysis atualizado (insert_date={last_dt})"
        )

    finally:
        dispose_engine(engine, logger=logger)

def print_annual_consolidated(**context):
    from sqlalchemy import text

    engine = None

    try:
        cloud_configs = {
            "url": CLOUD_URL,
            "client_type": "minio",
            "access_key": CLOUD_ACCESS_KEY,
            "secret_key": CLOUD_SECRET_KEY,
            "folder_destination": "",
            "secure": False,
        }
        db_configs = {"conn_str": DB_CONTROL_CONN_STR}

        _, engine = get_clients(cloud_configs, db_configs)

        fk_sources = _parse_int_list(FILTER_FK_SOURCES)

        sql_all = """
        WITH last_run AS (
          SELECT MAX(insert_date) AS dt
          FROM data_lake_stats.volumetry
        ),
        base AS (
          SELECT
            fk_source,
            ano,
            file_count,
            total_bytes
          FROM data_lake_stats.volumetry v
          JOIN last_run lr ON v.insert_date = lr.dt
          WHERE v.ano IS NOT NULL
        ),
        agg AS (
          SELECT
            fk_source,
            ano,
            SUM(file_count)  AS files,
            SUM(total_bytes) AS bytes
          FROM base
          GROUP BY fk_source, ano
        )
        SELECT
          fk_source,
          ano AS year,
          files,
          bytes,
          ROUND(bytes / 1024.0^2, 2) AS mb,
          ROUND(bytes / 1024.0^3, 2) AS gb,
          ROUND(
            (files - LAG(files) OVER (PARTITION BY fk_source ORDER BY ano))
            / NULLIF(LAG(files) OVER (PARTITION BY fk_source ORDER BY ano), 0) * 100.0
          , 2) AS rate_files,
          ROUND(
            (bytes - LAG(bytes) OVER (PARTITION BY fk_source ORDER BY ano))
            / NULLIF(LAG(bytes) OVER (PARTITION BY fk_source ORDER BY ano), 0) * 100.0
          , 2) AS rate_bytes
        FROM agg
        ORDER BY fk_source, ano;
        """

        sql_filtered = """
        WITH last_run AS (
          SELECT MAX(insert_date) AS dt
          FROM data_lake_stats.volumetry
        ),
        base AS (
          SELECT
            fk_source,
            ano,
            file_count,
            total_bytes
          FROM data_lake_stats.volumetry v
          JOIN last_run lr ON v.insert_date = lr.dt
          WHERE v.ano IS NOT NULL
            AND v.fk_source = ANY(:ids)
        ),
        agg AS (
          SELECT
            fk_source,
            ano,
            SUM(file_count)  AS files,
            SUM(total_bytes) AS bytes
          FROM base
          GROUP BY fk_source, ano
        )
        SELECT
          fk_source,
          ano AS year,
          files,
          bytes,
          ROUND(bytes / 1024.0^2, 2) AS mb,
          ROUND(bytes / 1024.0^3, 2) AS gb,
          ROUND(
            (files - LAG(files) OVER (PARTITION BY fk_source ORDER BY ano))
            / NULLIF(LAG(files) OVER (PARTITION BY fk_source ORDER BY ano), 0) * 100.0
          , 2) AS rate_files,
          ROUND(
            (bytes - LAG(bytes) OVER (PARTITION BY fk_source ORDER BY ano))
            / NULLIF(LAG(bytes) OVER (PARTITION BY fk_source ORDER BY ano), 0) * 100.0
          , 2) AS rate_bytes
        FROM agg
        ORDER BY fk_source, ano;
        """

        if fk_sources:
            logger.info(f"\n===== ANALISE ANUAL CONSOLIDADA | fk_sources={fk_sources} =====")
            with engine.connect() as conn:
                rows = conn.execute(text(sql_filtered), {"ids": fk_sources}).mappings().all()
        else:
            logger.info("\n===== ANALISE ANUAL CONSOLIDADA | TODOS =====")
            with engine.connect() as conn:
                rows = conn.execute(text(sql_all)).mappings().all()

        for r in rows:
            logger.info(dict(r))

    finally:
        dispose_engine(engine, logger=logger)

def build_annual_consolidated_table(**context):
    engine = None
    try:
        cloud_configs = {
            "url": CLOUD_URL,
            "client_type": "minio",
            "access_key": CLOUD_ACCESS_KEY,
            "secret_key": CLOUD_SECRET_KEY,
            "folder_destination": "",
            "secure": False,
        }
        db_configs = {"conn_str": DB_CONTROL_CONN_STR}
        _, engine = get_clients(cloud_configs, db_configs)

        fk_sources = _parse_int_list(FILTER_FK_SOURCES)

        sql_ddl = """
        CREATE SCHEMA IF NOT EXISTS data_lake_stats;

        CREATE TABLE IF NOT EXISTS data_lake_stats.volumetry_annual_consolidated (
          id          bigserial PRIMARY KEY,
          insert_date timestamptz NOT NULL,
          fk_source   integer NOT NULL,
          year        integer NOT NULL,
          files       bigint  NOT NULL,
          bytes       bigint  NOT NULL,
          mb          numeric(18,2) NOT NULL,
          gb          numeric(18,2) NOT NULL,
          rate_files  numeric(18,2) NULL,
          rate_bytes  numeric(18,2) NULL
        );

        CREATE INDEX IF NOT EXISTS ix_dlv_ac_dt_fk_year
          ON data_lake_stats.volumetry_annual_consolidated(insert_date, fk_source, year);
        """
        execute_query(engine, sql_ddl, logger=logger)
        
        execute_query(
            engine,
            "TRUNCATE TABLE data_lake_stats.volumetry_annual_consolidated;",
            logger=logger
        )
        ok, rows = fetch_all(engine, "SELECT MAX(insert_date) AS dt FROM data_lake_stats.volumetry;", None, logger=logger)
        last_dt = (rows[0]["dt"] if rows else None)
        if not last_dt:
            logger.info("[ANALYSIS] Nenhum insert_date encontrado em datalake_volumetry.")
            return

        if fk_sources:
            execute_query(
                engine,
                """
                DELETE FROM data_lake_stats.volumetry_annual_consolidated
                WHERE insert_date = :dt AND fk_source = ANY(:ids);
                """,
                params={"dt": last_dt, "ids": fk_sources},
                logger=logger,
            )
        else:
            execute_query(
                engine,
                """
                DELETE FROM data_lake_stats.volumetry_annual_consolidated
                WHERE insert_date = :dt;
                """,
                params={"dt": last_dt},
                logger=logger,
            )

        if fk_sources:
            sql_insert = """
            INSERT INTO data_lake_stats.volumetry_annual_consolidated
              (insert_date, fk_source, year, files, bytes, mb, gb, rate_files, rate_bytes)
            WITH base AS (
              SELECT fk_source, ano, file_count, total_bytes
              FROM data_lake_stats.volumetry
              WHERE insert_date = :dt
                AND ano IS NOT NULL
                AND fk_source = ANY(:ids)
            ),
            agg AS (
              SELECT
                fk_source,
                ano,
                SUM(file_count)  AS files,
                SUM(total_bytes) AS bytes
              FROM base
              GROUP BY fk_source, ano
            )
            SELECT
              :dt AS insert_date,
              fk_source,
              ano AS year,
              files,
              bytes,
              ROUND(bytes / 1024.0^2, 2) AS mb,
              ROUND(bytes / 1024.0^3, 2) AS gb,
              ROUND(
                (files - LAG(files) OVER (PARTITION BY fk_source ORDER BY ano))
                / NULLIF(LAG(files) OVER (PARTITION BY fk_source ORDER BY ano), 0) * 100.0
              , 2) AS rate_files,
              ROUND(
                (bytes - LAG(bytes) OVER (PARTITION BY fk_source ORDER BY ano))
                / NULLIF(LAG(bytes) OVER (PARTITION BY fk_source ORDER BY ano), 0) * 100.0
              , 2) AS rate_bytes
            FROM agg
            ORDER BY fk_source, ano;
            """
            execute_query(engine, sql_insert, params={"dt": last_dt, "ids": fk_sources}, logger=logger)
        else:
            sql_insert = """
            INSERT INTO data_lake_stats.volumetry_annual_consolidated
              (insert_date, fk_source, year, files, bytes, mb, gb, rate_files, rate_bytes)
            WITH base AS (
              SELECT fk_source, ano, file_count, total_bytes
              FROM data_lake_stats.volumetry
              WHERE insert_date = :dt
                AND ano IS NOT NULL
            ),
            agg AS (
              SELECT
                fk_source,
                ano,
                SUM(file_count)  AS files,
                SUM(total_bytes) AS bytes
              FROM base
              GROUP BY fk_source, ano
            )
            SELECT
              :dt AS insert_date,
              fk_source,
              ano AS year,
              files,
              bytes,
              ROUND(bytes / 1024.0^2, 2) AS mb,
              ROUND(bytes / 1024.0^3, 2) AS gb,
              ROUND(
                (files - LAG(files) OVER (PARTITION BY fk_source ORDER BY ano))
                / NULLIF(LAG(files) OVER (PARTITION BY fk_source ORDER BY ano), 0) * 100.0
              , 2) AS rate_files,
              ROUND(
                (bytes - LAG(bytes) OVER (PARTITION BY fk_source ORDER BY ano))
                / NULLIF(LAG(bytes) OVER (PARTITION BY fk_source ORDER BY ano), 0) * 100.0
              , 2) AS rate_bytes
            FROM agg
            ORDER BY fk_source, ano;
            """
            execute_query(engine, sql_insert, params={"dt": last_dt}, logger=logger)

        logger.info(f"[ANALYSIS] OK: datalake_volumetry_annual_consolidated atualizado (insert_date={last_dt}).")

    finally:
        dispose_engine(engine, logger=logger)


with DAG(
    dag_id=DAG_ID,
    default_args=default_args,
    schedule_interval=None,
    catchup=False,
    tags=["dev", "governanca"],
) as dag:
    t_compute = PythonOperator(
        task_id="compute_volumetry",
        python_callable=compute_volumetry,
    )

    t_analysis_detailed = PythonOperator(
        task_id="print_layer_analysis",
        python_callable=print_layer_analysis,
    )

    t_analysis_consolidated = PythonOperator(
        task_id="print_annual_consolidated",
        python_callable=print_annual_consolidated,
    )

    t_annual_layer = PythonOperator(
        task_id="build_layer_analysis_table",
        python_callable=build_layer_analysis_table,
    )

    t_annual_consolidated = PythonOperator(
        task_id="build_annual_consolidated_table",
        python_callable=build_annual_consolidated_table,
    )

    t_compute >> t_analysis_detailed >> t_annual_layer >> t_analysis_consolidated >> t_annual_consolidated