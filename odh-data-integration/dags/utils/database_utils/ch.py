import re
import os
import time
import math
import logging
from typing import Any, Dict, List, Optional, Tuple, Union, TYPE_CHECKING
from urllib.parse import urlparse, parse_qs
import clickhouse_connect

if TYPE_CHECKING:
    from clickhouse_connect.driver.client import Client

_identifier_re = re.compile(r"^[a-zA-Z_][a-zA-Z0-9_]*$")

def _assert_safe_identifier(name: str) -> str:
    if not _identifier_re.match(name):
        raise ValueError(f"Identificador inválido para SQL: {name!r}")
    return name    

def create_clickhouse_client(
    host: str,
    port: int = 8123,
    database: Optional[str] = None,
    username: Optional[str] = None,
    password: Optional[str] = None,
    secure: bool = False,
    verify: Union[bool, str] = True,
    connect_timeout: int = 10,
    send_receive_timeout: int = 300,
    logger: Optional[logging.Logger] = None,
) -> "Client":
    try:
        client = clickhouse_connect.get_client(
            host=host,
            port=port,
            database=database,
            username=username,
            password=password,
            secure=secure,
            verify=verify,
            connect_timeout=connect_timeout,
            send_receive_timeout=send_receive_timeout,
        )
        (logger.info if logger else print)("Client ClickHouse criado com sucesso.")
        return client
    except Exception as e:
        msg = f"Erro ao criar client ClickHouse: {e}"
        (logger.error if logger else print)(f"[ERROR] {msg}")
        raise RuntimeError(msg)

def _fmt_gib(x: int) -> str:
    try:
        return f"{(x or 0) / (1024**3):6.2f} GiB"
    except Exception:
        return "  n/a  GiB"

def _fmt_pct(x: float) -> str:
    try:
        return f"{(x or 0.0)*100:5.1f}%"
    except Exception:
        return "  n/a%"

def _clamp01(x: float) -> float:
    try:
        if x is None:
            return 0.0
        x = float(x)
        if x < 0.0:
            return 0.0
        if x > 1.0:
            return 1.0
        return x
    except Exception:
        return 0.0

def _is_finite(x) -> bool:
    try:
        return x is not None and math.isfinite(float(x))
    except Exception:
        return False

def wait_for_clickhouse_health(
    ch_client,
    max_global_merges: int = 0,
    max_memory_usage_pct: float = 0.40,
    wait_s: int = 10,
    retry_s: int = 5,
):
    query = """
    SELECT
        (SELECT count() FROM system.merges) as global_merges,
        (SELECT value FROM system.asynchronous_metrics WHERE metric = 'OSMemoryTotal') as os_total,
        (SELECT value FROM system.asynchronous_metrics WHERE metric = 'OSMemoryAvailable') as os_avail,
        (SELECT value FROM system.metrics WHERE metric = 'MemoryTracking') as ch_used,
        (SELECT count() FROM system.processes) as active_queries
    """

    while True:
        try:
            merges, os_total, os_avail, ch_used, active_q = ch_client.query(query).result_rows[0]

            merges = int(merges or 0)
            os_total = int(os_total or 0)
            os_avail = int(os_avail or 0)
            ch_used = int(ch_used or 0)
            active_q = int(active_q or 0)

            os_ok = (os_total > 0) and (os_avail >= 0) and (os_avail <= os_total)

            if not os_ok:
                print(
                    "[CH-HEALTH] "
                    f"Merges={merges:>3d}/{max_global_merges:<3d} | "
                    f"CH_Used={_fmt_gib(max(ch_used, 0))} | "
                    f"OS_Avail={_fmt_gib(max(os_avail, 0))} | "
                    f"RAM=  n/a%/{_fmt_pct(max_memory_usage_pct)} | "
                    f"Queries={active_q:>2d}"
                )
                print(
                    "[WARN] Métricas de RAM inválidas -> "
                    f"os_total={os_total} os_avail={os_avail} (avail<=total esperado) | "
                    f"retry={retry_s}s"
                )
                time.sleep(retry_s)
                continue

            host_used_pct = 1.0 - (os_avail / os_total)
            host_used_pct = _clamp01(host_used_pct)

            ch_pct = _clamp01((ch_used / os_total) if (os_total > 0 and ch_used >= 0) else 0.0)

            print(
                "[CH-HEALTH] "
                f"Merges={merges:>3d}/{max_global_merges:<3d} | "
                f"CH_Used={_fmt_gib(max(ch_used, 0))} | "
                f"OS_Avail={_fmt_gib(os_avail)} | "
                f"RAM={_fmt_pct(host_used_pct)}/{_fmt_pct(max_memory_usage_pct)} | "
                f"CH%={_fmt_pct(ch_pct)} | "
                f"Queries={active_q:>2d}"
            )

            merges_ok = merges <= max_global_merges
            ram_ok = host_used_pct <= max_memory_usage_pct

            if merges_ok and ram_ok:
                print(
                    "[CH-HEALTH] OK -> iniciando escrita "
                    f"(merges={merges}, ram={_fmt_pct(host_used_pct)}, ch={_fmt_pct(ch_pct)}, queries={active_q})"
                )
                return

            print(
                "[WAIT] ClickHouse sobrecarregado -> "
                f"Merges={merges} (lim={max_global_merges}) | "
                f"RAM={_fmt_pct(host_used_pct)} (lim={_fmt_pct(max_memory_usage_pct)}) | "
                f"sleep={wait_s}s"
            )
            time.sleep(wait_s)

        except Exception as e:
            print(f"[WARN] Falha no healthcheck: {type(e).__name__}: {e} | retry={retry_s}s")
            time.sleep(retry_s)

def wait_mutations_done(
    clickhouse_client,
    db: str,
    table: str,
    timeout_s: int = 600,
    poll_s: int = 5,
    logger: Optional[logging.Logger] = None,
) -> None:
    t0 = time.time()
    q = f"""
    SELECT
      count()
    FROM system.mutations
    WHERE database = '{db}'
      AND table = '{table}'
      AND is_done = 0
    """

    while True:
        try:
            pending = int(clickhouse_client.query(q).result_rows[0][0] or 0)
        except Exception as e:
            (logger.warning if logger else print)(
                f"[WARN] Falha ao consultar system.mutations: {type(e).__name__}: {e}"
            )
            pending = None

        if pending == 0:
            (logger.info if logger else print)(
                f"[INFO] Mutations finalizadas em {db}.{table}."
            )
            return

        if time.time() - t0 > timeout_s:
            (logger.warning if logger else print)(
                f"[WARN] Timeout aguardando mutations em {db}.{table} "
                f"(> {timeout_s}s). Continuando mesmo assim."
            )
            return

        (logger.info if logger else print)(
            f"[INFO] Mutations pendentes em {db}.{table}: {pending}. Aguardando {poll_s}s..."
        )
        time.sleep(poll_s)

def create_clickhouse_client_from_jdbc(jdbc_url: str):
    assert jdbc_url.startswith("jdbc:clickhouse://")

    url = jdbc_url.replace("jdbc:", "", 1)

    parsed = urlparse(url)
    params = parse_qs(parsed.query)

    return clickhouse_connect.get_client(
        host=parsed.hostname,
        port=parsed.port or 8123,
        database=parsed.path.lstrip("/"),
        username=params.get("user", [None])[0],
        password=params.get("password", [None])[0],
    )

def execute_command(
    client: "Client",
    query: str,
    params: Optional[Dict[str, Any]] = None,
    logger: Optional[logging.Logger] = None,
) -> Tuple[bool, Optional[str]]:
    try:
        client.command(query, parameters=params or {})
        (logger.info if logger else print)(f"ClickHouse command OK: {query}")
        return True, None
    except Exception as e:
        msg = f"Erro ao executar ClickHouse command: {e}"
        (logger.error if logger else print)(f"[ERROR] {msg}")
        return False, msg


def fetch_all(
    client: "Client",
    query: str,
    params: Optional[Dict[str, Any]] = None,
    logger: Optional[logging.Logger] = None,
    as_dict: bool = True,
) -> Tuple[bool, Optional[List[Dict[str, Any]]]]:
    try:
        res = client.query(query, parameters=params or {})
        if as_dict:
            rows = [dict(zip(res.column_names, r)) for r in res.result_rows]
        else:
            rows = res.result_rows
        (logger.info if logger else print)(f"ClickHouse fetch_all OK: {query}")
        return True, rows
    except Exception as e:
        msg = f"Erro ao executar ClickHouse fetch_all: {e}"
        (logger.error if logger else print)(f"[ERROR] {msg}")
        return False, None


def fetch_one(
    client: "Client",
    query: str,
    params: Optional[Dict[str, Any]] = None,
    logger: Optional[logging.Logger] = None,
) -> Tuple[bool, Optional[Dict[str, Any]]]:
    ok, rows = fetch_all(client, query, params=params, logger=logger, as_dict=True)
    if not ok or not rows:
        return ok, None
    return True, rows[0]


def close_client(client: "Client", logger: Optional[logging.Logger] = None) -> None:
    try:
        client.close()
        (logger.info if logger else print)("Client ClickHouse fechado com sucesso.")
    except Exception as e:
        (logger.error if logger else print)(f"[ERROR] Erro ao fechar client ClickHouse: {e}")


def get_existing_columns(
    client,
    table_name: str,
    db_name: str,
    logger=None,
) -> List[str]:
    _assert_safe_identifier(db_name)
    _assert_safe_identifier(table_name)

    table = table_name.lower()

    sql = """
    SELECT name
    FROM system.columns
    WHERE database = %(db)s
      AND table = %(tbl)s
    ORDER BY position
    """

    ok, rows = fetch_all(
        client,
        sql,
        params={"db": db_name, "tbl": table},
        logger=logger,
        as_dict=True,
    )

    if not ok or not rows:
        return []

    return [str(r["name"]).lower() for r in rows if "name" in r and r["name"] is not None]   


def ensure_clickhouse_missing_columns_as_text(
    client,
    db_name: str,
    table_name: str,
    df_schema,
    extra_non_text_cols: Optional[Dict[str, str]] = None,
    make_nullable: bool = True,
    chunk_size: int = 300,
    delay_ms: int = 50, 
) -> List[str]:

    _assert_safe_identifier(db_name)
    _assert_safe_identifier(table_name)

    table = table_name.lower()

    existing_cols = get_existing_columns(client, table, db_name)
    existing_names = {c.lower() for c in existing_cols}

    forced_types = {k.lower(): v for k, v in (extra_non_text_cols or {}).items()}

    df_cols_lower = [f.name.lower() for f in df_schema.fields]

    to_add: List[tuple[str, str]] = []

    for col in df_cols_lower:
        if col in existing_names:
            continue

        _assert_safe_identifier(col)

        ch_type = forced_types.get(
            col,
            "Nullable(String)" if make_nullable else "String"
        )

        to_add.append((col, ch_type))
        existing_names.add(col)

    if not to_add:
        return []

    added_columns: List[str] = []
    total_chunks = (len(to_add) + chunk_size - 1) // chunk_size

    for chunk_index in range(total_chunks):
        start = chunk_index * chunk_size
        end = start + chunk_size
        chunk = to_add[start:end]

        add_clauses = ", ".join(
            f"ADD COLUMN IF NOT EXISTS {col} {ch_type}"
            for col, ch_type in chunk
        )

        alter_sql = f"ALTER TABLE {db_name}.{table} {add_clauses}"
        client.command(alter_sql)

        added_columns.extend(col for col, _ in chunk)

        if delay_ms > 0 and chunk_index < total_chunks - 1:
            time.sleep(delay_ms / 1000.0)

    return added_columns


def dispose_clickhouse_client(client):
    try:
        if client is not None and hasattr(client, "close"):
            client.close()
    except Exception as e:
        print(f"[WARN] Falha ao fechar clickhouse client: {e}")

def ensure_clickhouse_table_exists(
    client,
    db_name: str,
    table_name: str,
    engine: str = "MergeTree()",
    order_by: str = "standard_id",
    columns: dict = None
) -> None:
    if not columns:
        columns = {"standard_id": "Int64"}

    columns_def = ",\n            ".join([f"{col} {typ}" for col, typ in columns.items()])
    
    sql = f"""
        CREATE TABLE IF NOT EXISTS {db_name}.{table_name} (
            {columns_def}
        ) ENGINE = {engine}"""

    cols_lower = [k.lower() for k in columns.keys()]
    
    if "standard_id" in cols_lower:
        sql += "\n        PARTITION BY standard_id"
        
        if not order_by:
            order_by = "standard_id"

    if order_by:
        sql += f"\n        ORDER BY ({order_by})"
    else:
        sql += "\n        ORDER BY tuple()"

    try:
        client.command(sql)
        print(f"[INFO] Estrutura garantida para {db_name}.{table_name}")
    except Exception as e:
        print(f"[ERRO] Falha ao criar tabela {db_name}.{table_name}: {e}")
        raise e


def get_insert_partition_func(
    table_name: str,
    batch_size: int,
    column_names: list,
    settings: dict = None
):
    def insert_partition(iterator):
        client = clickhouse_connect.get_client(
            host=os.getenv('CLICKHOUSE_HOST'),
            port=int(os.getenv('CLICKHOUSE_PORT')),
            username=os.getenv('CLICKHOUSE_USER'),
            password=os.getenv('CLICKHOUSE_PASSWORD'),
            database=os.getenv('CLICKHOUSE_DB')
        )

        insert_kwargs = {"settings": settings} if settings else {}

        try:
            batch = []
            for row in iterator:
                batch.append([getattr(row, col) for col in column_names])

                if len(batch) >= batch_size:
                    try:
                        client.insert(table_name, batch, column_names=column_names, **insert_kwargs)
                        batch = []
                    except Exception as e:
                        raise RuntimeError(
                            f"[ERRO] Falha ao inserir batch de {len(batch)} linhas "
                            f"na tabela '{table_name}': {e}"
                        ) from e

            if batch:
                try:
                    client.insert(table_name, batch, column_names=column_names, **insert_kwargs)
                except Exception as e:
                    raise RuntimeError(
                        f"[ERRO] Falha ao inserir batch final de {len(batch)} linhas "
                        f"na tabela '{table_name}': {e}"
                    ) from e
        finally:
            client.close()

    return insert_partition

def optimize_table(ch_client, db_name: str, table_name: str, reason: str = "") -> None:
    label = f" ({reason})" if reason else ""
    print(f"[OPTIMIZE] Iniciando merge{label}...")
    _client = None
    try:
        _client = ch_client
        _client.command(f"OPTIMIZE TABLE {db_name}.{table_name}")
        print("[OPTIMIZE] Merge concluído.")
    except Exception as e:
        print(f"[OPTIMIZE] Aviso: {e} — merge pode estar rodando em background.")