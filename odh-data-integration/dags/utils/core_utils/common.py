import re
import unicodedata

from functools import reduce
from pyspark.sql import functions as F
from pyspark.sql.types import StringType

from utils.cloud_utils import get_cloud_client

from utils.database_utils.alch import create_db_engine

from utils.database_utils.ch import create_clickhouse_client

def get_clients(cloud_configs, database_config):

    cloud_client = get_cloud_client(
        url = cloud_configs['url'],
        access_key = cloud_configs['access_key'],
        secret_key = cloud_configs['secret_key'],
        client_type = cloud_configs['client_type'],
        secure = cloud_configs['secure']
    )

    conn_str = database_config['conn_str']

    database_client = create_db_engine(conn_str)

    return cloud_client, database_client

def _build_cloud_client(cloud_configs):
    return get_cloud_client(
        url=cloud_configs["url"],
        access_key=cloud_configs["access_key"],
        secret_key=cloud_configs["secret_key"],
        client_type=cloud_configs["client_type"],
        secure=cloud_configs["secure"],
    )


def _build_database_control_client(database_configs):
    return create_db_engine(database_configs["conn_str"])


def _build_clickhouse_client(database_configs):
    return create_clickhouse_client(
        host=database_configs["ch_host"],
        port=database_configs["ch_port"],
        database=database_configs["ch_db"],
        username=database_configs["ch_user"],
        password=database_configs["ch_password"],
    )


def get_layer_clients(layer, cloud_configs, database_configs):
    layer = layer.lower().strip()

    cloud_client = _build_cloud_client(cloud_configs)
    database_control_client = _build_database_control_client(database_configs)

    dispatch = {
        "raw": lambda: (cloud_client, database_control_client),
        "standard": lambda: (cloud_client, database_control_client),
        "clean": lambda: (
            cloud_client,
            database_control_client,
            _build_clickhouse_client(database_configs),
        ),
    }

    if layer not in dispatch:
        raise ValueError(
            f"Camada inválida: {layer}. Use 'raw', 'standard' ou 'clean'."
        )

    return dispatch[layer]()

def apply_default_treatments(df, decode_html=False):

    if not df.columns:
        print("[WARN] DataFrame sem colunas.")
        return df

    string_cols = [
        field.name
        for field in df.schema.fields
        if isinstance(field.dataType, StringType)
    ]

    def filter_at_least_one_valid(df):
        not_null_parts = []
        for field in df.schema.fields:
            c = f"`{field.name}`"
            if isinstance(field.dataType, StringType):
                not_null_parts.append(f"({c} IS NOT NULL AND length({c}) > 0)")
            else:
                not_null_parts.append(f"{c} IS NOT NULL")

        if not not_null_parts:
            return df

        at_least_one_valid = " OR ".join(not_null_parts)
        return df.filter(at_least_one_valid)

    def dedup_by_hash(df):
        return df.withColumn(
            "_row_hash",
            F.sha2(F.concat_ws("||", *[F.coalesce(F.col(c).cast("string"), F.lit("__NULL__")) for c in df.columns]), 256)
        ).dropDuplicates(["_row_hash"]).drop("_row_hash")

    if not string_cols:
        df = filter_at_least_one_valid(df)
        return dedup_by_hash(df)

    null_literals = ["na", "n/a", "null", "none", ".", "-"]

    cleanup_rules = [
        (r"[\x00-\x1F\x7F]", ""),
        (r"\s{2,}", " "),
    ]

    if decode_html:
        cleanup_rules.extend([
            ("&amp;", "&"),
            ("&lt;", "<"),
            ("&gt;", ">"),
            ("&quot;", '"'),
            ("&#39;", "'"),
            ("&nbsp;", " "),
        ])

    def build_clean_expr(col_name: str):
        expr = F.col(col_name)

        for pattern, replacement in cleanup_rules:
            expr = F.regexp_replace(expr, pattern, replacement)

        expr = F.trim(expr)

        expr_lower = F.lower(expr)
        expr = (
            F.when(expr.rlike(r"^\*+$"), None)
             .when(expr == "", None)
             .when(expr_lower.isin(null_literals), None)
             .otherwise(expr)
        )

        return expr

    projected_cols = []
    cleaned_string_exprs = {}

    for field in df.schema.fields:
        c = field.name
        if c in string_cols:
            clean_expr = build_clean_expr(c)
            cleaned_string_exprs[c] = clean_expr
            projected_cols.append(clean_expr.alias(c))
        else:
            projected_cols.append(F.col(c))

    df = df.select(*projected_cols)

    df = filter_at_least_one_valid(df)

    df = dedup_by_hash(df)

    return df

def apply_default_sanitize_header(df):

    def normalize(col_name: str) -> str:
        col_name = unicodedata.normalize("NFKD", col_name)
        col_name = "".join(c for c in col_name if not unicodedata.combining(c))
        col_name = col_name.replace('"', "").replace("'", "")
        col_name = col_name.strip()
        
        col_name = re.sub(r"[^0-9a-zA-Z]+", "_", col_name)
        col_name = col_name.lower()
        col_name = re.sub(r"_+", "_", col_name)
        col_name = col_name.strip("_")
        
        if not col_name:
            col_name = "unnamed"
            
        if col_name[0].isdigit():
            col_name = f"c_{col_name}"
            
        return col_name

    used = set()
    new_columns = []
    
    for old in df.columns:
        new = normalize(old)
        if new in used:
            i = 2
            candidate = f"{new}_{i}"
            while candidate in used:
                i += 1
                candidate = f"{new}_{i}"
            new = candidate
        used.add(new)
        new_columns.append(F.col(f"`{old}`").alias(new))

    return df.select(*new_columns)

def apply_default_sanitize_file_path(path_string):

    if not path_string:
        return "undefined_path"

    path_string = unicodedata.normalize("NFKD", path_string)
    path_string = "".join(c for c in path_string if not unicodedata.combining(c))

    path_string = path_string.lower()

    path_string = path_string.replace(" ", "_")

    path_string = re.sub(r"[^a-z0-9_./-]", "", path_string)
    
    path_string = path_string.replace("..", ".")

    path_string = re.sub(r"_+", "_", path_string)
    path_string = re.sub(r"/+", "/", path_string)
    
    segments = [s.strip("_-") for s in path_string.split("/")]
    path_string = "/".join(segments)

    return path_string.strip("/")