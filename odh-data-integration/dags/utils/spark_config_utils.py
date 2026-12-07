from __future__ import annotations

import os
from copy import deepcopy
from typing import Dict, Optional, Iterable, Union, Any

from utils.spark_autotune_utils import get_spark_conf_auto_detected


STANDARD_PACKAGES = [
    "org.postgresql:postgresql:42.5.4",
]

CLEAN_PACKAGES = [
    "org.postgresql:postgresql:42.5.4",
    "com.clickhouse:clickhouse-jdbc:0.6.4",
    "org.apache.hadoop:hadoop-aws:3.3.4",
    "com.amazonaws:aws-java-sdk-bundle:1.12.262"
]

SPARK_DEFAULTS: Dict[str, str] = {
    "spark.task.maxFailures": "1",
}

S3A_DEFAULT_CONF: Dict[str, str] = {
    "spark.hadoop.fs.s3a.connection.timeout": "60000",
    "spark.hadoop.fs.s3a.connection.establish.timeout": "30000",
    "spark.hadoop.fs.s3a.socket.timeout": "120000",
    "spark.hadoop.fs.s3a.connection.request.timeout": "120000",   
    "spark.hadoop.fs.s3a.attempts.maximum": "5",
    "spark.hadoop.fs.s3a.threads.keepalivetime": "60000",
    "spark.hadoop.fs.s3a.connection.ttl": "300000",
    "spark.hadoop.fs.s3a.assumed.role.session.duration": "1800000",
    "spark.hadoop.fs.s3a.multipart.purge.age": "86400000",
    "spark.hadoop.fs.s3a.retry.interval": "500",
    "spark.hadoop.fs.s3a.retry.throttle.interval": "100",
    "spark.hadoop.fs.s3a.path.style.access": "true",
    "spark.hadoop.fs.s3a.impl": "org.apache.hadoop.fs.s3a.S3AFileSystem",
    "spark.hadoop.fs.s3a.connection.ssl.enabled": "false",
    "spark.hadoop.fs.s3a.aws.credentials.provider": "org.apache.hadoop.fs.s3a.SimpleAWSCredentialsProvider"    
}

SPARK_JARS_DIR = "/opt/spark-jars"

LOCAL_JARS: Dict[str, list] = {
    "org.postgresql:postgresql:42.5.4": [
        "postgresql-42.5.4.jar",
        "checker-qual-3.5.0.jar",
    ],
    "com.clickhouse:clickhouse-jdbc:0.6.4": [
        "clickhouse-jdbc-0.6.4.jar",
    ],
    "org.apache.hadoop:hadoop-aws:3.3.4": [
        "hadoop-aws-3.3.4.jar",
        "wildfly-openssl-1.0.7.Final.jar",
    ],
    "com.amazonaws:aws-java-sdk-bundle:1.12.262": [
        "aws-java-sdk-bundle-1.12.262.jar",
    ],
}

def _normalize_packages(pkgs: Union[str, Iterable[str], None]) -> str:
    if not pkgs:
        return ""

    if isinstance(pkgs, str):
        parts = [p.strip() for p in pkgs.split(",")]
    else:
        parts = [str(p).strip() for p in pkgs]

    parts = [p for p in parts if p]
    return ",".join(parts)


def _split_packages(pkgs: Union[str, Iterable[str]]) -> list[str]:
    if isinstance(pkgs, str):
        return [p.strip() for p in pkgs.split(",") if p.strip()]
    return [str(p).strip() for p in pkgs if str(p).strip()]


def _dedupe_keep_order(items: Iterable[str]) -> list[str]:
    seen = set()
    out: list[str] = []
    for x in items:
        if x not in seen:
            seen.add(x)
            out.append(x)
    return out


def _apply_package_ops(
    base: Iterable[str],
    add: Union[str, Iterable[str], None],
    remove: Union[str, Iterable[str], None],
) -> list[str]:
    result = _dedupe_keep_order([str(p).strip() for p in base if str(p).strip()])

    if add:
        for p in _split_packages(add):
            if p not in result:
                result.append(p)

    if remove:
        to_remove = set(_split_packages(remove))
        result = [p for p in result if p not in to_remove]

    return result


def _merge(base: Dict[str, str], extra: Optional[Dict[str, Any]]) -> Dict[str, str]:
    out = deepcopy(base)
    if extra:
        out.update({k: str(v) for k, v in extra.items()})
    return out

def _print_conf(conf: Dict[str, str], *, title: str = "Spark Conf Final") -> None:
    print(f"\n[INFO] {title}")
    print("[INFO] ----------------------------------------")
    for k in sorted(conf.keys()):
        print(f"[INFO] {k} = {conf[k]}")
    print("[INFO] ----------------------------------------\n")

def _build_s3a_conf_from_cloud_configs(
    cloud_configs: Optional[Dict[str, Any]],
    *,
    force_http: bool = True,
) -> Dict[str, str]:
    if not cloud_configs:
        return {}

    url = str(cloud_configs.get("url", "")).strip()
    access_key = cloud_configs.get("access_key")
    secret_key = cloud_configs.get("secret_key")
    secure = cloud_configs.get("secure", False)

    if url and not (url.startswith("http://") or url.startswith("https://")):
        if force_http:
            url = f"http://{url}"
        else:
            url = f"{'https' if secure else 'http'}://{url}"

    conf: Dict[str, str] = {
        "spark.hadoop.fs.s3a.endpoint": url,
        "spark.hadoop.fs.s3a.access.key": str(access_key) if access_key is not None else "",
        "spark.hadoop.fs.s3a.secret.key": str(secret_key) if secret_key is not None else "",
    }

    return {k: v for k, v in conf.items() if v}

def _build_clickhouse_executor_env_from_db_configs(
    base_db_configs: Optional[Dict[str, Any]],
) -> Dict[str, str]:
    if not base_db_configs:
        return {}

    mapping = {
        "spark.executorEnv.CLICKHOUSE_HOST": base_db_configs.get("host"),
        "spark.executorEnv.CLICKHOUSE_PORT": base_db_configs.get("port"),
        "spark.executorEnv.CLICKHOUSE_USER": base_db_configs.get("user"),
        "spark.executorEnv.CLICKHOUSE_PASSWORD": base_db_configs.get("password"),
        "spark.executorEnv.CLICKHOUSE_DB": base_db_configs.get("db"),
    }

    return {
        k: str(v)
        for k, v in mapping.items()
        if v is not None and str(v).strip() != ""
    }

def get_jars_conf(packages: Union[str, Iterable[str], None]) -> Dict[str, str]:
    local: list[str] = []
    remote: list[str] = []
    for p in _split_packages(packages or []):
        if p in LOCAL_JARS:
            local.extend(f"{SPARK_JARS_DIR}/{jar}" for jar in LOCAL_JARS[p])
        else:
            remote.append(p)

    local = _dedupe_keep_order(local)

    if local and os.path.isdir(SPARK_JARS_DIR):
        missing = [j for j in local if not os.path.isfile(j)]
        if missing:
            print(f"[WARN] JARs ausentes em {SPARK_JARS_DIR} (veja o guia): {missing}")

    conf: Dict[str, str] = {}
    if local:
        conf["spark.jars"] = ",".join(local)
    if remote:
        conf["spark.jars.packages"] = _normalize_packages(remote)
    return conf

def get_standard_layer_conf(
    *,
    add_packages: Union[str, Iterable[str], None] = None,
    remove_packages: Union[str, Iterable[str], None] = None,
    overrides: Optional[Dict[str, Any]] = None,
) -> Dict[str, str]:
    auto_conf = get_spark_conf_auto_detected()

    pkgs = _apply_package_ops(
        base=STANDARD_PACKAGES,
        add=add_packages,
        remove=remove_packages,
    )

    layer_conf = {
        **get_jars_conf(pkgs),
        **SPARK_DEFAULTS,
    }

    conf = _merge(auto_conf, layer_conf)

    if overrides:
        conf.update({k: str(v) for k, v in overrides.items()})

    return conf


def get_clean_layer_conf(
    *,
    cloud_configs: Optional[Dict[str, Any]] = None,
    base_db_configs: Optional[Dict[str, Any]] = None,
    add_packages: Union[str, Iterable[str], None] = None,
    remove_packages: Union[str, Iterable[str], None] = None,
    s3a_overrides: Optional[Dict[str, Any]] = None,
    overrides: Optional[Dict[str, Any]] = None,
) -> Dict[str, str]:
    auto_conf = get_spark_conf_auto_detected()

    pkgs = _apply_package_ops(
        base=CLEAN_PACKAGES,
        add=add_packages,
        remove=remove_packages,
    )

    s3a_from_cloud = _build_s3a_conf_from_cloud_configs(cloud_configs)

    clickhouse_executor_env = _build_clickhouse_executor_env_from_db_configs(base_db_configs)

    layer_conf: Dict[str, Any] = {
        **get_jars_conf(pkgs),
        **s3a_from_cloud,
        **clickhouse_executor_env,
        **S3A_DEFAULT_CONF,
        **SPARK_DEFAULTS,
    }

    if s3a_overrides:
        layer_conf.update({k: str(v) for k, v in s3a_overrides.items()})

    conf = _merge(auto_conf, layer_conf)

    if overrides:
        conf.update({k: str(v) for k, v in overrides.items()})

    return conf

