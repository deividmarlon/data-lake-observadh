import os
import re
import math
import psutil
import json
import urllib.request
import urllib.error
from typing import Tuple, Optional


def _parse_cpuset_list(s: str) -> int:
    total = 0
    for part in s.split(","):
        part = part.strip()
        if not part:
            continue
        if "-" in part:
            a, b = part.split("-", 1)
            total += int(b) - int(a) + 1
        else:
            total += 1
    return total

def _get_cluster_resources_from_master(master_ui_url="http://spark-master:8081/json/") -> Tuple[Optional[float], Optional[float]]:
    try:
        url = os.environ.get("SPARK_MASTER_UI_URL", master_ui_url)
        
        with urllib.request.urlopen(url, timeout=5) as response:
            if response.status == 200:
                data_str = response.read().decode('utf-8')
                data_json = json.loads(data_str)
                
                total_cpus = float(data_json['cores'])
                total_mem_mb = float(data_json['memory'])
                total_mem_gb = total_mem_mb / 1024.0
                
                if total_cpus > 0 and total_mem_gb > 0:
                    print(f"[INFO] AutoTune: Sucesso! Spark Master ({url}) reportou:")
                    print(f"[INFO] AutoTune: → CPUs Totais do Cluster: {total_cpus}")
                    print(f"[INFO] AutoTune: → Memória Total do Cluster: {round(total_mem_gb, 2)} GB")
                    return total_cpus, total_mem_gb
            else:
                print(f"[WARN] AutoTune: Spark Master UI ({url}) respondeu com status {response.status}")

    except urllib.error.URLError as e:
        print(f"[WARN] AutoTune: Falha ao conectar ao Spark Master UI ({url}). Rede inacessível? (Erro: {e.reason})")
    except Exception as e:
        print(f"[WARN] AutoTune: Erro inesperado ao consultar Spark Master ({url}). (Erro: {e})")

    return None, None

def _get_local_container_resources() -> Tuple[float, float]:
    print("[WARN] AutoTune: Fallback! Medindo recursos do container 'Driver' (local)...")
    
    cpuset_limit = None
    for p in ["/sys/fs/cgroup/cpuset/cpuset.cpus", "/sys/fs/cgroup/cpuset.cpus"]:
        if os.path.exists(p):
            try:
                raw = open(p).read().strip()
                if raw:
                    cpus = _parse_cpuset_list(raw)
                    if cpus > 0: cpuset_limit = cpus
            except Exception: pass
            break

    cg2_limit = None
    if os.path.exists("/sys/fs/cgroup/cpu.max"):
        try:
            quota, period = open("/sys/fs/cgroup/cpu.max").read().strip().split()
            if quota != "max": cg2_limit = float(quota) / float(period)
        except Exception: pass

    cg1_limit = None
    q_path = "/sys/fs/cgroup/cpu/cpu.cfs_quota_us"
    p_path = "/sys/fs/cgroup/cpu/cpu.cfs_period_us"
    if os.path.exists(q_path) and os.path.exists(p_path):
        try:
            quota = int(open(q_path).read().strip())
            period = int(open(p_path).read().strip())
            if quota > 0 and period > 0: cg1_limit = float(quota) / float(period)
        except Exception: pass

    host_cpus = os.cpu_count() or 1
    candidates = [x for x in [cpuset_limit, cg2_limit, cg1_limit, host_cpus] if x]
    eff_cpus = max(1.0, min(candidates) if candidates else 1)
    
    eff_mem_gb = None
    for p in ["/sys/fs/cgroup/memory.max"]:
        if os.path.exists(p):
            try:
                raw = open(p).read().strip()
                if raw and raw != "max":
                    val = int(raw)
                    if val > 0: eff_mem_gb = val / (1024 ** 3)
            except Exception: pass
            if eff_mem_gb: break

    if not eff_mem_gb:
        for p in ["/sys/fs/cgroup/memory/memory.limit_in_bytes"]:
            if os.path.exists(p):
                try:
                    val = int(open(p).read().strip())
                    if 0 < val < 1e14: eff_mem_gb = val / (1024 ** 3)
                except Exception: pass
                if eff_mem_gb: break
    
    if not eff_mem_gb:
        eff_mem_gb = psutil.virtual_memory().total / (1024 ** 3)

    print(f"[WARN] AutoTune: Fallback (Driver) → CPUs: {eff_cpus} | Mem (GB): {round(eff_mem_gb, 2)}")
    return eff_cpus, eff_mem_gb

def get_recommended_num_workers(
    target_executor_cores: int = 2,
    reserve_system_mem_ratio: float = 0.10,
    overhead_ratio: float = 0.20,
    min_overhead_gb: float = 0.5,
    min_heap_gb: float = 2.0,
    hard_cap_instances: int | None = None,
) -> int:
    eff_cpus, eff_mem_gb = _get_cluster_resources_from_master()

    if eff_cpus is None or eff_mem_gb is None:
        eff_cpus, eff_mem_gb = _get_local_container_resources()

    usable_mem_gb       = eff_mem_gb * (1.0 - reserve_system_mem_ratio)
    cpu_based_instances = max(1, math.floor(eff_cpus / max(1, target_executor_cores)))
    instances           = cpu_based_instances

    while instances > 1:
        mem_per_exec_gb = usable_mem_gb / instances
        overhead_gb     = max(min_overhead_gb, mem_per_exec_gb * overhead_ratio)
        heap_gb         = mem_per_exec_gb - overhead_gb
        if heap_gb >= min_heap_gb:
            break
        instances -= 1

    if hard_cap_instances is not None:
        instances = min(instances, hard_cap_instances)

    num_workers = int(instances)
    print(f"[INFO] AutoTune: num_workers recomendado → {num_workers}")
    return num_workers


def get_spark_conf_auto_detected(
    target_executor_cores: int = 2,
    target_partition_mb: int = 128,
    reserve_system_mem_ratio: float = 0.10,
    overhead_ratio: float = 0.20,
    min_overhead_gb: float = 0.5,
    min_heap_gb: float = 2.0,
    hard_cap_instances: int | None = None,
    num_of_jobs: int = 1,
):
    
    eff_cpus, eff_mem_gb = _get_cluster_resources_from_master()
    
    if eff_cpus is None or eff_mem_gb is None:
        print("[WARN] AutoTune: Não foi possível obter recursos do Spark Master. Acionando fallback...")
        eff_cpus, eff_mem_gb = _get_local_container_resources() 

    if num_of_jobs > 1:
        print(f"[INFO] AutoTune: Ativando fair-share para {num_of_jobs} jobs simultâneos.")
        
        eff_cpus = eff_cpus / num_of_jobs
        eff_mem_gb = eff_mem_gb / num_of_jobs

        eff_cpus = max(1, int(math.ceil(eff_cpus)))
        eff_mem_gb = max(1, int(math.ceil(eff_mem_gb)))
            
    usable_mem_gb = eff_mem_gb * (1.0 - reserve_system_mem_ratio)

    cpu_based_instances = max(1, math.floor(eff_cpus / max(1, target_executor_cores)))

    instances = cpu_based_instances

    while instances > 1:
        mem_per_exec_gb = usable_mem_gb / instances
        overhead_gb = max(min_overhead_gb, mem_per_exec_gb * overhead_ratio)
        heap_gb = mem_per_exec_gb - overhead_gb
        if heap_gb >= min_heap_gb:
            break
        instances -= 1

    if instances == 1:
        mem_per_exec_gb = usable_mem_gb
        overhead_gb = max(min_overhead_gb, mem_per_exec_gb * overhead_ratio)
        heap_gb = max(min_heap_gb, mem_per_exec_gb - overhead_gb)
    else:
        mem_per_exec_gb = usable_mem_gb / instances
        overhead_gb = max(min_overhead_gb, mem_per_exec_gb * overhead_ratio)
        heap_gb = mem_per_exec_gb - overhead_gb

    heap_gb = max(1, math.floor(heap_gb))
    overhead_gb = max(1, math.ceil(overhead_gb))

    if hard_cap_instances is not None:
        instances = min(instances, hard_cap_instances)



    conf = {
        "spark.executor.instances": str(instances),
        "spark.executor.cores": str(max(1, int(target_executor_cores))),
        "spark.executor.memory": f"{heap_gb}g",
        "spark.executor.memoryOverhead": f"{overhead_gb}g",
        "spark.sql.files.maxPartitionBytes": str(target_partition_mb * 1024 * 1024),
        "spark.network.timeout": "800s",
        "spark.executor.heartbeatInterval": "60s",
        "num_workers": instances,
    }

    driver_heap_gb = max(4, heap_gb + 1)
    driver_overhead_gb = max(2, overhead_gb)

    conf.update({
        "spark.driver.memory": f"{driver_heap_gb}g",
        "spark.driver.memoryOverhead": f"{driver_overhead_gb}g",
        "spark.driver.extraJavaOptions": "-XX:+UseG1GC -XX:InitiatingHeapOccupancyPercent=35",
    })

    return conf

