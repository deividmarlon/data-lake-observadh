import os
import re
import json
from typing import Any, Dict, List, Optional

REPORTS_DIR = "/opt/shared/relatorios"

SUCESSO = "Sucesso"
PARCIAL = "Sucesso parcial"
FALHA = "Falha"

NOTE_MAX_CHARS = 1000
NOTE_SEP = " — "
ERROR_MAX_CHARS = 200


class LayerRunReport:

    def __init__(self, layer: str, total: int = 0):
        self.layer = layer
        self.total = total
        self.processed = 0
        self.failures: List[Dict[str, str]] = []

    def add_success(self) -> None:
        self.processed += 1

    def add_failure(self, file: str, error: Any) -> None:
        if isinstance(error, BaseException):
            error = f"{type(error).__name__}: {error}"
        self.failures.append({"file": str(file), "error": _short(str(error))})

    def to_dict(self) -> Dict[str, Any]:
        return {
            "layer": self.layer,
            "total": self.total,
            "processed": self.processed,
            "failures": self.failures,
        }


def _short(text: str, limit: int = ERROR_MAX_CHARS) -> str:
    text = " ".join(text.split())
    return text if len(text) <= limit else text[: limit - 1] + "…"


def report_path(dag_id: str, run_id: str, reports_dir: Optional[str] = None,
                part: Optional[Any] = None) -> str:
    reports_dir = reports_dir or REPORTS_DIR
    safe_run_id = re.sub(r"[^A-Za-z0-9_.-]", "_", run_id)
    suffix = "" if part is None else f"__chunk_{part}"
    return os.path.join(reports_dir, dag_id, f"{safe_run_id}{suffix}.json")


def write_report(dag_id: str, run_id: str, report: LayerRunReport,
                 reports_dir: Optional[str] = None, part: Optional[Any] = None) -> str:
    path = report_path(dag_id, run_id, reports_dir, part)
    os.makedirs(os.path.dirname(path), exist_ok=True)
    tmp = f"{path}.tmp"
    with open(tmp, "w", encoding="utf-8") as f:
        json.dump(report.to_dict(), f, ensure_ascii=False, indent=2)
    os.replace(tmp, path)
    print(f"[RELATORIO] {report.processed}/{report.total} processados, "
          f"{len(report.failures)} falhas -> {path}")
    return path


def read_report(dag_id: str, run_id: str,
                reports_dir: Optional[str] = None, part: Optional[Any] = None) -> Optional[Dict[str, Any]]:
    path = report_path(dag_id, run_id, reports_dir, part)
    if not os.path.exists(path):
        return None
    with open(path, "r", encoding="utf-8") as f:
        return json.load(f)


def merge_reports(layer: str, reports: List[Optional[Dict[str, Any]]]) -> Dict[str, Any]:
    merged = {"layer": layer, "total": 0, "processed": 0, "failures": []}
    for r in reports:
        if not r:
            continue
        merged["total"] += int(r.get("total", 0))
        merged["processed"] += int(r.get("processed", 0))
        merged["failures"].extend(r.get("failures", []))
    return merged


def classify(failed_tasks: List[str], report: Optional[Dict[str, Any]]) -> str:
    if failed_tasks or report is None:
        return FALHA
    if report.get("failures"):
        return PARCIAL
    return SUCESSO


def build_note(outcome: str, report: Optional[Dict[str, Any]],
               failed_tasks: Optional[List[str]] = None) -> str:
    failures = (report or {}).get("failures", [])
    total = (report or {}).get("total", 0)

    if outcome == SUCESSO:
        title = f"{SUCESSO}: {total} de {total} arquivos processados"
        return title

    if outcome == PARCIAL:
        title = f"{PARCIAL}: {len(failures)} de {total} arquivos falharam"
    else:
        tasks = ", ".join(failed_tasks or []) or "relatório de execução não encontrado"
        title = f"{FALHA}: a etapa não concluiu ({tasks})"
        if failures:
            title += f"; além disso {len(failures)} arquivos falharam"

    return _with_file_list(title, failures)


def _with_file_list(title: str, failures: List[Dict[str, str]]) -> str:
    if not failures:
        return title
    suffix_tpl = "… (+{n}; lista completa no log de avaliar_resultado)"
    text = title + NOTE_SEP
    for i, f in enumerate(failures):
        item = f"{os.path.basename(f['file'])} ({f['error']})"
        sep = "" if i == 0 else "; "
        remaining = len(failures) - i
        reserve = len(suffix_tpl.format(n=remaining))
        if len(text) + len(sep) + len(item) + reserve > NOTE_MAX_CHARS:
            return text + suffix_tpl.format(n=remaining)
        text += sep + item
    return text


def note_title(note: Optional[str]) -> str:
    return (note or "").split(NOTE_SEP, 1)[0]


_FAILED_STATES = {"failed", "upstream_failed"}


def _load_note_user_model() -> None:
    try:
        import airflow.providers.fab.auth_manager.models
    except ImportError:
        try:
            import airflow.auth.managers.fab.models
        except ImportError:
            pass


def set_dag_run_note(dag_id: str, run_id: str, text: str) -> None:
    from airflow.models.dagrun import DagRun
    from airflow.utils.session import create_session

    _load_note_user_model()
    with create_session() as session:
        dag_run = (
            session.query(DagRun)
            .filter(DagRun.dag_id == dag_id, DagRun.run_id == run_id)
            .one()
        )
        dag_run.note = text[:NOTE_MAX_CHARS]


def get_dag_run_info(dag_id: str, run_id: str) -> Optional[Dict[str, Any]]:
    from airflow.models.dagrun import DagRun
    from airflow.utils.session import create_session

    _load_note_user_model()
    with create_session() as session:
        dag_run = (
            session.query(DagRun)
            .filter(DagRun.dag_id == dag_id, DagRun.run_id == run_id)
            .one_or_none()
        )
        if dag_run is None:
            return None
        return {"state": dag_run.state, "note": dag_run.note}


def _failed_tasks_in_run(context) -> List[str]:
    me = context["ti"].task_id
    by_state = {"failed": [], "upstream_failed": []}
    for ti in context["dag_run"].get_task_instances():
        if ti.task_id == me or ti.state not in _FAILED_STATES:
            continue
        name = ti.task_id if ti.map_index < 0 else f"{ti.task_id}[{ti.map_index}]"
        by_state[ti.state].append(name)
    return sorted(by_state["failed"] or by_state["upstream_failed"])


def _conclude(context, failed_tasks: List[str], report: Optional[Dict[str, Any]]) -> Dict[str, Any]:
    from airflow.exceptions import AirflowFailException

    dag_run = context["dag_run"]
    outcome = classify(failed_tasks, report)
    note = build_note(outcome, report, failed_tasks)

    print(f"[AVALIACAO] Desfecho: {outcome}")
    if report is not None:
        print(f"[AVALIACAO] Total: {report['total']} | Processados: {report['processed']} "
              f"| Falhas: {len(report['failures'])}")
        for f in report["failures"]:
            print(f"[AVALIACAO]   FALHOU: {f['file']} -> {f['error']}")
    if failed_tasks:
        print(f"[AVALIACAO] Tarefas com erro: {failed_tasks}")

    set_dag_run_note(dag_run.dag_id, dag_run.run_id, note)
    print(f"[AVALIACAO] Nota da execução: {note}")

    if outcome != SUCESSO:
        raise AirflowFailException(note)
    return {"outcome": outcome, "report": report}


def evaluate_spark_layer_run(**context) -> Dict[str, Any]:
    dag_run = context["dag_run"]
    failed_tasks = _failed_tasks_in_run(context)
    report = read_report(dag_run.dag_id, dag_run.run_id)
    return _conclude(context, failed_tasks, report)


def evaluate_chunked_spark_layer_run(chunks_task_id: str, layer: str, **context) -> Dict[str, Any]:
    dag_run = context["dag_run"]
    ti = context["ti"]
    failed_tasks = _failed_tasks_in_run(context)

    chunks = ti.xcom_pull(task_ids=chunks_task_id) or []
    parts = [read_report(dag_run.dag_id, dag_run.run_id, part=c["chunk_idx"]) for c in chunks]

    report = merge_reports(layer, parts)
    report["total"] = sum(len(c["file_ids"]) for c in chunks)

    missing = [c["chunk_idx"] for c, p in zip(chunks, parts) if p is None]
    if missing and not failed_tasks:
        failed_tasks = [f"relatório ausente do chunk {i}" for i in missing]

    return _conclude(context, failed_tasks, report)


def evaluate_mapped_layer_run(chunk_task_id: str, layer: str, **context) -> Dict[str, Any]:
    dag_run = context["dag_run"]
    ti = context["ti"]
    failed_tasks = _failed_tasks_in_run(context)

    chunk_reports = []
    for chunk_ti in dag_run.get_task_instances():
        if chunk_ti.task_id == chunk_task_id and chunk_ti.state == "success":
            chunk_reports.append(
                ti.xcom_pull(task_ids=chunk_task_id, map_indexes=chunk_ti.map_index)
            )

    report = merge_reports(layer, chunk_reports)
    return _conclude(context, failed_tasks, report)


def evaluate_pipeline_run(stages: Dict[str, str], **context) -> Dict[str, Any]:
    from airflow.exceptions import AirflowFailException

    dag_run = context["dag_run"]
    ti = context["ti"]
    dag = context["dag"]

    states = {t.task_id: t.state for t in dag_run.get_task_instances()}
    parts, outcomes = [], []

    for task_id, label in stages.items():
        child_dag_id = dag.get_task(task_id).trigger_dag_id
        child_run_id = ti.xcom_pull(task_ids=task_id, key="trigger_run_id")
        info = get_dag_run_info(child_dag_id, child_run_id) if child_run_id else None
        title = note_title(info["note"]) if info and info.get("note") else ""

        if states.get(task_id) == "success":
            outcome = SUCESSO
        elif title.startswith(PARCIAL):
            outcome = PARCIAL
        else:
            outcome = FALHA
        if not title:
            title = outcome if outcome == SUCESSO else f"{FALHA}: execução não concluída ({states.get(task_id)})"

        outcomes.append(outcome)
        parts.append(f"{label}: {title}")
        print(f"[PIPELINE] {label} -> {child_dag_id} / {child_run_id} -> {title}")

    if all(o == SUCESSO for o in outcomes):
        overall = SUCESSO
    elif FALHA in outcomes:
        overall = FALHA
    else:
        overall = PARCIAL

    note = f"{overall}{NOTE_SEP}" + " | ".join(parts)
    set_dag_run_note(dag_run.dag_id, dag_run.run_id, note)
    print(f"[PIPELINE] Nota da execução: {note[:NOTE_MAX_CHARS]}")

    if overall != SUCESSO:
        raise AirflowFailException(note[:NOTE_MAX_CHARS])
    return {"outcome": overall}
