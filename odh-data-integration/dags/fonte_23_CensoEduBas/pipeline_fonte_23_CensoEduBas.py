from airflow import DAG
from airflow.operators.trigger_dagrun import TriggerDagRunOperator
from airflow.operators.python import PythonOperator
from airflow.utils.trigger_rule import TriggerRule
from airflow.providers.http.hooks.http import HttpHook
from datetime import datetime
import json

from utils.core_utils.core_report import evaluate_pipeline_run

def _notify(status_msg: str, context):
    hook = HttpHook(method="POST", http_conn_id="webhook_status")
    body = {
        "dag_id": context["dag"].dag_id,
        "run_id": context["run_id"],
        "state": context["dag_run"].get_state(),
        "data_interval_start": str(context.get("data_interval_start")),
        "data_interval_end": str(context.get("data_interval_end")),
        "execution_date": str(context.get("execution_date")),
        "message": status_msg,
    }
    hook.run(
        endpoint="/notify",
        data=json.dumps(body),
        headers={"Content-Type": "application/json"},
    )

def on_success_callback(context):
    _notify("[CensoEduBas] Pipeline concluído com sucesso.", context)

def on_failure_callback(context):
    _notify("[CensoEduBas] Falha na execução do pipeline.", context)

default_args = {
    "owner": "airflow",
    "start_date": datetime(2024, 1, 1),
    "retries": 0,
}

with DAG(
    dag_id="fonte_23_CensoEduBas_dag_00_pipeline",
    default_args=default_args,
    schedule_interval=None,
    catchup=False,
    tags=["data lake control", "orquestração"]
) as dag:

    trigger_raw = TriggerDagRunOperator(
        task_id="trigger_raw_fonte_23_CensoEduBas",
        trigger_dag_id="fonte_23_CensoEduBas_dag_01_raw",
        wait_for_completion=True,
        reset_dag_run=True,
        conf={"phase": "raw_build"},
    )

    trigger_clean_pre = TriggerDagRunOperator(
        task_id="trigger_clean_pre_fonte_23_CensoEduBas",
        trigger_rule=TriggerRule.ALL_DONE,
        trigger_dag_id="fonte_23_CensoEduBas_dag_03_clean",
        wait_for_completion=True,
        reset_dag_run=True,
        conf={"phase": "pre_standard_cleanup", "just_clean_invalids": True},
    )

    trigger_standard = TriggerDagRunOperator(
        task_id="trigger_standard_fonte_23_CensoEduBas",
        trigger_rule=TriggerRule.ALL_DONE,
        trigger_dag_id="fonte_23_CensoEduBas_dag_02_standard",
        wait_for_completion=True,
        reset_dag_run=True,
        conf={"phase": "standard_cleanup_and_build"},
    )

    trigger_clean_post = TriggerDagRunOperator(
        task_id="trigger_clean_post_fonte_23_CensoEduBas",
        trigger_rule=TriggerRule.ALL_DONE,
        trigger_dag_id="fonte_23_CensoEduBas_dag_03_clean",
        wait_for_completion=True,
        reset_dag_run=True,
        conf={"phase": "post_standard_cleanup_and_build"},
    )

    verificar_falhas = PythonOperator(
        task_id="verificar_falhas",
        python_callable=evaluate_pipeline_run,
        op_kwargs={
            "stages": {
                "trigger_raw_fonte_23_CensoEduBas": "Raw",
                "trigger_clean_pre_fonte_23_CensoEduBas": "Clean pré",
                "trigger_standard_fonte_23_CensoEduBas": "Standard",
                "trigger_clean_post_fonte_23_CensoEduBas": "Clean pós",
            }
        },
        trigger_rule=TriggerRule.ALL_DONE,
    )

    trigger_raw >> trigger_clean_pre >> trigger_standard >> trigger_clean_post >> verificar_falhas
