import os
from datetime import timedelta

import pendulum
import requests
from airflow.sdk import dag, task


def avisar_falha(context):
    ti = context["ti"]
    os.makedirs("/opt/airflow/dados/cap10", exist_ok=True)
    with open("/opt/airflow/dados/cap10/alerta.txt", "w") as f:
        f.write(f"{ti.dag_id}.{ti.task_id} falhou")


@dag(schedule=None, start_date=pendulum.datetime(2026, 1, 1, tz="America/Sao_Paulo"), tags=["curso", "cap10"],
     default_args={"retries": 2, "retry_delay": timedelta(seconds=1), "retry_exponential_backoff": True,
                   "execution_timeout": timedelta(minutes=2), "on_failure_callback": avisar_falha})
def cap10_confiavel():
    @task
    def buscar():
        r = requests.get("http://api-aurora:5000/instavel", params={"chave": "cap10"}, timeout=10)
        r.raise_for_status()
        return r.json()

    @task(retries=0)
    def validar():
        raise ValueError("estoque negativo")

    @task
    def publicar():
        return "publicado"

    @task(trigger_rule="all_done")
    def limpar():
        return "limpo"

    buscar() >> validar() >> publicar() >> limpar()


cap10_confiavel()
