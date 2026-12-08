import csv
import os

import pendulum
from airflow.sdk import DAG, Variable, task
from airflow.providers.postgres.hooks.postgres import PostgresHook
from airflow.providers.standard.operators.bash import BashOperator

with DAG(dag_id="cap07_variaveis", schedule=None,
         start_date=pendulum.datetime(2026, 1, 1, tz="America/Sao_Paulo"), tags=["curso", "cap07"]):

    @task
    def exportar():
        pasta = Variable.get("pasta_dados")
        linhas = PostgresHook(postgres_conn_id="dw").get_records(
            "SELECT tipo, eventos FROM aurora.resumo_diario WHERE dia = '2026-01-04' ORDER BY tipo")
        os.makedirs(f"{pasta}/cap07", exist_ok=True)
        with open(f"{pasta}/cap07/resumo_2026-01-04.csv", "w", newline="", encoding="utf-8") as f:
            w = csv.writer(f)
            w.writerow(["tipo", "eventos"])
            w.writerows(linhas)

    conferir_arquivo = BashOperator(task_id="conferir_arquivo",
                                    bash_command="wc -l {{ var.value.pasta_dados }}/cap07/resumo_2026-01-04.csv")
    exportar() >> conferir_arquivo
