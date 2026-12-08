import csv
import json
import os

import pendulum
from airflow.sdk import DAG
from airflow.providers.standard.operators.bash import BashOperator
from airflow.providers.standard.operators.python import PythonOperator
from airflow.timetables.interval import CronDataIntervalTimetable

PASTA = "/opt/airflow/dados/cap03"


def _estatisticas(data_interval_start):
    dia = data_interval_start.strftime("%Y-%m-%d")
    with open(f"{PASTA}/eventos/{dia}.json", encoding="utf-8") as f:
        eventos = json.load(f)
    por_tipo = {}
    for e in eventos:
        por_tipo.setdefault(e["tipo"], []).append(e["usuario"])
    os.makedirs(f"{PASTA}/stats", exist_ok=True)
    with open(f"{PASTA}/stats/{dia}.csv", "w", newline="", encoding="utf-8") as f:
        w = csv.writer(f)
        w.writerow(["tipo", "eventos", "usuarios"])
        for tipo in sorted(por_tipo):
            w.writerow([tipo, len(por_tipo[tipo]), len(set(por_tipo[tipo]))])


with DAG(dag_id="cap03_eventos",
         schedule=CronDataIntervalTimetable("@daily", timezone="America/Sao_Paulo"),
         start_date=pendulum.datetime(2026, 1, 1, tz="America/Sao_Paulo"),
         catchup=False, tags=["curso", "cap03"]):
    buscar = BashOperator(
        task_id="buscar",
        bash_command=(
            f"mkdir -p {PASTA}/eventos && curl -sf -o {PASTA}/eventos/{{{{ data_interval_start | ds }}}}.json "
            "'http://api-aurora:5000/eventos?inicio={{ data_interval_start | ds }}&fim={{ data_interval_end | ds }}'"
        ),
    )
    estatisticas = PythonOperator(task_id="estatisticas", python_callable=_estatisticas)
    buscar >> estatisticas
