import csv
import os

import pendulum
import requests
from airflow.sdk import dag, task
from airflow.timetables.interval import CronDataIntervalTimetable

PASTA = "/opt/airflow/dados/cap03/compras"


@dag(schedule=CronDataIntervalTimetable("@daily", timezone="America/Sao_Paulo"),
     start_date=pendulum.datetime(2026, 1, 1, tz="America/Sao_Paulo"), catchup=False, tags=["curso", "cap03"])
def cap03_compras():
    @task
    def salvar_compras(data_interval_start=None, data_interval_end=None):
        inicio, fim = data_interval_start.strftime("%Y-%m-%d"), data_interval_end.strftime("%Y-%m-%d")
        eventos = requests.get("http://api-aurora:5000/eventos", params={"inicio": inicio, "fim": fim},
                               timeout=10).json()
        compras = [e for e in eventos if e["tipo"] == "compra"]
        os.makedirs(PASTA, exist_ok=True)
        final = f"{PASTA}/{inicio}.csv"
        with open(final + ".tmp", "w", newline="", encoding="utf-8") as f:
            w = csv.writer(f)
            w.writerow(["id", "usuario", "produto_id", "quantidade"])
            for e in compras:
                w.writerow([e["id"], e["usuario"], e["produto_id"], e["quantidade"]])
        os.replace(final + ".tmp", final)
        return len(compras)

    salvar_compras()


cap03_compras()
