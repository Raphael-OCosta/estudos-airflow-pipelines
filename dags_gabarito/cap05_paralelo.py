import os

import pendulum
import requests
from airflow.sdk import dag, task
from airflow.providers.standard.operators.empty import EmptyOperator

API = "http://api-aurora:5000"


@dag(schedule=None, start_date=pendulum.datetime(2026, 1, 1, tz="America/Sao_Paulo"), tags=["curso", "cap05"])
def cap05_paralelo():
    inicio, fim = EmptyOperator(task_id="inicio"), EmptyOperator(task_id="fim")

    @task
    def buscar_produtos():
        return requests.get(f"{API}/produtos", timeout=10).json()

    @task
    def buscar_eventos():
        return requests.get(f"{API}/eventos", params={"inicio": "2026-01-04", "fim": "2026-01-05"}, timeout=10).json()

    @task
    def faturamento(produtos, eventos):
        preco = {p["id"]: p["preco"] for p in produtos}
        total = round(sum(preco[e["produto_id"]] * e["quantidade"] for e in eventos if e["tipo"] == "compra"), 2)
        os.makedirs("/opt/airflow/dados/cap05", exist_ok=True)
        with open("/opt/airflow/dados/cap05/faturamento.txt", "w") as f:
            f.write(f"{total:.2f}")
        return total

    produtos, eventos = buscar_produtos(), buscar_eventos()
    inicio >> [produtos, eventos]
    faturamento(produtos, eventos) >> fim


cap05_paralelo()
