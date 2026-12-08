import json
import os
from collections import Counter

import pendulum
import requests
from airflow.sdk import dag, task


@dag(schedule=None, start_date=pendulum.datetime(2026, 1, 1, tz="America/Sao_Paulo"), tags=["curso", "cap02"])
def cap02_catalogo_taskflow():
    @task
    def buscar():
        r = requests.get("http://api-aurora:5000/produtos", timeout=10)
        r.raise_for_status()
        return r.json()

    @task
    def por_categoria(produtos):
        return dict(Counter(p["categoria"] for p in produtos))

    @task
    def salvar(contagem):
        os.makedirs("/opt/airflow/dados/cap02", exist_ok=True)
        caminho = "/opt/airflow/dados/cap02/contagem.json"
        with open(caminho, "w", encoding="utf-8") as f:
            json.dump(contagem, f, sort_keys=True)
        return caminho

    salvar(por_categoria(buscar()))


cap02_catalogo_taskflow()
