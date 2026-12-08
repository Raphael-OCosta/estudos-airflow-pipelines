import json
import os

import pendulum
import requests
from airflow.sdk import Asset, Metadata, dag, task

compras = Asset("aurora_compras")
INICIO = pendulum.datetime(2026, 1, 1, tz="America/Sao_Paulo")


@dag(schedule=None, start_date=INICIO, tags=["curso", "cap06"])
def cap06_produtor():
    @task(outlets=[compras])
    def gerar_compras():
        eventos = requests.get("http://api-aurora:5000/eventos", params={"inicio": "2026-01-04", "fim": "2026-01-05"},
                               timeout=10).json()
        lista = [e for e in eventos if e["tipo"] == "compra"]
        os.makedirs("/opt/airflow/dados/cap06", exist_ok=True)
        with open("/opt/airflow/dados/cap06/compras.json", "w") as f:
            json.dump(lista, f)
        yield Metadata(compras, {"linhas": len(lista)})

    gerar_compras()


@dag(schedule=[compras], start_date=INICIO, tags=["curso", "cap06"])
def cap06_consumidor():
    @task
    def ler(triggering_asset_events=None):
        total = sum(ev.extra.get("linhas", 0) for ev in triggering_asset_events[compras])
        with open("/opt/airflow/dados/cap06/consumidor.txt", "w") as f:
            f.write(str(total))
        return total

    ler()


cap06_produtor()
cap06_consumidor()
