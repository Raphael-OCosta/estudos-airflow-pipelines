import os
from datetime import date, timedelta

import pendulum
import requests
from airflow.sdk import dag, task

API = "http://api-aurora:5000"
CATEGORIAS = ["hortifruti", "laticinios", "mercearia"]


def criar_relatorio(categoria):
    @dag(dag_id=f"cap10_relatorio_{categoria}", schedule="@daily", catchup=False,
         start_date=pendulum.datetime(2026, 1, 1, tz="America/Sao_Paulo"),
         tags=["curso", "cap10", categoria], default_args={"owner": "dados", "retries": 1},
         doc_md=f"Faturamento diário da categoria **{categoria}**. Gerado por `criar_relatorio`.")
    def relatorio():
        @task
        def vendas(ds=None):
            fim = (date.fromisoformat(ds) + timedelta(days=1)).isoformat()
            produtos = {p["id"]: p for p in requests.get(f"{API}/produtos", timeout=10).json()}
            eventos = requests.get(f"{API}/eventos", params={"inicio": ds, "fim": fim}, timeout=10).json()
            total = sum(produtos[e["produto_id"]]["preco"] * e["quantidade"] for e in eventos
                        if e["tipo"] == "compra" and produtos[e["produto_id"]]["categoria"] == categoria)
            os.makedirs("/opt/airflow/dados/cap10", exist_ok=True)
            with open(f"/opt/airflow/dados/cap10/{categoria}_{ds}.txt", "w") as f:
                f.write(f"{total:.2f}")
            return round(total, 2)

        vendas()

    return relatorio()


for _categoria in CATEGORIAS:
    criar_relatorio(_categoria)
