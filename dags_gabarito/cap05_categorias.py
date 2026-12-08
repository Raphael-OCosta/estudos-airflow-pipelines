import csv
import os

import pendulum
import requests
from airflow.sdk import dag, task

API = "http://api-aurora:5000"


@dag(schedule=None, start_date=pendulum.datetime(2026, 1, 1, tz="America/Sao_Paulo"), tags=["curso", "cap05"])
def cap05_categorias():
    @task
    def categorias():
        return sorted({p["categoria"] for p in requests.get(f"{API}/produtos", timeout=10).json()})

    @task
    def vendas_da_categoria(categoria, inicio, fim):
        produtos = {p["id"]: p for p in requests.get(f"{API}/produtos", timeout=10).json()}
        eventos = requests.get(f"{API}/eventos", params={"inicio": inicio, "fim": fim}, timeout=10).json()
        total = sum(produtos[e["produto_id"]]["preco"] * e["quantidade"] for e in eventos
                    if e["tipo"] == "compra" and produtos[e["produto_id"]]["categoria"] == categoria)
        return {"categoria": categoria, "total": round(total, 2)}

    @task
    def consolidar(totais):
        os.makedirs("/opt/airflow/dados/cap05", exist_ok=True)
        with open("/opt/airflow/dados/cap05/vendas_categoria.csv", "w", newline="", encoding="utf-8") as f:
            w = csv.writer(f)
            w.writerow(["categoria", "total"])
            for t in sorted(totais, key=lambda t: t["categoria"]):
                w.writerow([t["categoria"], f"{t['total']:.2f}"])

    totais = vendas_da_categoria.partial(inicio="2026-01-04", fim="2026-01-05").expand(categoria=categorias())
    consolidar(totais)


cap05_categorias()
