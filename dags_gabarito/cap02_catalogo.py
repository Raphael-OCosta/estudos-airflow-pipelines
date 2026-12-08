import csv
import json
from collections import defaultdict

import pendulum
from airflow.sdk import DAG
from airflow.providers.standard.operators.bash import BashOperator
from airflow.providers.standard.operators.python import PythonOperator

PASTA = "/opt/airflow/dados/cap02"


def _resumir():
    with open(f"{PASTA}/produtos.json", encoding="utf-8") as f:
        produtos = json.load(f)
    grupos = defaultdict(list)
    for p in produtos:
        grupos[p["categoria"]].append(p["preco"])
    with open(f"{PASTA}/categorias.csv", "w", newline="", encoding="utf-8") as f:
        w = csv.writer(f)
        w.writerow(["categoria", "produtos", "preco_medio"])
        for cat in sorted(grupos):
            precos = grupos[cat]
            w.writerow([cat, len(precos), round(sum(precos) / len(precos), 2)])


with DAG(dag_id="cap02_catalogo", schedule=None,
         start_date=pendulum.datetime(2026, 1, 1, tz="America/Sao_Paulo"), tags=["curso", "cap02"]):
    baixar = BashOperator(
        task_id="baixar",
        bash_command=f"mkdir -p {PASTA} && curl -sf -o {PASTA}/produtos.json http://api-aurora:5000/produtos",
    )
    resumir = PythonOperator(task_id="resumir", python_callable=_resumir)
    avisar = BashOperator(task_id="avisar", bash_command=f'echo "categorias: $(wc -l < {PASTA}/categorias.csv)"')
    baixar >> resumir >> avisar
