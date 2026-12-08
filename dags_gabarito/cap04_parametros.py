import os
from datetime import date, timedelta

import pendulum
import requests
from airflow.sdk import DAG, Param, get_current_context, task
from airflow.providers.standard.operators.python import PythonOperator


def _contar(dia, tipo):
    fim = (date.fromisoformat(dia) + timedelta(days=1)).isoformat()
    eventos = requests.get("http://api-aurora:5000/eventos", params={"inicio": dia, "fim": fim}, timeout=10).json()
    n = sum(1 for e in eventos if e["tipo"] == tipo)
    os.makedirs("/opt/airflow/dados/cap04", exist_ok=True)
    with open(f"/opt/airflow/dados/cap04/{tipo}_{dia}.txt", "w") as f:
        f.write(str(n))
    return n


with DAG(dag_id="cap04_parametros", schedule=None,
         start_date=pendulum.datetime(2026, 1, 1, tz="America/Sao_Paulo"),
         params={"tipo": Param("compra", enum=["visualizacao", "carrinho", "compra"])},
         tags=["curso", "cap04"]):
    contar = PythonOperator(task_id="contar", python_callable=_contar,
                            op_kwargs={"dia": "{{ ds }}", "tipo": "{{ params.tipo }}"})

    @task
    def relatar():
        ctx = get_current_context()
        return f"{ctx['params']['tipo']} em {ctx['ds']}"

    contar >> relatar()
