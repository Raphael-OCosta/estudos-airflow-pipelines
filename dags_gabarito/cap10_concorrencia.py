import pendulum
import requests
from airflow.sdk import dag, task


@dag(schedule=None, start_date=pendulum.datetime(2026, 1, 1, tz="America/Sao_Paulo"), tags=["curso", "cap10"],
     max_active_runs=1, max_active_tasks=4)
def cap10_concorrencia():
    @task(pool="api_aurora")
    def status_pedido(pedido):
        return requests.get("http://api-aurora:5000/pedido", params={"id": pedido}, timeout=10).json()["status"]

    @task
    def resumo(status):
        return len(list(status))

    resumo(status_pedido.expand(pedido=["a1", "a2", "a3", "a4", "a5", "a6"]))


cap10_concorrencia()
