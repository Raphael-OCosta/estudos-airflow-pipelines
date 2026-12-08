import pendulum
import requests
from airflow.sdk import dag, task, task_group

API = "http://api-aurora:5000"


@dag(schedule=None, start_date=pendulum.datetime(2026, 1, 1, tz="America/Sao_Paulo"), tags=["curso", "cap05"])
def cap05_grupos():
    @task_group
    def extrair():
        @task
        def produtos():
            return len(requests.get(f"{API}/produtos", timeout=10).json())

        @task
        def eventos():
            return len(requests.get(f"{API}/eventos", params={"inicio": "2026-01-04", "fim": "2026-01-05"},
                                    timeout=10).json())

        return produtos(), eventos()

    @task_group
    def validar(n_produtos, n_eventos):
        @task
        def nao_vazio(p, e):
            if p == 0 or e == 0:
                raise ValueError("extração vazia")

        @task
        def limite(p, e):
            if e > 1000:
                raise ValueError("eventos demais para um dia")

        nao_vazio(n_produtos, n_eventos)
        limite(n_produtos, n_eventos)

    p, e = extrair()
    validar(p, e)


cap05_grupos()
