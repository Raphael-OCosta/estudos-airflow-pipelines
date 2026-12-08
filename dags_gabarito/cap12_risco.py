import pendulum
from airflow.sdk import Param, dag, task
from airflow.providers.http.hooks.http import HttpHook
from airflow.providers.postgres.hooks.postgres import PostgresHook


@dag(schedule=None, start_date=pendulum.datetime(2026, 1, 1, tz="America/Sao_Paulo"),
     params={"clientes": Param(["u01"], type="array")}, tags=["curso", "cap12"])
def cap12_risco():
    @task
    def clientes(params=None):
        return params["clientes"]

    @task
    def pontuar(cliente):
        return HttpHook(method="POST", http_conn_id="api_aurora").run("pontuar", json={"cliente": cliente}).json()

    @task
    def salvar(riscos):
        hook = PostgresHook(postgres_conn_id="dw")
        hook.run("""CREATE SCHEMA IF NOT EXISTS aurora;
                    CREATE TABLE IF NOT EXISTS aurora.risco_clientes
                    (cliente TEXT PRIMARY KEY, risco NUMERIC(4,2), faixa TEXT)""")
        altos = 0
        for r in riscos:
            faixa = "alto" if r["risco"] >= 0.5 else "baixo"
            altos += faixa == "alto"
            hook.run("""INSERT INTO aurora.risco_clientes (cliente, risco, faixa) VALUES (%s, %s, %s)
                        ON CONFLICT (cliente) DO UPDATE SET risco = EXCLUDED.risco, faixa = EXCLUDED.faixa""",
                     parameters=(r["cliente"], r["risco"], faixa))
        return altos

    salvar(pontuar.expand(cliente=clientes()))


cap12_risco()
