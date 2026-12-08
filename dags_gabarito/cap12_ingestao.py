from datetime import timedelta

import pendulum
from airflow.sdk import Asset, DAG, Metadata, task
from airflow.providers.common.sql.operators.sql import SQLExecuteQueryOperator
from airflow.providers.http.hooks.http import HttpHook
from airflow.providers.postgres.hooks.postgres import PostgresHook
from airflow.providers.standard.operators.empty import EmptyOperator
from airflow.timetables.interval import CronDataIntervalTimetable

FATOS = Asset("aurora_fatos_compras")
TABELAS = """
CREATE SCHEMA IF NOT EXISTS aurora;
CREATE TABLE IF NOT EXISTS aurora.fatos_compras (id TEXT PRIMARY KEY, dia DATE, usuario TEXT, produto_id INT,
  categoria TEXT, quantidade INT, valor NUMERIC(10,2));
CREATE TABLE IF NOT EXISTS aurora.vendas_dia (dia DATE, categoria TEXT, pedidos INT, itens INT,
  faturamento NUMERIC(10,2), PRIMARY KEY (dia, categoria));
"""

with DAG(dag_id="cap12_ingestao", schedule=CronDataIntervalTimetable("@daily", timezone="America/Sao_Paulo"),
         start_date=pendulum.datetime(2026, 1, 1, tz="America/Sao_Paulo"), catchup=False,
         default_args={"retries": 2, "retry_delay": timedelta(seconds=2)}, tags=["curso", "cap12"],
         doc_md="Ingestão diária das compras do Mercado Aurora no armazém (projeto final).") as dag:

    criar_tabelas = SQLExecuteQueryOperator(task_id="criar_tabelas", conn_id="dw", sql=TABELAS)

    @task
    def extrair(data_interval_start=None, data_interval_end=None):
        api = HttpHook(method="GET", http_conn_id="api_aurora")
        produtos = {p["id"]: p for p in api.run("produtos").json()}
        eventos = api.run("eventos", data={"inicio": data_interval_start.strftime("%Y-%m-%d"),
                                           "fim": data_interval_end.strftime("%Y-%m-%d")}).json()
        return [{**e, "categoria": produtos[e["produto_id"]]["categoria"],
                 "valor": round(produtos[e["produto_id"]]["preco"] * e["quantidade"], 2)}
                for e in eventos if e["tipo"] == "compra"]

    @task.branch
    def checar(compras):
        return "carregar" if compras else "sem_compras"

    @task(outlets=[FATOS])
    def carregar(compras, data_interval_start=None):
        dia = data_interval_start.strftime("%Y-%m-%d")
        hook = PostgresHook(postgres_conn_id="dw")
        hook.run("DELETE FROM aurora.fatos_compras WHERE dia = %s", parameters=(dia,))
        hook.insert_rows("aurora.fatos_compras",
                         [(c["id"], dia, c["usuario"], c["produto_id"], c["categoria"], c["quantidade"], c["valor"])
                          for c in compras],
                         target_fields=["id", "dia", "usuario", "produto_id", "categoria", "quantidade", "valor"])
        yield Metadata(FATOS, {"dia": dia, "linhas": len(compras)})

    sem_compras = EmptyOperator(task_id="sem_compras")

    compras = extrair()
    decisao = checar(compras)
    criar_tabelas >> compras
    decisao >> [carregar(compras), sem_compras]
