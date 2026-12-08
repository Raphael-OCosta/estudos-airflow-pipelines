import pendulum
from airflow.sdk import DAG
from airflow.providers.common.sql.operators.sql import SQLExecuteQueryOperator

SQL = """
CREATE SCHEMA IF NOT EXISTS aurora;
CREATE TABLE IF NOT EXISTS aurora.eventos (id TEXT PRIMARY KEY, dia DATE NOT NULL, usuario TEXT,
  produto_id INT, tipo TEXT, quantidade INT, momento TIMESTAMP);
CREATE TABLE IF NOT EXISTS aurora.resumo_diario (dia DATE, tipo TEXT, eventos INT, PRIMARY KEY (dia, tipo));
"""

with DAG(dag_id="cap07_tabelas", schedule=None,
         start_date=pendulum.datetime(2026, 1, 1, tz="America/Sao_Paulo"), tags=["curso", "cap07"]):
    SQLExecuteQueryOperator(task_id="criar", conn_id="dw", sql=SQL)
