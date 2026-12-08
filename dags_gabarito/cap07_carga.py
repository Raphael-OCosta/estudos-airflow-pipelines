import pendulum
from airflow.sdk import DAG, task
from airflow.providers.common.sql.operators.sql import SQLExecuteQueryOperator
from airflow.providers.http.hooks.http import HttpHook
from airflow.providers.postgres.hooks.postgres import PostgresHook
from airflow.timetables.interval import CronDataIntervalTimetable

with DAG(dag_id="cap07_carga", schedule=CronDataIntervalTimetable("@daily", timezone="America/Sao_Paulo"),
         start_date=pendulum.datetime(2026, 1, 1, tz="America/Sao_Paulo"), catchup=False, tags=["curso", "cap07"]):

    @task
    def extrair(data_interval_start=None, data_interval_end=None):
        resposta = HttpHook(method="GET", http_conn_id="api_aurora").run(
            "eventos", data={"inicio": data_interval_start.strftime("%Y-%m-%d"),
                             "fim": data_interval_end.strftime("%Y-%m-%d")})
        return resposta.json()

    @task
    def carregar(eventos, data_interval_start=None):
        dia = data_interval_start.strftime("%Y-%m-%d")
        hook = PostgresHook(postgres_conn_id="dw")
        hook.run("DELETE FROM aurora.eventos WHERE dia = %s", parameters=(dia,))
        linhas = [(e["id"], dia, e["usuario"], e["produto_id"], e["tipo"], e["quantidade"], e["momento"])
                  for e in eventos]
        hook.insert_rows("aurora.eventos", linhas,
                         target_fields=["id", "dia", "usuario", "produto_id", "tipo", "quantidade", "momento"])
        return len(linhas)

    resumir = SQLExecuteQueryOperator(
        task_id="resumir", conn_id="dw",
        sql="""
        DELETE FROM aurora.resumo_diario WHERE dia = '{{ data_interval_start | ds }}';
        INSERT INTO aurora.resumo_diario (dia, tipo, eventos)
        SELECT dia, tipo, count(*) FROM aurora.eventos
        WHERE dia = '{{ data_interval_start | ds }}' GROUP BY dia, tipo;
        """,
    )

    carregar(extrair()) >> resumir
