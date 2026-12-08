import pendulum
from airflow.sdk import DAG
from airflow.timetables.interval import CronDataIntervalTimetable

from aurora.operadores import AvaliacoesParaCsvOperator

with DAG(dag_id="cap08_operador", schedule=CronDataIntervalTimetable("@daily", timezone="America/Sao_Paulo"),
         start_date=pendulum.datetime(2026, 1, 1, tz="America/Sao_Paulo"), catchup=False, tags=["curso", "cap08"]):
    AvaliacoesParaCsvOperator(
        task_id="exportar",
        inicio="{{ data_interval_start | ds }}",
        fim="{{ data_interval_end | ds }}",
        caminho="/opt/airflow/dados/cap08/avaliacoes_{{ data_interval_start | ds }}.csv",
    )
