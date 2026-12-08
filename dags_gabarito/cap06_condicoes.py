import pendulum
from airflow.sdk import DAG, Asset
from airflow.providers.standard.operators.empty import EmptyOperator
from airflow.timetables.assets import AssetOrTimeSchedule
from airflow.timetables.trigger import CronTriggerTimetable

INICIO = pendulum.datetime(2026, 1, 1, tz="America/Sao_Paulo")

with DAG(dag_id="cap06_estoque_e_precos", schedule=(Asset("aurora_estoque") & Asset("aurora_precos")),
         start_date=INICIO, tags=["curso", "cap06"]):
    EmptyOperator(task_id="inicio")

with DAG(dag_id="cap06_hibrido", start_date=INICIO, tags=["curso", "cap06"],
         schedule=AssetOrTimeSchedule(timetable=CronTriggerTimetable("0 7 * * *", timezone="America/Sao_Paulo"),
                                      assets=[Asset("aurora_compras")])):
    EmptyOperator(task_id="inicio")
