from datetime import timedelta

import pendulum
from airflow.sdk import DAG
from airflow.providers.standard.operators.empty import EmptyOperator

INICIO = pendulum.datetime(2026, 1, 1, tz="America/Sao_Paulo")

for dag_id, agenda in [("cap03_diario", "@daily"),
                       ("cap03_dias_uteis", "0 6 * * 1-5"),
                       ("cap03_a_cada_3h", timedelta(hours=3))]:
    with DAG(dag_id=dag_id, schedule=agenda, start_date=INICIO, catchup=False, tags=["curso", "cap03"]):
        EmptyOperator(task_id="inicio")
