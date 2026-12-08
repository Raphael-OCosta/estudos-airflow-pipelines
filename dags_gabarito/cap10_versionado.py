import pendulum
from airflow.sdk import DAG
from airflow.providers.standard.operators.empty import EmptyOperator
with DAG(dag_id="cap10_versionado", schedule=None, tags=["curso", "cap10"],
         start_date=pendulum.datetime(2026, 1, 1, tz="America/Sao_Paulo")):
    EmptyOperator(task_id="extrair")
    EmptyOperator(task_id="carregar")
