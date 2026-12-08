import pendulum
from airflow.sdk import DAG
from airflow.providers.standard.operators.bash import BashOperator

with DAG(dag_id="cap04_templates", schedule="@daily", catchup=False,
         start_date=pendulum.datetime(2026, 1, 1, tz="America/Sao_Paulo"), tags=["curso", "cap04"]):
    BashOperator(
        task_id="mostrar",
        bash_command=(
            "mkdir -p /opt/airflow/dados/cap04 && "
            "echo '{{ ds }} {{ ds_nodash }} {{ macros.ds_add(ds, -1) }} {{ dag.dag_id }}' "
            "> /opt/airflow/dados/cap04/mostrar_{{ ds_nodash }}.txt"
        ),
    )
