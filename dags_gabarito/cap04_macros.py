import pendulum
from airflow.sdk import DAG
from airflow.providers.standard.operators.bash import BashOperator


def arquivo_do_dia(ds):
    return f"/opt/airflow/dados/cap04/{ds}_macros.txt"


with DAG(dag_id="cap04_macros", schedule="@daily", catchup=False,
         start_date=pendulum.datetime(2026, 1, 1, tz="America/Sao_Paulo"),
         user_defined_macros={"loja": "Mercado Aurora", "arquivo_do_dia": arquivo_do_dia},
         tags=["curso", "cap04"]):
    BashOperator(task_id="anotar",
                 bash_command="mkdir -p /opt/airflow/dados/cap04 && echo '{{ loja }}' > {{ arquivo_do_dia(ds) }}")
