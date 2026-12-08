import pendulum
from airflow.sdk import DAG
from airflow.providers.standard.operators.bash import BashOperator
from airflow.providers.standard.operators.python import PythonOperator


def _resumo(logical_date):
    with open("/opt/airflow/dados/cap11/resumo.txt", "w") as f:
        f.write(logical_date.strftime("%Y-%m-%d"))


with DAG("cap11_migrado", schedule="@daily", catchup=False, tags=["curso", "cap11"],
         start_date=pendulum.datetime(2026, 1, 1, tz="America/Sao_Paulo")):
    inicio = BashOperator(task_id="inicio",
                          bash_command="mkdir -p /opt/airflow/dados/cap11 && echo {{ logical_date }}")
    resumo = PythonOperator(task_id="resumo", python_callable=_resumo)
    inicio >> resumo
