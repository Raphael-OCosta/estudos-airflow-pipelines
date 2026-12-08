import pendulum
from airflow.sdk import DAG
from airflow.providers.standard.operators.bash import BashOperator
from airflow.providers.standard.operators.python import PythonOperator


def _contar_letras():
    return len("Mercado Aurora")


with DAG(
    dag_id="cap01_ola",
    schedule=None,
    start_date=pendulum.datetime(2026, 1, 1, tz="America/Sao_Paulo"),
    tags=["curso", "cap01"],
):
    dizer_ola = BashOperator(task_id="dizer_ola", bash_command='echo "Olá, Mercado Aurora"')
    contar_letras = PythonOperator(task_id="contar_letras", python_callable=_contar_letras)
    dizer_ola >> contar_letras
