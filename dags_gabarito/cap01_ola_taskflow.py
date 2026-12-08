import pendulum
from airflow.sdk import dag, task


@dag(schedule=None, start_date=pendulum.datetime(2026, 1, 1, tz="America/Sao_Paulo"), tags=["curso", "cap01"])
def cap01_ola_taskflow():
    @task.bash
    def dizer_ola():
        return 'echo "Olá, Mercado Aurora"'

    @task
    def contar_letras():
        return len("Mercado Aurora")

    dizer_ola() >> contar_letras()


cap01_ola_taskflow()
