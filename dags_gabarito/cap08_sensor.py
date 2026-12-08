import pendulum
from airflow.sdk import DAG, task

from aurora.sensores import PedidoProntoSensor

with DAG(dag_id="cap08_sensor", schedule=None,
         start_date=pendulum.datetime(2026, 1, 1, tz="America/Sao_Paulo"), tags=["curso", "cap08"]):
    esperar = PedidoProntoSensor(task_id="esperar", pedido="forn-{{ ds_nodash }}",
                                 poke_interval=1, timeout=30, mode="poke")

    @task
    def receber():
        return "recebido"

    esperar >> receber()
