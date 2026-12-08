import pendulum
from airflow.sdk import DAG, task
from airflow.providers.http.sensors.http import HttpSensor
from airflow.providers.standard.sensors.filesystem import FileSensor

with DAG(dag_id="cap06_sensores", schedule=None,
         start_date=pendulum.datetime(2026, 1, 1, tz="America/Sao_Paulo"), tags=["curso", "cap06"]):
    esperar_pedido = HttpSensor(
        task_id="esperar_pedido", http_conn_id="api_aurora", endpoint="pedido",
        request_params={"id": "{{ ds_nodash }}"},
        response_check=lambda resposta: resposta.json()["status"] == "pronto",
        poke_interval=1, timeout=30, mode="poke",
    )
    esperar_planilha = FileSensor(
        task_id="esperar_planilha", filepath="/opt/airflow/dados/cap06/fornecedor_{{ ds }}.csv",
        poke_interval=1, timeout=5, soft_fail=True,
    )

    @task
    def importar_planilha():
        return "importado"

    esperar_pedido >> esperar_planilha >> importar_planilha()
