import json
import os

import pendulum
import requests
from airflow.sdk import DAG, Param, dag, task
from airflow.providers.standard.operators.trigger_dagrun import TriggerDagRunOperator

INICIO = pendulum.datetime(2026, 1, 1, tz="America/Sao_Paulo")


@dag(schedule=None, start_date=INICIO, params={"cliente": Param("u01", type="string")}, tags=["curso", "cap06"])
def cap06_pontuar():
    @task
    def pontuar(params=None):
        cliente = params["cliente"]
        resposta = requests.post("http://api-aurora:5000/pontuar", json={"cliente": cliente}, timeout=10).json()
        os.makedirs("/opt/airflow/dados/cap06", exist_ok=True)
        with open(f"/opt/airflow/dados/cap06/risco_{cliente}.json", "w") as f:
            json.dump(resposta, f)
        return resposta["risco"]

    pontuar()


cap06_pontuar()

with DAG(dag_id="cap06_orquestrador", schedule=None, start_date=INICIO, tags=["curso", "cap06"]):
    TriggerDagRunOperator(task_id="pedir", trigger_dag_id="cap06_pontuar", conf={"cliente": "u07"})
