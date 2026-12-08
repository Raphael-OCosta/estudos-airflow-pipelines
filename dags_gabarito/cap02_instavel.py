from datetime import timedelta

import pendulum
import requests
from airflow.sdk import dag, get_current_context, task


@dag(schedule=None, start_date=pendulum.datetime(2026, 1, 1, tz="America/Sao_Paulo"), tags=["curso", "cap02"])
def cap02_instavel():
    @task(retries=3, retry_delay=timedelta(seconds=2))
    def chamar_api():
        r = requests.get("http://api-aurora:5000/instavel", params={"chave": "cap02"}, timeout=10)
        r.raise_for_status()
        with open("/opt/airflow/dados/cap02/tentativa.txt", "w") as f:
            f.write(str(get_current_context()["ti"].try_number))

    chamar_api()


cap02_instavel()
