import json
import os

import pendulum
from airflow.sdk import dag, task

from aurora.hooks import AuroraHook


@dag(schedule=None, start_date=pendulum.datetime(2026, 1, 1, tz="America/Sao_Paulo"), tags=["curso", "cap08"])
def cap08_hook():
    @task
    def media_das_notas():
        notas = [a["nota"] for a in AuroraHook(tamanho_pagina=10).avaliacoes("2026-01-04", "2026-01-06")]
        resumo = {"avaliacoes": len(notas), "media": round(sum(notas) / len(notas), 2)}
        os.makedirs("/opt/airflow/dados/cap08", exist_ok=True)
        with open("/opt/airflow/dados/cap08/media.json", "w") as f:
            json.dump(resumo, f)
        return resumo

    media_das_notas()


cap08_hook()
