import pendulum
from airflow.sdk import dag, task


@dag(schedule=None, start_date=pendulum.datetime(2026, 1, 1, tz="America/Sao_Paulo"), tags=["curso", "cap05"])
def cap05_condicional():
    @task.short_circuit(ignore_downstream_trigger_rules=False)
    def tem_novidade():
        return False

    @task
    def processar():
        return "processado"

    @task
    def notificar():
        return "avisado"

    @task(trigger_rule="all_done")
    def limpar():
        return "limpo"

    tem_novidade() >> processar() >> notificar() >> limpar()


cap05_condicional()
