import pendulum
from airflow.sdk import dag, task


@dag(schedule="@daily", catchup=False, start_date=pendulum.datetime(2026, 1, 1, tz="America/Sao_Paulo"),
     tags=["curso", "cap05"])
def cap05_ramos():
    @task.branch
    def escolher(logical_date=None):
        return "relatorio_fim_de_semana" if logical_date.weekday() >= 5 else "relatorio_dia_util"

    @task.bash
    def relatorio_dia_util():
        return "echo 'relatório completo de dia útil'"

    @task.bash
    def relatorio_fim_de_semana():
        return "echo 'relatório resumido de fim de semana'"

    @task(trigger_rule="none_failed_min_one_success")
    def publicar():
        return "publicado"

    escolher() >> [relatorio_dia_util(), relatorio_fim_de_semana()] >> publicar()


cap05_ramos()
