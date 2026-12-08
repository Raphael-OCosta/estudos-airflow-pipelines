import os

import pendulum
from airflow.dag_processing.dagbag import DagBag
from airflow.timetables.interval import CronDataIntervalTimetable

PASTA = os.environ["AIRFLOW__CORE__DAGS_FOLDER"]


def carregar(arquivo, dag_id):
    bag = DagBag(dag_folder=os.path.join(PASTA, arquivo))
    assert bag.import_errors == {}
    return bag.dags[dag_id]


def test_estrutura_da_carga():
    dag = carregar("cap07_carga.py", "cap07_carga")
    assert sorted(dag.task_ids) == ["carregar", "extrair", "resumir"]
    assert dag.get_task("extrair").downstream_task_ids == {"carregar"}
    assert dag.get_task("carregar").downstream_task_ids == {"resumir"}
    assert isinstance(dag.timetable, CronDataIntervalTimetable)


def test_ramo_por_dia_da_semana():
    escolher = carregar("cap05_ramos.py", "cap05_ramos").get_task("escolher").python_callable
    sabado = pendulum.datetime(2026, 1, 10, tz="America/Sao_Paulo")
    segunda = pendulum.datetime(2026, 1, 12, tz="America/Sao_Paulo")
    assert escolher(logical_date=sabado) == "relatorio_fim_de_semana"
    assert escolher(logical_date=segunda) == "relatorio_dia_util"
