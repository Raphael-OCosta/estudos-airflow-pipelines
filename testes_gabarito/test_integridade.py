import os

import pytest
from airflow.dag_processing.dagbag import DagBag


@pytest.fixture(scope="module")
def bag():
    return DagBag(dag_folder=os.environ["AIRFLOW__CORE__DAGS_FOLDER"])


def test_sem_erros_de_importacao(bag):
    assert bag.import_errors == {}, bag.import_errors


def test_todo_dag_tem_tarefas(bag):
    for dag_id, dag in bag.dags.items():
        assert dag.tasks, f"{dag_id} não tem tarefas"


def test_todo_dag_tem_tag_do_curso(bag):
    for dag_id, dag in bag.dags.items():
        assert "curso" in dag.tags, f"{dag_id} sem a tag curso"
