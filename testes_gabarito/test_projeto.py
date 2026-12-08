import os

import pytest
from airflow.dag_processing.dagbag import DagBag

PASTA = os.environ["AIRFLOW__CORE__DAGS_FOLDER"]


@pytest.fixture(scope="module")
def dags():
    encontrados = {}
    for arquivo in ("cap12_ingestao.py", "cap12_metricas.py", "cap12_risco.py"):
        bag = DagBag(dag_folder=os.path.join(PASTA, arquivo))
        assert bag.import_errors == {}, bag.import_errors
        encontrados.update(bag.dags)
    return encontrados


def test_tres_dags(dags):
    assert {"cap12_ingestao", "cap12_metricas", "cap12_risco"} <= set(dags)


def test_ingestao_publica_o_asset(dags):
    nomes = [a.name for a in dags["cap12_ingestao"].get_task("carregar").outlets]
    assert nomes == ["aurora_fatos_compras"]


def test_metricas_agendado_pelo_asset(dags):
    assert "aurora_fatos_compras" in repr(dags["cap12_metricas"].timetable.asset_condition)


def test_parametro_padrao_do_risco(dags):
    assert dags["cap12_risco"].params["clientes"] == ["u01"]


def test_branch_da_ingestao(dags):
    checar = dags["cap12_ingestao"].get_task("checar").python_callable
    assert checar([]) == "sem_compras"
    assert checar([{"id": "x"}]) == "carregar"
