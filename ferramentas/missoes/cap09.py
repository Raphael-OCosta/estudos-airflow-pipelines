TITULO = "Testes: do DAG que importa ao componente que funciona"
MISSAO = (
    "Um DAG com erro de importação some da interface em silêncio, e um operador com bug só aparece às 3h da manhã. "
    "Antes de colocar os pipelines do Mercado Aurora numa esteira de CI, você vai escrever com **pytest** o teste "
    "de integridade de todos os DAGs, testes de unidade do hook e do operador (sem chamar a API de verdade) e "
    "testes da estrutura de um DAG."
)
ENTREGA = "escrever testes de integridade com DagBag, testar hook e operador com dublês (monkeypatch) e testar a estrutura e a lógica de um DAG."
LEITURA = [("Data Pipelines with Apache Airflow, 2ª ed., cap. 10 (Testing)", ""),
           ("Data Pipelines with Apache Airflow, 1ª ed., cap. 9 (Testing)", ""),
           ("Boas práticas: testes", "https://airflow.apache.org/docs/apache-airflow/stable/best-practices.html#testing-a-dag")]

PASSOS = [
    ("texto",
     "## Ideia em 30 segundos\n"
     "- **Integridade**: carregar todos os arquivos com `DagBag` e exigir zero erros de importação. É o teste mais "
     "barato e o que mais evita incidentes.\n"
     "- **Unidade**: testar `execute` do operador e os métodos do hook trocando a rede por um **dublê** "
     "(`monkeypatch` do pytest). Rápido, sem API e sem banco.\n"
     "- **Estrutura e lógica**: conferir tarefas, dependências e agenda de um DAG, e chamar a função de uma `@task` "
     "diretamente (`dag.get_task(\"id\").python_callable(...)`).\n"
     "- **DAG inteiro**: `dag.test()`, o que o conferidor deste curso faz por baixo.\n"
     "- Em CI (GitHub Actions, Azure DevOps), rode `pytest` a cada *pull request* (livro, seção 10.1.2).\n\n"
     "Os testes rodam **dentro do contêiner** (onde o Airflow está instalado), com a sua pasta de DAGs no "
     "`PYTHONPATH`. `rodar_pytest(\"arquivo.py\")` executa e mostra o relatório; `conferir_testes(\"n.k\")` confere "
     "se tudo passou."),

    ("teste",
     "**Integridade de todos os DAGs.** Em `test_integridade.py`, crie uma *fixture* de módulo que carrega "
     "`DagBag(dag_folder=os.environ[\"AIRFLOW__CORE__DAGS_FOLDER\"])` (import de `airflow.dag_processing.dagbag`) "
     "e três testes: sem erros de importação, todo DAG tem ao menos uma tarefa, todo DAG tem a tag `\"curso\"`.",
     "test_integridade.py",
     r'''import os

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
        assert "curso" in dag.tags, f"{dag_id} sem a tag curso"'''),

    ("texto",
     "Se um desses testes falhou, ótimo: ele achou um DAG seu sem a tag ou com erro. Corrija o DAG (não o teste) "
     "e rode de novo."),

    ("teste",
     "**O hook pagina certo?** Em `test_hook.py`, escreva uma `SessaoFalsa` com `get(url, params, timeout)` que "
     "devolve páginas de uma lista de 5 avaliações falsas (respeitando `pagina` e `tamanho`) e guarda as chamadas. "
     "Com `AuroraHook(tamanho_pagina=2)` e `monkeypatch.setattr(hook, \"get_conn\", lambda: (sessao, "
     "\"http://falso\"))`, confira que vieram 5 itens em 3 chamadas. Escreva também um teste para "
     "`status_pedido`.",
     "test_hook.py",
     r'''from aurora.hooks import AuroraHook


class RespostaFalsa:
    def __init__(self, corpo):
        self.corpo = corpo

    def raise_for_status(self):
        pass

    def json(self):
        return self.corpo


class SessaoFalsa:
    def __init__(self, itens):
        self.itens = itens
        self.chamadas = []

    def get(self, url, params=None, timeout=None):
        self.chamadas.append((url, dict(params or {})))
        if url.endswith("/pedido"):
            return RespostaFalsa({"id": params["id"], "status": "pronto"})
        p, t = params["pagina"], params["tamanho"]
        return RespostaFalsa({"resultado": self.itens[(p - 1) * t: p * t], "total": len(self.itens)})


def test_paginacao(monkeypatch):
    itens = [{"dia": "2026-01-04", "usuario": f"u{i}", "produto_id": i, "nota": 5} for i in range(5)]
    hook, sessao = AuroraHook(tamanho_pagina=2), SessaoFalsa(itens)
    monkeypatch.setattr(hook, "get_conn", lambda: (sessao, "http://falso"))
    assert list(hook.avaliacoes("2026-01-04", "2026-01-05")) == itens
    assert [c[1]["pagina"] for c in sessao.chamadas] == [1, 2, 3]


def test_status_pedido(monkeypatch):
    hook, sessao = AuroraHook(), SessaoFalsa([])
    monkeypatch.setattr(hook, "get_conn", lambda: (sessao, "http://falso"))
    assert hook.status_pedido("p1") == "pronto"'''),

    ("teste",
     "**O operador grava o CSV?** Em `test_operador.py`, troque `AuroraHook.avaliacoes` por uma função que devolve "
     "2 avaliações falsas (`monkeypatch.setattr(operadores.AuroraHook, \"avaliacoes\", ...)`), crie o operador com "
     "`caminho` dentro de `tmp_path` (numa subpasta que ainda não existe), chame `op.execute(context={})` e confira "
     "o retorno, o cabeçalho e o número de linhas. Teste também que `template_fields` tem os três campos.",
     "test_operador.py",
     r'''from aurora import operadores
from aurora.operadores import AvaliacoesParaCsvOperator

FALSAS = [{"dia": "2026-01-04", "usuario": "u01", "produto_id": 3, "nota": 5},
          {"dia": "2026-01-04", "usuario": "u02", "produto_id": 7, "nota": 2}]


def test_grava_csv(tmp_path, monkeypatch):
    monkeypatch.setattr(operadores.AuroraHook, "avaliacoes", lambda self, inicio, fim: iter(FALSAS))
    destino = tmp_path / "sub" / "avaliacoes.csv"
    op = AvaliacoesParaCsvOperator(task_id="t", inicio="2026-01-04", fim="2026-01-05", caminho=str(destino))
    assert op.execute(context={}) == 2
    linhas = destino.read_text(encoding="utf-8").splitlines()
    assert linhas[0] == "dia,usuario,produto_id,nota"
    assert len(linhas) == 3


def test_campos_de_template():
    assert set(AvaliacoesParaCsvOperator.template_fields) == {"inicio", "fim", "caminho"}'''),

    ("teste",
     "**Estrutura e lógica de um DAG.** Em `test_dags.py`, carregue só o arquivo `cap07_carga.py` com `DagBag` e "
     "confira: as tarefas são `carregar`, `extrair` e `resumir`; `extrair` vem antes de `carregar`, que vem antes "
     "de `resumir`; a agenda é uma `CronDataIntervalTimetable`. Depois carregue `cap05_ramos.py` e chame a função "
     "do branch: `dag.get_task(\"escolher\").python_callable(logical_date=...)` com um sábado e uma segunda.",
     "test_dags.py",
     r'''import os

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
    assert escolher(logical_date=segunda) == "relatorio_dia_util"'''),

    ("texto",
     "## Para fixar\n"
     "- Pirâmide de testes no Airflow: muitos testes de **integridade e unidade** (segundos), alguns de "
     "**estrutura**, poucos de **DAG inteiro** com `dag.test()` contra sistemas reais ou contêineres (livro, seções "
     "10.2 a 10.4).\n"
     "- Lógica de negócio em funções puras (recebem dados, devolvem dados) é fácil de testar. Deixe a tarefa como "
     "uma casca fina que chama essas funções.\n"
     "- Ambientes DTAP (desenvolvimento, teste, aceitação, produção) com conexões diferentes e o mesmo código "
     "(seção 10.4.3)."),
]
