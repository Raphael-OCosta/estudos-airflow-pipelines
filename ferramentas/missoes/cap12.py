TITULO = "Projeto final: o pipeline diário do Mercado Aurora"
MISSAO = (
    "Hora de juntar tudo, como nos projetos dos livros (o NYC da 2ª ed., cap. 13, a newsletter do Practical Guide e "
    "a inferência do cap. 7). Você vai entregar três DAGs que conversam entre si:\n\n"
    "1. **`cap12_ingestao`**: todo dia, por intervalo, busca eventos e produtos, decide se há compras, carrega o "
    "fato no armazém de forma idempotente e publica o asset `aurora_fatos_compras`;\n"
    "2. **`cap12_metricas`**: roda quando o asset é atualizado, calcula as métricas de cada categoria em paralelo "
    "(mapeamento dinâmico) e escreve o relatório do dia;\n"
    "3. **`cap12_risco`**: inferência sob demanda, disparada pela API com a lista de clientes.\n\n"
    "No fim, você dispara o fluxo inteiro pela API e testa o projeto com pytest."
)
ENTREGA = "projetar e entregar um pipeline completo com intervalos, branch, carga idempotente, assets, mapeamento dinâmico, parâmetros, API REST e testes."
LEITURA = [("Data Pipelines with Apache Airflow, 2ª ed., cap. 13 e 14 (projetos)", ""),
           ("Data Pipelines with Apache Airflow, 1ª ed., cap. 14 (projeto NYC)", ""),
           ("Practical Guide to Apache Airflow 3, cap. 2, 4 e 7", "")]

PASSOS = [
    ("texto",
     "## O desenho\n"
     "```\ncap12_ingestao (diário, por intervalo)\n"
     "  criar_tabelas >> extrair >> checar --(há compras)--> carregar ==> asset aurora_fatos_compras\n"
     "                                    \\-(sem compras)--> sem_compras\n\n"
     "cap12_metricas (quando o asset atualiza)\n"
     "  descobrir_dia >> categorias >> metricas_categoria[expand] >> relatorio\n\n"
     "cap12_risco (sob demanda, conf={\"clientes\": [...]})\n"
     "  clientes >> pontuar[expand] >> salvar\n```\n"
     "Tabelas no `dw`: `aurora.fatos_compras` (uma linha por compra, com categoria e valor), "
     "`aurora.vendas_dia` (métricas por dia e categoria) e `aurora.risco_clientes`."),

    ("dag",
     "**Ingestão.** Crie `cap12_ingestao` (`CronDataIntervalTimetable(\"@daily\", timezone=\"America/Sao_Paulo\")`, "
     "`catchup=False`, `default_args={\"retries\": 2, \"retry_delay\": timedelta(seconds=2)}`):\n"
     "1. `criar_tabelas` (SQLExecuteQueryOperator em `dw`): `CREATE TABLE IF NOT EXISTS aurora.fatos_compras (id "
     "TEXT PRIMARY KEY, dia DATE, usuario TEXT, produto_id INT, categoria TEXT, quantidade INT, valor NUMERIC(10,2))` "
     "e `aurora.vendas_dia (dia DATE, categoria TEXT, pedidos INT, itens INT, faturamento NUMERIC(10,2), PRIMARY KEY "
     "(dia, categoria))` (crie o schema `aurora` se não existir);\n"
     "2. `extrair` (`@task`, com `HttpHook`): eventos do intervalo e produtos; devolve só as compras, cada uma com "
     "`categoria` e `valor = preco * quantidade` (2 casas);\n"
     "3. `checar(compras)` (`@task.branch`): `\"carregar\"` se houver compras, senão `\"sem_compras\"`;\n"
     "4. `carregar(compras)` (`@task(outlets=[FATOS])`): apaga o dia e insere; `yield Metadata(FATOS, {\"dia\": "
     "dia, \"linhas\": n})`;\n"
     "5. `sem_compras` (EmptyOperator).\n\n"
     "`FATOS = Asset(\"aurora_fatos_compras\")`. Atenção: `carregar` recebe a lista, então ela também depende de "
     "`extrair`; e `checar` precisa vir antes dela.",
     "cap12_ingestao.py",
     r'''from datetime import timedelta

import pendulum
from airflow.sdk import Asset, DAG, Metadata, task
from airflow.providers.common.sql.operators.sql import SQLExecuteQueryOperator
from airflow.providers.http.hooks.http import HttpHook
from airflow.providers.postgres.hooks.postgres import PostgresHook
from airflow.providers.standard.operators.empty import EmptyOperator
from airflow.timetables.interval import CronDataIntervalTimetable

FATOS = Asset("aurora_fatos_compras")
TABELAS = """
CREATE SCHEMA IF NOT EXISTS aurora;
CREATE TABLE IF NOT EXISTS aurora.fatos_compras (id TEXT PRIMARY KEY, dia DATE, usuario TEXT, produto_id INT,
  categoria TEXT, quantidade INT, valor NUMERIC(10,2));
CREATE TABLE IF NOT EXISTS aurora.vendas_dia (dia DATE, categoria TEXT, pedidos INT, itens INT,
  faturamento NUMERIC(10,2), PRIMARY KEY (dia, categoria));
"""

with DAG(dag_id="cap12_ingestao", schedule=CronDataIntervalTimetable("@daily", timezone="America/Sao_Paulo"),
         start_date=pendulum.datetime(2026, 1, 1, tz="America/Sao_Paulo"), catchup=False,
         default_args={"retries": 2, "retry_delay": timedelta(seconds=2)}, tags=["curso", "cap12"],
         doc_md="Ingestão diária das compras do Mercado Aurora no armazém (projeto final).") as dag:

    criar_tabelas = SQLExecuteQueryOperator(task_id="criar_tabelas", conn_id="dw", sql=TABELAS)

    @task
    def extrair(data_interval_start=None, data_interval_end=None):
        api = HttpHook(method="GET", http_conn_id="api_aurora")
        produtos = {p["id"]: p for p in api.run("produtos").json()}
        eventos = api.run("eventos", data={"inicio": data_interval_start.strftime("%Y-%m-%d"),
                                           "fim": data_interval_end.strftime("%Y-%m-%d")}).json()
        return [{**e, "categoria": produtos[e["produto_id"]]["categoria"],
                 "valor": round(produtos[e["produto_id"]]["preco"] * e["quantidade"], 2)}
                for e in eventos if e["tipo"] == "compra"]

    @task.branch
    def checar(compras):
        return "carregar" if compras else "sem_compras"

    @task(outlets=[FATOS])
    def carregar(compras, data_interval_start=None):
        dia = data_interval_start.strftime("%Y-%m-%d")
        hook = PostgresHook(postgres_conn_id="dw")
        hook.run("DELETE FROM aurora.fatos_compras WHERE dia = %s", parameters=(dia,))
        hook.insert_rows("aurora.fatos_compras",
                         [(c["id"], dia, c["usuario"], c["produto_id"], c["categoria"], c["quantidade"], c["valor"])
                          for c in compras],
                         target_fields=["id", "dia", "usuario", "produto_id", "categoria", "quantidade", "valor"])
        yield Metadata(FATOS, {"dia": dia, "linhas": len(compras)})

    sem_compras = EmptyOperator(task_id="sem_compras")

    compras = extrair()
    decisao = checar(compras)
    criar_tabelas >> compras
    decisao >> [carregar(compras), sem_compras]''',
     {"data": "2026-01-05",
      "checagem": ('from airflow.providers.postgres.hooks.postgres import PostgresHook\n'
                   'r = PostgresHook(postgres_conn_id="dw").get_first("SELECT count(*), sum(valor)::text '
                   'FROM aurora.fatos_compras WHERE dia = \'2026-01-04\'")\n'
                   'resultado = list(r)')}),

    ("dag",
     "**Métricas por categoria.** Crie `cap12_metricas` com `schedule=[Asset(\"aurora_fatos_compras\")]` e "
     "`params={\"dia\": Param(\"2026-01-04\", type=\"string\")}`:\n"
     "1. `descobrir_dia` (`@task`): se `triggering_asset_events` trouxer eventos do asset, usa o `extra[\"dia\"]` do "
     "último; senão, `params[\"dia\"]` (útil para rodar à mão);\n"
     "2. `categorias(dia)` (`@task`): categorias distintas de `aurora.fatos_compras` no dia, ordenadas;\n"
     "3. `metricas_categoria(categoria, dia)` (`@task`, mapeada com `partial(dia=...).expand(categoria=...)`): "
     "calcula `pedidos` (compras), `itens` (soma de quantidade) e `faturamento` (soma de valor), faz *upsert* em "
     "`aurora.vendas_dia` (`INSERT ... ON CONFLICT (dia, categoria) DO UPDATE`) e devolve o dicionário;\n"
     "4. `relatorio(dia, metricas)` (`@task`): grava `/opt/airflow/dados/cap12/relatorio_<dia>.md` com um título "
     "`# Vendas de <dia>` e uma tabela Markdown `| categoria | pedidos | itens | faturamento |`, ordenada por "
     "faturamento decrescente (faturamento com 2 casas).\n\n"
     "O conferidor roda com `conf={\"dia\": \"2026-01-04\"}`.",
     "cap12_metricas.py",
     r'''import os

import pendulum
from airflow.sdk import Asset, Param, dag, task
from airflow.providers.postgres.hooks.postgres import PostgresHook

FATOS = Asset("aurora_fatos_compras")


@dag(schedule=[FATOS], start_date=pendulum.datetime(2026, 1, 1, tz="America/Sao_Paulo"),
     params={"dia": Param("2026-01-04", type="string")}, tags=["curso", "cap12"])
def cap12_metricas():
    @task
    def descobrir_dia(triggering_asset_events=None, params=None):
        eventos = list(triggering_asset_events[FATOS]) if triggering_asset_events else []
        return eventos[-1].extra["dia"] if eventos else params["dia"]

    @task
    def categorias(dia):
        linhas = PostgresHook(postgres_conn_id="dw").get_records(
            "SELECT DISTINCT categoria FROM aurora.fatos_compras WHERE dia = %s ORDER BY 1", parameters=(dia,))
        return [l[0] for l in linhas]

    @task
    def metricas_categoria(categoria, dia):
        hook = PostgresHook(postgres_conn_id="dw")
        pedidos, itens, faturamento = hook.get_first(
            "SELECT count(*), sum(quantidade), sum(valor) FROM aurora.fatos_compras WHERE dia = %s AND categoria = %s",
            parameters=(dia, categoria))
        hook.run("""INSERT INTO aurora.vendas_dia (dia, categoria, pedidos, itens, faturamento)
                    VALUES (%s, %s, %s, %s, %s)
                    ON CONFLICT (dia, categoria) DO UPDATE
                    SET pedidos = EXCLUDED.pedidos, itens = EXCLUDED.itens, faturamento = EXCLUDED.faturamento""",
                 parameters=(dia, categoria, pedidos, itens, faturamento))
        return {"categoria": categoria, "pedidos": pedidos, "itens": int(itens), "faturamento": float(faturamento)}

    @task
    def relatorio(dia, metricas):
        linhas = sorted(metricas, key=lambda m: -m["faturamento"])
        texto = [f"# Vendas de {dia}", "", "| categoria | pedidos | itens | faturamento |", "|---|---|---|---|"]
        texto += [f"| {m['categoria']} | {m['pedidos']} | {m['itens']} | {m['faturamento']:.2f} |" for m in linhas]
        os.makedirs("/opt/airflow/dados/cap12", exist_ok=True)
        caminho = f"/opt/airflow/dados/cap12/relatorio_{dia}.md"
        with open(caminho, "w", encoding="utf-8") as f:
            f.write("\n".join(texto) + "\n")
        return caminho

    dia = descobrir_dia()
    relatorio(dia, metricas_categoria.partial(dia=dia).expand(categoria=categorias(dia)))


cap12_metricas()''',
     {"conf": {"dia": "2026-01-04"}, "data": "2026-01-05",
      "checagem": 'resultado = open("/opt/airflow/dados/cap12/relatorio_2026-01-04.md", encoding="utf-8").read().splitlines()'}),

    ("dag",
     "**Risco sob demanda.** Crie `cap12_risco` (sem agenda, `params={\"clientes\": Param([\"u01\"], "
     "type=\"array\")}`):\n"
     "1. `clientes` (`@task`): devolve `params[\"clientes\"]`;\n"
     "2. `pontuar(cliente)` (`@task`, mapeada sobre os clientes): `POST /pontuar` com `HttpHook(method=\"POST\", "
     "http_conn_id=\"api_aurora\").run(\"pontuar\", json={\"cliente\": cliente})` e devolve o JSON;\n"
     "3. `salvar(riscos)` (`@task`): cria se preciso `aurora.risco_clientes (cliente TEXT PRIMARY KEY, risco "
     "NUMERIC(4,2), faixa TEXT)`, faz *upsert* de cada cliente com `faixa = \"alto\"` se risco >= 0.5, senão "
     "`\"baixo\"`, e devolve quantos são de risco alto.\n\n"
     "O conferidor dispara com `conf={\"clientes\": [\"u03\", \"u07\", \"u11\", \"u19\"]}`.",
     "cap12_risco.py",
     r'''import pendulum
from airflow.sdk import Param, dag, task
from airflow.providers.http.hooks.http import HttpHook
from airflow.providers.postgres.hooks.postgres import PostgresHook


@dag(schedule=None, start_date=pendulum.datetime(2026, 1, 1, tz="America/Sao_Paulo"),
     params={"clientes": Param(["u01"], type="array")}, tags=["curso", "cap12"])
def cap12_risco():
    @task
    def clientes(params=None):
        return params["clientes"]

    @task
    def pontuar(cliente):
        return HttpHook(method="POST", http_conn_id="api_aurora").run("pontuar", json={"cliente": cliente}).json()

    @task
    def salvar(riscos):
        hook = PostgresHook(postgres_conn_id="dw")
        hook.run("""CREATE SCHEMA IF NOT EXISTS aurora;
                    CREATE TABLE IF NOT EXISTS aurora.risco_clientes
                    (cliente TEXT PRIMARY KEY, risco NUMERIC(4,2), faixa TEXT)""")
        altos = 0
        for r in riscos:
            faixa = "alto" if r["risco"] >= 0.5 else "baixo"
            altos += faixa == "alto"
            hook.run("""INSERT INTO aurora.risco_clientes (cliente, risco, faixa) VALUES (%s, %s, %s)
                        ON CONFLICT (cliente) DO UPDATE SET risco = EXCLUDED.risco, faixa = EXCLUDED.faixa""",
                     parameters=(r["cliente"], r["risco"], faixa))
        return altos

    salvar(pontuar.expand(cliente=clientes()))


cap12_risco()''',
     {"conf": {"clientes": ["u03", "u07", "u11", "u19"]},
      "checagem": ('from airflow.providers.postgres.hooks.postgres import PostgresHook\n'
                   'resultado = [[c, str(r), f] for c, r, f in PostgresHook(postgres_conn_id="dw").get_records('
                   '"SELECT cliente, risco, faixa FROM aurora.risco_clientes WHERE cliente IN '
                   '(\'u03\', \'u07\', \'u11\', \'u19\') ORDER BY cliente")]')}),

    ("tarefa",
     "**O fluxo inteiro, de verdade.** Pela API: despause `cap12_metricas`; dispare `cap12_ingestao` com "
     "`logical_date=\"2026-01-07T00:00:00-03:00\"` (o intervalo será o dia 06/01) e espere; espere a execução "
     "`asset_triggered` de `cap12_metricas` aparecer e terminar; leia `dados(\"cap12/relatorio_2026-01-06.md\")`. Por "
     "fim, dispare `cap12_risco` para `[\"u02\", \"u05\"]` e espere.",
     r'''import time
esperar_dag("cap12_metricas")
api("PATCH", "/dags/cap12_metricas", is_paused=False)
antes = {r["dag_run_id"] for r in api("GET", "/dags/cap12_metricas/dagRuns")["dag_runs"]}
run_id = disparar("cap12_ingestao", logical_date="2026-01-07T00:00:00-03:00")
print("ingestão:", esperar_run("cap12_ingestao", run_id))
for _ in range(60):
    novos = [r for r in api("GET", "/dags/cap12_metricas/dagRuns")["dag_runs"] if r["dag_run_id"] not in antes]
    if novos:
        break
    time.sleep(3)
print("métricas:", esperar_run("cap12_metricas", novos[0]["dag_run_id"]))
print(dados("cap12/relatorio_2026-01-06.md").read_text(encoding="utf-8"))
print("risco:", esperar_run("cap12_risco", disparar("cap12_risco", conf={"clientes": ["u02", "u05"]})))'''),

    ("teste",
     "**Testes do projeto.** Em `test_projeto.py`, carregue os três arquivos `cap12_*.py` com `DagBag` e teste: "
     "nenhum erro de importação; `cap12_ingestao` tem o asset `aurora_fatos_compras` nos `outlets` de `carregar`; "
     "`cap12_metricas` é agendado por esse asset (o nome aparece em `dag.timetable.asset_condition`); o padrão de "
     "`clientes` em `cap12_risco` é `[\"u01\"]`; e a função do branch `checar` devolve `\"sem_compras\"` para lista "
     "vazia e `\"carregar\"` para uma lista com item.",
     "test_projeto.py",
     r'''import os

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
    assert checar([{"id": "x"}]) == "carregar"'''),

    ("texto",
     "## Você terminou o curso\n"
     "Revise o que construiu: agendamento por intervalo, carga idempotente, branch, assets, mapeamento dinâmico, "
     "parâmetros validados, API REST, componentes próprios e testes. Próximos passos sugeridos:\n"
     "- **Astro CLI** (`astro dev start`) para um ambiente local igual ao de produção da Astronomer;\n"
     "- **Cosmos** para orquestrar projetos dbt como grupos de tarefas;\n"
     "- **GitDagBundle** para publicar DAGs direto do Git, com versão por commit;\n"
     "- o **Apache Airflow Job** do Microsoft Fabric, se o seu dia a dia é Fabric.\n\n"
     "Para limpar o ambiente: `parar()` mantém tudo; `docker compose down -v` (no terminal, na pasta do curso) "
     "apaga bancos e logs."),
]
