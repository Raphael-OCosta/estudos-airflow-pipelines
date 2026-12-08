TITULO = "Boas práticas, confiabilidade e versões de DAG"
MISSAO = (
    "O Mercado Aurora já tem dezenas de DAGs, e agora o problema é manter tudo sob controle: relatórios quase "
    "iguais copiados e colados, alertas que ninguém recebe, a API derrubada por excesso de chamadas paralelas e "
    "dúvidas sobre qual versão do código rodou ontem. Você vai aplicar as boas práticas do livro e os recursos de "
    "confiabilidade e de versionamento do Airflow 3."
)
ENTREGA = "gerar DAGs com fábrica, configurar retentativas, tempo limite e alertas de falha, limitar concorrência com pools e acompanhar versões de DAG."
LEITURA = [("Data Pipelines with Apache Airflow, 2ª ed., cap. 12 (Best practices)", ""),
           ("Data Pipelines with Apache Airflow, 1ª ed., cap. 11 (Best practices)", ""),
           ("Practical Guide to Apache Airflow 3, cap. 3 e 4 (retries, UI e dag versioning)", ""),
           ("Boas práticas oficiais", "https://airflow.apache.org/docs/apache-airflow/stable/best-practices.html"),
           ("Versionamento de DAG", "https://airflow.apache.org/docs/apache-airflow/stable/administration-and-deployment/dag-bundles.html")]

PASSOS = [
    ("texto",
     "## Ideia em 30 segundos\n"
     "- **DAG limpo**: estilo consistente (ruff), credenciais em conexões, configuração em um lugar, nada de "
     "processamento no topo do arquivo.\n"
     "- **Fábrica**: uma função que recebe parâmetros e devolve um DAG; um laço cria as variações. Menos código "
     "repetido.\n"
     "- **Confiabilidade**: `retries`, `retry_delay`, `retry_exponential_backoff`, `execution_timeout` e "
     "*callbacks* (`on_failure_callback`) para avisar alguém. `default_args` aplica isso a todas as tarefas.\n"
     "- **Concorrência**: `max_active_runs`, `max_active_tasks` no DAG; **pools** limitam quantas tarefas, de "
     "qualquer DAG, usam um recurso ao mesmo tempo.\n"
     "- **Versões de DAG** (Airflow 3): cada mudança na estrutura vira uma nova versão, e a interface mostra qual "
     "versão rodou em cada execução. Com um `GitDagBundle`, a versão aponta para o commit."),

    ("dag",
     "**Fábrica de DAGs.** Em `cap10_fabrica.py`, escreva `criar_relatorio(categoria)` que devolve um DAG "
     "`cap10_relatorio_<categoria>` (agenda `@daily`, `catchup=False`, tags `[\"curso\", \"cap10\", categoria]`, "
     "`doc_md` com uma linha explicando, `default_args={\"owner\": \"dados\", \"retries\": 1}`) com uma tarefa "
     "`vendas` (`@task`) que soma o faturamento das compras da categoria no dia `ds` (de `ds` a `ds + 1`) e grava em "
     "`/opt/airflow/dados/cap10/<categoria>_<ds>.txt` (2 casas). Crie os DAGs de `hortifruti`, `laticinios` e "
     "`mercearia` num laço. O conferidor roda o de `hortifruti`.",
     "cap10_fabrica.py",
     r'''import os
from datetime import date, timedelta

import pendulum
import requests
from airflow.sdk import dag, task

API = "http://api-aurora:5000"
CATEGORIAS = ["hortifruti", "laticinios", "mercearia"]


def criar_relatorio(categoria):
    @dag(dag_id=f"cap10_relatorio_{categoria}", schedule="@daily", catchup=False,
         start_date=pendulum.datetime(2026, 1, 1, tz="America/Sao_Paulo"),
         tags=["curso", "cap10", categoria], default_args={"owner": "dados", "retries": 1},
         doc_md=f"Faturamento diário da categoria **{categoria}**. Gerado por `criar_relatorio`.")
    def relatorio():
        @task
        def vendas(ds=None):
            fim = (date.fromisoformat(ds) + timedelta(days=1)).isoformat()
            produtos = {p["id"]: p for p in requests.get(f"{API}/produtos", timeout=10).json()}
            eventos = requests.get(f"{API}/eventos", params={"inicio": ds, "fim": fim}, timeout=10).json()
            total = sum(produtos[e["produto_id"]]["preco"] * e["quantidade"] for e in eventos
                        if e["tipo"] == "compra" and produtos[e["produto_id"]]["categoria"] == categoria)
            os.makedirs("/opt/airflow/dados/cap10", exist_ok=True)
            with open(f"/opt/airflow/dados/cap10/{categoria}_{ds}.txt", "w") as f:
                f.write(f"{total:.2f}")
            return round(total, 2)

        vendas()

    return relatorio()


for _categoria in CATEGORIAS:
    criar_relatorio(_categoria)''',
     {"dag": "cap10_relatorio_hortifruti", "data": "2026-01-05",
      "checagem": 'resultado = open("/opt/airflow/dados/cap10/hortifruti_2026-01-05.txt").read()'}),

    ("dag",
     "**Falhar bem.** Crie `cap10_confiavel` (sem agenda) com `default_args={\"retries\": 2, \"retry_delay\": "
     "timedelta(seconds=1), \"retry_exponential_backoff\": True, \"execution_timeout\": timedelta(minutes=2), "
     "\"on_failure_callback\": avisar_falha}`, onde `avisar_falha(context)` grava em "
     "`/opt/airflow/dados/cap10/alerta.txt` a linha `\"<dag_id>.<task_id> falhou\"` (use `context[\"ti\"]`). "
     "Tarefas, em sequência:\n"
     "1. `buscar` (`@task`): chama `/instavel` com `chave=\"cap10\"` (dá certo na terceira tentativa);\n"
     "2. `validar` (`@task(retries=0)`): levanta `ValueError(\"estoque negativo\")` (falha de verdade, não adianta "
     "tentar de novo);\n"
     "3. `publicar` (`@task`);\n"
     "4. `limpar` (`@task(trigger_rule=\"all_done\")`).\n\n"
     "Antes de rodar, preveja o estado final de cada tarefa e do DAG.",
     "cap10_confiavel.py",
     r'''import os
from datetime import timedelta

import pendulum
import requests
from airflow.sdk import dag, task


def avisar_falha(context):
    ti = context["ti"]
    os.makedirs("/opt/airflow/dados/cap10", exist_ok=True)
    with open("/opt/airflow/dados/cap10/alerta.txt", "w") as f:
        f.write(f"{ti.dag_id}.{ti.task_id} falhou")


@dag(schedule=None, start_date=pendulum.datetime(2026, 1, 1, tz="America/Sao_Paulo"), tags=["curso", "cap10"],
     default_args={"retries": 2, "retry_delay": timedelta(seconds=1), "retry_exponential_backoff": True,
                   "execution_timeout": timedelta(minutes=2), "on_failure_callback": avisar_falha})
def cap10_confiavel():
    @task
    def buscar():
        r = requests.get("http://api-aurora:5000/instavel", params={"chave": "cap10"}, timeout=10)
        r.raise_for_status()
        return r.json()

    @task(retries=0)
    def validar():
        raise ValueError("estoque negativo")

    @task
    def publicar():
        return "publicado"

    @task(trigger_rule="all_done")
    def limpar():
        return "limpo"

    buscar() >> validar() >> publicar() >> limpar()


cap10_confiavel()''',
     {"checagem": 'resultado = open("/opt/airflow/dados/cap10/alerta.txt").read()'}),

    ("texto",
     "O DAG terminou `failed`, como devia: `validar` falhou, `publicar` ficou `upstream_failed`, o *callback* "
     "deixou o alerta e `limpar` rodou mesmo assim. Em produção, o callback manda mensagem para Teams, Slack ou "
     "e-mail (há *notifiers* prontos nos providers). O Airflow 3 removeu o SLA do Airflow 2; o substituto são os "
     "**Deadline Alerts** (alerta se a execução não terminar até um horário)."),

    ("pronto",
     "**Criar um pool.** A API Aurora aguenta 2 chamadas simultâneas. Crie o pool `api_aurora` com 2 vagas.",
     r'''airflow("pools", "set", "api_aurora", "2", "Limite de chamadas simultâneas à API Aurora")
airflow("pools", "list")'''),

    ("dag",
     "**Concorrência sob controle.** Crie `cap10_concorrencia` (sem agenda, `max_active_runs=1`, "
     "`max_active_tasks=4`) com `status_pedido` (`@task(pool=\"api_aurora\")`) mapeado sobre os pedidos "
     "`[\"a1\", \"a2\", \"a3\", \"a4\", \"a5\", \"a6\"]`. A função consulta `/pedido?id=<pedido>` e devolve o "
     "status; depois, `resumo(status)` (`@task`) devolve quantos vieram. No scheduler de verdade, no máximo 2 "
     "cópias rodam juntas por causa do pool.",
     "cap10_concorrencia.py",
     r'''import pendulum
import requests
from airflow.sdk import dag, task


@dag(schedule=None, start_date=pendulum.datetime(2026, 1, 1, tz="America/Sao_Paulo"), tags=["curso", "cap10"],
     max_active_runs=1, max_active_tasks=4)
def cap10_concorrencia():
    @task(pool="api_aurora")
    def status_pedido(pedido):
        return requests.get("http://api-aurora:5000/pedido", params={"id": pedido}, timeout=10).json()["status"]

    @task
    def resumo(status):
        return len(list(status))

    resumo(status_pedido.expand(pedido=["a1", "a2", "a3", "a4", "a5", "a6"]))


cap10_concorrencia()'''),

    ("tarefa",
     "**Versões de DAG.** Grave com Python, na sua pasta de DAGs (`pasta_dags()`), "
     "o arquivo `cap10_versionado.py` com um DAG `cap10_versionado` de **uma** tarefa, espere ele aparecer, dispare e "
     "espere uma execução. Depois regrave o arquivo com **duas** tarefas, espere a versão 2 aparecer em "
     "`api(\"GET\", \"/dags/cap10_versionado/dagVersions\")` e mostre `version_number` e `bundle_name` de cada "
     "versão. Na interface, o seletor de versão no **Graph** mostra as duas.",
     r'''import time
V1 = """import pendulum
from airflow.sdk import DAG
from airflow.providers.standard.operators.empty import EmptyOperator
with DAG(dag_id="cap10_versionado", schedule=None, tags=["curso", "cap10"],
         start_date=pendulum.datetime(2026, 1, 1, tz="America/Sao_Paulo")):
    EmptyOperator(task_id="extrair")
"""
V2 = V1 + '    EmptyOperator(task_id="carregar")\n'
arquivo = pasta_dags() / "cap10_versionado.py"
arquivo.write_text(V1, encoding="utf-8")
print("v1:", esperar_run("cap10_versionado", disparar("cap10_versionado")))
arquivo.write_text(V2, encoding="utf-8")
for _ in range(60):
    versoes = api("GET", "/dags/cap10_versionado/dagVersions")["dag_versions"]
    if len(versoes) >= 2:
        break
    time.sleep(3)
[(v["version_number"], v["bundle_name"]) for v in versoes]'''),

    ("texto",
     "## Checklist de boas práticas (livro, cap. 12)\n"
     "1. Nada de consulta a banco/API no topo do arquivo: o DAG Processor relê o arquivo o tempo todo.\n"
     "2. Datas vêm do contexto (`data_interval_*`), nunca de `now()`.\n"
     "3. Tarefas idempotentes e determinísticas; dados intermediários em armazenamento compartilhado, não no disco "
     "do worker.\n"
     "4. Mande o trabalho pesado para quem sabe fazer (banco, Spark, dbt); o Airflow orquestra.\n"
     "5. Agenda explícita, `catchup` explícito, `start_date` fixo (nunca dinâmico).\n"
     "6. Grupos de tarefas para leitura, mapeamento dinâmico para listas que mudam, fábricas para variações."),
]
