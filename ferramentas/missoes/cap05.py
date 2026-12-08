TITULO = "Dependências, ramificações e tarefas dinâmicas"
MISSAO = (
    "O pipeline do Mercado Aurora cresceu: busca produtos e eventos em paralelo, faz um relatório diferente no fim "
    "de semana, pula etapas quando não há dado novo e calcula vendas por categoria, sem saber de antemão quantas "
    "categorias existem. Você vai desenhar esse fluxo com fan-out/fan-in, ramificações, regras de disparo, grupos e "
    "**mapeamento dinâmico de tarefas**."
)
ENTREGA = "montar fan-out/fan-in, ramificar com @task.branch, controlar trigger rules, pular etapas com short circuit, agrupar tarefas e mapear tarefas com expand."
LEITURA = [("Data Pipelines with Apache Airflow, 2ª ed., cap. 6 (Defining dependencies between tasks)", ""),
           ("Data Pipelines with Apache Airflow, 2ª ed., seção 12.1.8 (Dynamic Task Mapping)", ""),
           ("Practical Guide to Apache Airflow 3, seção 3.1 (Dynamic task mapping)", ""),
           ("Trigger rules", "https://airflow.apache.org/docs/apache-airflow/stable/core-concepts/dags.html#trigger-rules"),
           ("Dynamic Task Mapping", "https://airflow.apache.org/docs/apache-airflow/stable/authoring-and-scheduling/dynamic-task-mapping.html")]

INI = 'start_date=pendulum.datetime(2026, 1, 1, tz="America/Sao_Paulo")'

PASSOS = [
    ("texto",
     "## Ideia em 30 segundos\n"
     "- `a >> [b, c] >> d`: **fan-out** (b e c em paralelo) e **fan-in** (d espera os dois). `chain(a, [b, c], d)` "
     "faz o mesmo.\n"
     "- **Ramificação**: `@task.branch` devolve o `task_id` (ou a lista de ids) que deve seguir; as outras viram "
     "`skipped`.\n"
     "- **Trigger rule** decide quando uma tarefa roda: `all_success` (padrão), `all_done`, `one_failed`, "
     "`none_failed`, `none_failed_min_one_success` (a certa depois de um branch).\n"
     "- `@task.short_circuit`: se devolver `False`, pula o que vem depois.\n"
     "- `TaskGroup`/`@task_group`: organiza visualmente; os ids viram `grupo.tarefa`.\n"
     "- **Mapeamento dinâmico**: `minha_tarefa.expand(x=lista)` cria uma cópia da tarefa por item, decidida **na "
     "hora de rodar**. `partial(...)` fixa os argumentos que não variam."),

    ("dag",
     "**Fan-out e fan-in.** Crie `cap05_paralelo` (sem agenda) com: `inicio` (EmptyOperator); `buscar_produtos` e "
     "`buscar_eventos` (`@task`, em paralelo; eventos de 2026-01-04 a 2026-01-05); `faturamento` (`@task`) que "
     "recebe as duas listas, soma `preco * quantidade` das **compras** e devolve o valor com 2 casas, gravando em "
     "`/opt/airflow/dados/cap05/faturamento.txt`; e `fim` (EmptyOperator).\n"
     "Fluxo: `inicio >> [produtos, eventos]`, os dois alimentam `faturamento`, que vai para `fim`.",
     "cap05_paralelo.py",
     r'''import os

import pendulum
import requests
from airflow.sdk import dag, task
from airflow.providers.standard.operators.empty import EmptyOperator

API = "http://api-aurora:5000"


@dag(schedule=None, start_date=pendulum.datetime(2026, 1, 1, tz="America/Sao_Paulo"), tags=["curso", "cap05"])
def cap05_paralelo():
    inicio, fim = EmptyOperator(task_id="inicio"), EmptyOperator(task_id="fim")

    @task
    def buscar_produtos():
        return requests.get(f"{API}/produtos", timeout=10).json()

    @task
    def buscar_eventos():
        return requests.get(f"{API}/eventos", params={"inicio": "2026-01-04", "fim": "2026-01-05"}, timeout=10).json()

    @task
    def faturamento(produtos, eventos):
        preco = {p["id"]: p["preco"] for p in produtos}
        total = round(sum(preco[e["produto_id"]] * e["quantidade"] for e in eventos if e["tipo"] == "compra"), 2)
        os.makedirs("/opt/airflow/dados/cap05", exist_ok=True)
        with open("/opt/airflow/dados/cap05/faturamento.txt", "w") as f:
            f.write(f"{total:.2f}")
        return total

    produtos, eventos = buscar_produtos(), buscar_eventos()
    inicio >> [produtos, eventos]
    faturamento(produtos, eventos) >> fim


cap05_paralelo()''',
     {"checagem": 'resultado = open("/opt/airflow/dados/cap05/faturamento.txt").read()'}),

    ("dag",
     "**Ramificação.** Crie `cap05_ramos` (agenda `@daily`, `catchup=False`) com:\n"
     "- `escolher` (`@task.branch`): se `logical_date.weekday() >= 5` devolve `\"relatorio_fim_de_semana\"`, senão "
     "`\"relatorio_dia_util\"`;\n"
     "- `relatorio_dia_util` e `relatorio_fim_de_semana` (`@task.bash` com um `echo`);\n"
     "- `publicar` (`@task`) com `trigger_rule=\"none_failed_min_one_success\"`.\n\n"
     "O conferidor roda em 2026-01-05, uma segunda-feira. Antes de rodar, pense: qual tarefa vai ficar `skipped`? "
     "E o que aconteceria com `publicar` se a regra fosse a padrão (`all_success`)?",
     "cap05_ramos.py",
     r'''import pendulum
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


cap05_ramos()''',
     {"data": "2026-01-05"}),

    ("dag",
     "**Pular quando não há o que fazer.** Crie `cap05_condicional` (sem agenda) com:\n"
     "- `tem_novidade` (`@task.short_circuit(ignore_downstream_trigger_rules=False)`) que devolve `False` (simula "
     "\"nenhum arquivo novo\");\n"
     "- `processar` e `notificar` (`@task`) em sequência depois dele;\n"
     "- `limpar` (`@task`, `trigger_rule=\"all_done\"`) depois de `notificar`.\n\n"
     "Resultado esperado: `processar` e `notificar` pulados, `limpar` executado. Com `ignore_downstream_trigger_rules"
     "=True` (o padrão), até `limpar` seria pulado.",
     "cap05_condicional.py",
     r'''import pendulum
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


cap05_condicional()'''),

    ("dag",
     "**Grupos de tarefas.** Crie `cap05_grupos` (sem agenda) com dois grupos usando `@task_group`:\n"
     "- `extrair`: tarefas `produtos` e `eventos` (cada uma devolve só a quantidade de itens da API; eventos de "
     "2026-01-04 a 2026-01-05);\n"
     "- `validar`: tarefas `nao_vazio` e `limite` (cada uma recebe as duas contagens; `nao_vazio` falha com "
     "`ValueError` se alguma for zero, `limite` falha se eventos passar de 1000).\n\n"
     "Os ids completos ficam `extrair.produtos`, `validar.limite` etc. Dentro de `validar`, as duas checagens rodam "
     "em paralelo.",
     "cap05_grupos.py",
     r'''import pendulum
import requests
from airflow.sdk import dag, task, task_group

API = "http://api-aurora:5000"


@dag(schedule=None, start_date=pendulum.datetime(2026, 1, 1, tz="America/Sao_Paulo"), tags=["curso", "cap05"])
def cap05_grupos():
    @task_group
    def extrair():
        @task
        def produtos():
            return len(requests.get(f"{API}/produtos", timeout=10).json())

        @task
        def eventos():
            return len(requests.get(f"{API}/eventos", params={"inicio": "2026-01-04", "fim": "2026-01-05"},
                                    timeout=10).json())

        return produtos(), eventos()

    @task_group
    def validar(n_produtos, n_eventos):
        @task
        def nao_vazio(p, e):
            if p == 0 or e == 0:
                raise ValueError("extração vazia")

        @task
        def limite(p, e):
            if e > 1000:
                raise ValueError("eventos demais para um dia")

        nao_vazio(n_produtos, n_eventos)
        limite(n_produtos, n_eventos)

    p, e = extrair()
    validar(p, e)


cap05_grupos()'''),

    ("dag",
     "**Mapeamento dinâmico.** Crie `cap05_categorias` (sem agenda) com:\n"
     "1. `categorias()` devolve a lista ordenada de categorias distintas do catálogo;\n"
     "2. `vendas_da_categoria(categoria, inicio, fim)` soma `preco * quantidade` das compras da categoria no "
     "período e devolve `{\"categoria\": ..., \"total\": ...}` (2 casas);\n"
     "3. `consolidar(totais)` grava `/opt/airflow/dados/cap05/vendas_categoria.csv` (`categoria,total`, ordenado).\n\n"
     "Use `vendas_da_categoria.partial(inicio=\"2026-01-04\", fim=\"2026-01-05\").expand(categoria=categorias())`. "
     "Quantas cópias de `vendas_da_categoria` o conferidor mostrou?",
     "cap05_categorias.py",
     r'''import csv
import os

import pendulum
import requests
from airflow.sdk import dag, task

API = "http://api-aurora:5000"


@dag(schedule=None, start_date=pendulum.datetime(2026, 1, 1, tz="America/Sao_Paulo"), tags=["curso", "cap05"])
def cap05_categorias():
    @task
    def categorias():
        return sorted({p["categoria"] for p in requests.get(f"{API}/produtos", timeout=10).json()})

    @task
    def vendas_da_categoria(categoria, inicio, fim):
        produtos = {p["id"]: p for p in requests.get(f"{API}/produtos", timeout=10).json()}
        eventos = requests.get(f"{API}/eventos", params={"inicio": inicio, "fim": fim}, timeout=10).json()
        total = sum(produtos[e["produto_id"]]["preco"] * e["quantidade"] for e in eventos
                    if e["tipo"] == "compra" and produtos[e["produto_id"]]["categoria"] == categoria)
        return {"categoria": categoria, "total": round(total, 2)}

    @task
    def consolidar(totais):
        os.makedirs("/opt/airflow/dados/cap05", exist_ok=True)
        with open("/opt/airflow/dados/cap05/vendas_categoria.csv", "w", newline="", encoding="utf-8") as f:
            w = csv.writer(f)
            w.writerow(["categoria", "total"])
            for t in sorted(totais, key=lambda t: t["categoria"]):
                w.writerow([t["categoria"], f"{t['total']:.2f}"])

    totais = vendas_da_categoria.partial(inicio="2026-01-04", fim="2026-01-05").expand(categoria=categorias())
    consolidar(totais)


cap05_categorias()''',
     {"checagem": 'resultado = open("/opt/airflow/dados/cap05/vendas_categoria.csv").read().splitlines()'}),

    ("texto",
     "## Para fixar\n"
     "- Branch sem `none_failed_min_one_success` na tarefa de junção é o erro clássico: a junção herda o `skipped` "
     "do ramo não escolhido e o pipeline \"termina\" sem fazer nada.\n"
     "- `expand` substitui os laços que criavam N tarefas fixas no arquivo. O número de cópias é decidido em tempo "
     "de execução, e cada cópia tem log, estado e retentativa próprios (veja a aba **Mapped Tasks** na interface)."),
]
