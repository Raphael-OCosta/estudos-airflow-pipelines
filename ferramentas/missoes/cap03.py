TITULO = "Agendamento por tempo e cargas incrementais"
MISSAO = (
    "O Mercado Aurora gera eventos (visualizações, carrinho, compras) o dia inteiro. Baixar tudo de novo todo dia "
    "fica caro e lento. Você vai agendar o DAG, processar **só o intervalo de cada execução**, reprocessar dias "
    "passados com *backfill* e escrever tarefas que podem rodar duas vezes sem estragar nada."
)
ENTREGA = "escolher entre preset, cron e timedelta, usar intervalos de dados, fazer backfill e garantir atomicidade e idempotência."
LEITURA = [("Data Pipelines with Apache Airflow, 2ª ed., cap. 3 (Time-based scheduling)", ""),
           ("Data Pipelines with Apache Airflow, 1ª ed., cap. 3 (Scheduling in Airflow)", ""),
           ("Practical Guide to Apache Airflow 3, cap. 3 (Reliability and scheduling)", ""),
           ("Timetables", "https://airflow.apache.org/docs/apache-airflow/stable/authoring-and-scheduling/timetable.html"),
           ("Backfill", "https://airflow.apache.org/docs/apache-airflow/stable/core-concepts/backfill.html")]

PASSOS = [
    ("texto",
     "## Ideia em 30 segundos\n"
     "- `schedule=\"@daily\"`, `\"0 6 * * 1-5\"` (cron) ou `timedelta(hours=3)`: no Airflow 3 essas formas viram "
     "**timetables de disparo** (`CronTriggerTimetable`, `DeltaTriggerTimetable`). A execução acontece no horário e "
     "a `logical_date` é o próprio horário.\n"
     "- Para **carga incremental**, use `CronDataIntervalTimetable`: cada execução cobre um intervalo "
     "`[data_interval_start, data_interval_end)` e roda **depois** que o intervalo termina. Era o padrão do Airflow 2.\n"
     "- `catchup=False` (padrão no Airflow 3): ao ligar o DAG, ele não volta para rodar o passado. Para o passado, "
     "use **backfill**.\n"
     "- **Atomicidade**: a tarefa grava tudo ou nada (escreve num arquivo temporário e troca no fim).\n"
     "- **Idempotência**: rodar de novo o mesmo intervalo dá o mesmo resultado (sobrescreve a partição do dia em vez "
     "de anexar).\n\n"
     "Nos exercícios, o conferidor roda o DAG com a data **2026-01-05**. Com `CronDataIntervalTimetable`, essa "
     "execução cobre o dia **04/01** (de 04/01 00:00 até 05/01 00:00)."),

    ("dag",
     "**Três agendas.** No mesmo arquivo, crie três DAGs com uma tarefa `inicio` (`EmptyOperator`), `start_date` "
     "em 01/01/2026 (São Paulo) e `catchup=False`:\n"
     "- `cap03_diario`: todo dia à meia-noite (preset);\n"
     "- `cap03_dias_uteis`: às 6h de segunda a sexta (cron);\n"
     "- `cap03_a_cada_3h`: a cada 3 horas (`timedelta`).\n\n"
     "Aqui o conferidor só lê a estrutura e a agenda, sem rodar.",
     "cap03_agendas.py",
     r'''from datetime import timedelta

import pendulum
from airflow.sdk import DAG
from airflow.providers.standard.operators.empty import EmptyOperator

INICIO = pendulum.datetime(2026, 1, 1, tz="America/Sao_Paulo")

for dag_id, agenda in [("cap03_diario", "@daily"),
                       ("cap03_dias_uteis", "0 6 * * 1-5"),
                       ("cap03_a_cada_3h", timedelta(hours=3))]:
    with DAG(dag_id=dag_id, schedule=agenda, start_date=INICIO, catchup=False, tags=["curso", "cap03"]):
        EmptyOperator(task_id="inicio")''',
     {"rodar": False}),

    ("texto",
     "Repare na agenda que o conferidor mostrou: `@daily` virou `CronTriggerTimetable: 0 0 * * *` e o `timedelta` "
     "virou `DeltaTriggerTimetable`. Um laço `for` criando DAGs é legítimo: o arquivo é Python. O capítulo 10 "
     "volta a essa ideia com fábricas de DAGs."),

    ("dag",
     "**Carga incremental.** Crie `cap03_eventos` com `schedule=CronDataIntervalTimetable(\"@daily\", "
     "timezone=\"America/Sao_Paulo\")` (import de `airflow.timetables.interval`), `catchup=False`, e duas tarefas:\n"
     "1. `buscar` (BashOperator): cria `/opt/airflow/dados/cap03/eventos` e baixa "
     "`http://api-aurora:5000/eventos?inicio={{ data_interval_start | ds }}&fim={{ data_interval_end | ds }}` para "
     "`.../eventos/{{ data_interval_start | ds }}.json` (atenção às aspas na URL por causa do `&`);\n"
     "2. `estatisticas` (PythonOperator): a função recebe `data_interval_start` como parâmetro (o Airflow entrega "
     "variáveis do contexto pelo nome), lê o JSON do dia e grava `/opt/airflow/dados/cap03/stats/<dia>.csv` com "
     "`tipo,eventos,usuarios` (usuários distintos), ordenado por tipo.",
     "cap03_eventos.py",
     r'''import csv
import json
import os

import pendulum
from airflow.sdk import DAG
from airflow.providers.standard.operators.bash import BashOperator
from airflow.providers.standard.operators.python import PythonOperator
from airflow.timetables.interval import CronDataIntervalTimetable

PASTA = "/opt/airflow/dados/cap03"


def _estatisticas(data_interval_start):
    dia = data_interval_start.strftime("%Y-%m-%d")
    with open(f"{PASTA}/eventos/{dia}.json", encoding="utf-8") as f:
        eventos = json.load(f)
    por_tipo = {}
    for e in eventos:
        por_tipo.setdefault(e["tipo"], []).append(e["usuario"])
    os.makedirs(f"{PASTA}/stats", exist_ok=True)
    with open(f"{PASTA}/stats/{dia}.csv", "w", newline="", encoding="utf-8") as f:
        w = csv.writer(f)
        w.writerow(["tipo", "eventos", "usuarios"])
        for tipo in sorted(por_tipo):
            w.writerow([tipo, len(por_tipo[tipo]), len(set(por_tipo[tipo]))])


with DAG(dag_id="cap03_eventos",
         schedule=CronDataIntervalTimetable("@daily", timezone="America/Sao_Paulo"),
         start_date=pendulum.datetime(2026, 1, 1, tz="America/Sao_Paulo"),
         catchup=False, tags=["curso", "cap03"]):
    buscar = BashOperator(
        task_id="buscar",
        bash_command=(
            f"mkdir -p {PASTA}/eventos && curl -sf -o {PASTA}/eventos/{{{{ data_interval_start | ds }}}}.json "
            "'http://api-aurora:5000/eventos?inicio={{ data_interval_start | ds }}&fim={{ data_interval_end | ds }}'"
        ),
    )
    estatisticas = PythonOperator(task_id="estatisticas", python_callable=_estatisticas)
    buscar >> estatisticas''',
     {"data": "2026-01-05",
      "checagem": 'resultado = open("/opt/airflow/dados/cap03/stats/2026-01-04.csv", encoding="utf-8").read().splitlines()'}),

    ("texto",
     "Repare nas chaves quádruplas `{{{{ ... }}}}` dentro da f-string: numa f-string, `{{` vira `{`. Para sobrar "
     "`{{ ds }}` para o Jinja, escreva `{{{{ ds }}}}`. Muita gente prefere não misturar f-string com template, e o "
     "capítulo 4 mostra alternativas."),

    ("tarefa",
     "**Backfill dos primeiros dias.** Espere o DAG aparecer (`esperar_dag`), despause-o (as execuções de backfill "
     "ficam na fila enquanto o DAG está pausado) e rode pela linha de comando "
     "`airflow backfill create --dag-id cap03_eventos --from-date 2026-01-01 --to-date 2026-01-03 "
     "--reprocess-behavior completed`. Depois acompanhe com `api(\"GET\", \"/dags/cap03_eventos/dagRuns\")` até as "
     "execuções do tipo `backfill` terminarem e liste os arquivos de `dados(\"cap03/stats\")`.",
     r'''import time
esperar_dag("cap03_eventos")
api("PATCH", "/dags/cap03_eventos", is_paused=False)
airflow("backfill", "create", "--dag-id", "cap03_eventos", "--from-date", "2026-01-01",
        "--to-date", "2026-01-03", "--reprocess-behavior", "completed")
for _ in range(60):
    runs = [r for r in api("GET", "/dags/cap03_eventos/dagRuns")["dag_runs"] if r["run_type"] == "backfill"]
    if len(runs) >= 3 and all(r["state"] in ("success", "failed") for r in runs):
        break
    time.sleep(3)
print([(r["logical_date"][:10], r["state"]) for r in runs])
assert all(r["state"] == "success" for r in runs), "alguma execução do backfill não terminou bem"
sorted(p.name for p in dados("cap03/stats").iterdir())'''),

    ("texto",
     "O backfill criou uma execução por intervalo e o scheduler rodou todas. Com `catchup=False`, despausar o DAG "
     "só agenda o intervalo mais recente; o passado fica por conta do backfill. Na interface, "
     "o menu do DAG também tem **Backfill** (Practical Guide, seção 4.6). `--reprocess-behavior` decide o que fazer "
     "com dias que já rodaram: `none` (só os que faltam), `failed` ou `completed` (todos)."),

    ("dag",
     "**Atômico e idempotente.** Crie `cap03_compras` (mesma agenda por intervalo) com uma tarefa `salvar_compras` "
     "(`@task`, recebendo `data_interval_start` e `data_interval_end` como parâmetros) que:\n"
     "1. busca os eventos do intervalo na API com `requests`;\n"
     "2. fica só com `tipo == \"compra\"`;\n"
     "3. grava `/opt/airflow/dados/cap03/compras/<dia>.csv` (`id,usuario,produto_id,quantidade`) primeiro em "
     "`<dia>.csv.tmp` e depois troca com `os.replace` (atomicidade);\n"
     "4. devolve a quantidade de compras.\n\n"
     "Como o arquivo do dia é sempre reescrito por inteiro, rodar de novo dá o mesmo resultado (idempotência).",
     "cap03_compras.py",
     r'''import csv
import os

import pendulum
import requests
from airflow.sdk import dag, task
from airflow.timetables.interval import CronDataIntervalTimetable

PASTA = "/opt/airflow/dados/cap03/compras"


@dag(schedule=CronDataIntervalTimetable("@daily", timezone="America/Sao_Paulo"),
     start_date=pendulum.datetime(2026, 1, 1, tz="America/Sao_Paulo"), catchup=False, tags=["curso", "cap03"])
def cap03_compras():
    @task
    def salvar_compras(data_interval_start=None, data_interval_end=None):
        inicio, fim = data_interval_start.strftime("%Y-%m-%d"), data_interval_end.strftime("%Y-%m-%d")
        eventos = requests.get("http://api-aurora:5000/eventos", params={"inicio": inicio, "fim": fim},
                               timeout=10).json()
        compras = [e for e in eventos if e["tipo"] == "compra"]
        os.makedirs(PASTA, exist_ok=True)
        final = f"{PASTA}/{inicio}.csv"
        with open(final + ".tmp", "w", newline="", encoding="utf-8") as f:
            w = csv.writer(f)
            w.writerow(["id", "usuario", "produto_id", "quantidade"])
            for e in compras:
                w.writerow([e["id"], e["usuario"], e["produto_id"], e["quantidade"]])
        os.replace(final + ".tmp", final)
        return len(compras)

    salvar_compras()


cap03_compras()''',
     {"data": "2026-01-05",
      "checagem": ('import os\nlinhas = open("/opt/airflow/dados/cap03/compras/2026-01-04.csv").read().splitlines()\n'
                   'resultado = [len(linhas), linhas[:2], os.path.exists("/opt/airflow/dados/cap03/compras/2026-01-04.csv.tmp")]')}),

    ("texto",
     "## Para fixar\n"
     "- Pergunte sempre: *se esta tarefa rodar duas vezes, o que acontece?* Anexar linhas (`append`, `INSERT` sem "
     "apagar antes) é a causa número 1 de dados duplicados.\n"
     "- Use as datas do **intervalo**, nunca `datetime.now()`. Assim o backfill de janeiro processa janeiro, e não "
     "o dia de hoje."),
]
