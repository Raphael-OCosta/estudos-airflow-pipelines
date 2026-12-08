TITULO = "Assets, sensores e gatilhos externos"
MISSAO = (
    "Agendar tudo por horário tem um problema: o relatório das 7h roda mesmo quando a carga das 6h atrasou. No "
    "Mercado Aurora, o time de BI quer que o relatório rode **quando os dados de compras forem atualizados**, que "
    "o pipeline espere o pedido do fornecedor ficar pronto e que o app de CRM possa pedir uma pontuação de risco "
    "de cliente na hora. Você vai usar **assets**, **sensores** e **disparos externos** (API REST e outro DAG)."
)
ENTREGA = "produzir e consumir assets, combinar condições de assets e horário, esperar condições com sensores e disparar DAGs com conf."
LEITURA = [("Data Pipelines with Apache Airflow, 2ª ed., cap. 4 (Asset-aware scheduling)", ""),
           ("Data Pipelines with Apache Airflow, 2ª ed., cap. 7 (Triggering workflows with external input)", ""),
           ("Practical Guide to Apache Airflow 3, seções 2.3, 3.3 e cap. 7 (Inference execution)", ""),
           ("Assets", "https://airflow.apache.org/docs/apache-airflow/stable/authoring-and-scheduling/asset-scheduling.html"),
           ("Sensores", "https://airflow.apache.org/docs/apache-airflow/stable/core-concepts/sensors.html")]

PASSOS = [
    ("texto",
     "## Ideia em 30 segundos\n"
     "- **Asset** é um dado lógico com nome (uma tabela, um arquivo): `Asset(\"aurora_compras\")`. Uma tarefa com "
     "`outlets=[asset]` emite um **evento** quando termina com sucesso.\n"
     "- Um DAG com `schedule=[asset]` roda quando o asset é atualizado. Condições: `a & b` (os dois atualizaram), "
     "`a | b` (qualquer um). `AssetOrTimeSchedule` junta horário **ou** asset.\n"
     "- O evento pode levar informação extra: a tarefa faz `yield Metadata(asset, {\"linhas\": 42})` e o consumidor "
     "lê em `triggering_asset_events`.\n"
     "- **Sensor** é uma tarefa que espera uma condição (arquivo, resposta HTTP, função). `poke_interval`, "
     "`timeout`, `mode` (`poke` ocupa o worker; `reschedule` libera entre checagens) e `soft_fail` (vira `skipped` "
     "em vez de `failed`). Versões *deferrable* esperam no triggerer, sem ocupar ninguém.\n"
     "- **Disparo externo**: API REST (`POST /dags/{id}/dagRuns` com `conf`) e `TriggerDagRunOperator` (um DAG "
     "dispara outro). O Airflow 3 também reage a mensagens de filas (`AssetWatcher`), o *event-driven scheduling* "
     "do Practical Guide."),

    ("dag",
     "**Produtor e consumidor.** No arquivo `cap06_assets.py`, defina `compras = Asset(\"aurora_compras\")` e dois "
     "DAGs:\n"
     "- `cap06_produtor` (sem agenda): `gerar_compras` (`@task(outlets=[compras])`) grava as compras de 2026-01-04 "
     "em `/opt/airflow/dados/cap06/compras.json` e faz `yield Metadata(compras, {\"linhas\": n})`;\n"
     "- `cap06_consumidor` (`schedule=[compras]`): `ler` (`@task`) pega `triggering_asset_events` do contexto, soma "
     "os `extra[\"linhas\"]` dos eventos de `compras` e grava o total em "
     "`/opt/airflow/dados/cap06/consumidor.txt`.\n\n"
     "O conferidor roda só o produtor (`cap06_produtor`) e confere a estrutura dos dois.",
     "cap06_assets.py",
     r'''import json
import os

import pendulum
import requests
from airflow.sdk import Asset, Metadata, dag, task

compras = Asset("aurora_compras")
INICIO = pendulum.datetime(2026, 1, 1, tz="America/Sao_Paulo")


@dag(schedule=None, start_date=INICIO, tags=["curso", "cap06"])
def cap06_produtor():
    @task(outlets=[compras])
    def gerar_compras():
        eventos = requests.get("http://api-aurora:5000/eventos", params={"inicio": "2026-01-04", "fim": "2026-01-05"},
                               timeout=10).json()
        lista = [e for e in eventos if e["tipo"] == "compra"]
        os.makedirs("/opt/airflow/dados/cap06", exist_ok=True)
        with open("/opt/airflow/dados/cap06/compras.json", "w") as f:
            json.dump(lista, f)
        yield Metadata(compras, {"linhas": len(lista)})

    gerar_compras()


@dag(schedule=[compras], start_date=INICIO, tags=["curso", "cap06"])
def cap06_consumidor():
    @task
    def ler(triggering_asset_events=None):
        total = sum(ev.extra.get("linhas", 0) for ev in triggering_asset_events[compras])
        with open("/opt/airflow/dados/cap06/consumidor.txt", "w") as f:
            f.write(str(total))
        return total

    ler()


cap06_produtor()
cap06_consumidor()''',
     {"dag": "cap06_produtor",
      "checagem": 'import json\nresultado = len(json.load(open("/opt/airflow/dados/cap06/compras.json")))'}),

    ("tarefa",
     "**O asset em ação, no Airflow de verdade.** Despause o consumidor (`api(\"PATCH\", "
     "\"/dags/cap06_consumidor\", is_paused=False)`, depois de `esperar_dag`), dispare o produtor com `disparar"
     "(\"cap06_produtor\")` e espere ele terminar. Em seguida, espere aparecer uma execução do consumidor (tipo "
     "`asset_triggered`), espere ela terminar e leia `dados(\"cap06/consumidor.txt\")`. Na interface, abra **Assets** "
     "e veja o grafo produtor, asset e consumidor.",
     r'''import time
esperar_dag("cap06_consumidor")
api("PATCH", "/dags/cap06_consumidor", is_paused=False)
antes = {r["dag_run_id"] for r in api("GET", "/dags/cap06_consumidor/dagRuns")["dag_runs"]}
run_id = disparar("cap06_produtor")
print("produtor:", esperar_run("cap06_produtor", run_id))
for _ in range(60):
    novos = [r for r in api("GET", "/dags/cap06_consumidor/dagRuns")["dag_runs"] if r["dag_run_id"] not in antes]
    if novos:
        break
    time.sleep(3)
print("consumidor:", novos[0]["run_type"], esperar_run("cap06_consumidor", novos[0]["dag_run_id"]))
print("linhas recebidas pelo evento:", dados("cap06/consumidor.txt").read_text())'''),

    ("dag",
     "**Condições de agenda.** No arquivo `cap06_condicoes.py`, crie dois DAGs com uma tarefa `inicio` "
     "(EmptyOperator):\n"
     "- `cap06_estoque_e_precos`: roda quando **os dois** assets `aurora_estoque` e `aurora_precos` forem "
     "atualizados (`&`);\n"
     "- `cap06_hibrido`: roda às 7h todo dia **ou** quando `aurora_compras` for atualizado: "
     "`AssetOrTimeSchedule(timetable=CronTriggerTimetable(\"0 7 * * *\", timezone=\"America/Sao_Paulo\"), "
     "assets=[Asset(\"aurora_compras\")])` (imports de `airflow.timetables.assets` e `airflow.timetables.trigger`).",
     "cap06_condicoes.py",
     r'''import pendulum
from airflow.sdk import DAG, Asset
from airflow.providers.standard.operators.empty import EmptyOperator
from airflow.timetables.assets import AssetOrTimeSchedule
from airflow.timetables.trigger import CronTriggerTimetable

INICIO = pendulum.datetime(2026, 1, 1, tz="America/Sao_Paulo")

with DAG(dag_id="cap06_estoque_e_precos", schedule=(Asset("aurora_estoque") & Asset("aurora_precos")),
         start_date=INICIO, tags=["curso", "cap06"]):
    EmptyOperator(task_id="inicio")

with DAG(dag_id="cap06_hibrido", start_date=INICIO, tags=["curso", "cap06"],
         schedule=AssetOrTimeSchedule(timetable=CronTriggerTimetable("0 7 * * *", timezone="America/Sao_Paulo"),
                                      assets=[Asset("aurora_compras")])):
    EmptyOperator(task_id="inicio")''',
     {"rodar": False}),

    ("dag",
     "**Sensores.** Crie `cap06_sensores` (sem agenda) com:\n"
     "1. `esperar_pedido` (HttpSensor): `http_conn_id=\"api_aurora\"`, `endpoint=\"pedido\"`, "
     "`request_params={\"id\": \"{{ ds_nodash }}\"}`, `response_check` que confere `status == \"pronto\"`, "
     "`poke_interval=1`, `timeout=30`, `mode=\"poke\"` (o pedido fica pronto na terceira consulta);\n"
     "2. `esperar_planilha` (FileSensor): espera `/opt/airflow/dados/cap06/fornecedor_{{ ds }}.csv`, que **não vai "
     "chegar**: `poke_interval=1`, `timeout=5`, `soft_fail=True`;\n"
     "3. `importar_planilha` (`@task`) depois do FileSensor.\n\n"
     "`esperar_pedido >> esperar_planilha >> importar_planilha`. O que acontece com as duas últimas?",
     "cap06_sensores.py",
     r'''import pendulum
from airflow.sdk import DAG, task
from airflow.providers.http.sensors.http import HttpSensor
from airflow.providers.standard.sensors.filesystem import FileSensor

with DAG(dag_id="cap06_sensores", schedule=None,
         start_date=pendulum.datetime(2026, 1, 1, tz="America/Sao_Paulo"), tags=["curso", "cap06"]):
    esperar_pedido = HttpSensor(
        task_id="esperar_pedido", http_conn_id="api_aurora", endpoint="pedido",
        request_params={"id": "{{ ds_nodash }}"},
        response_check=lambda resposta: resposta.json()["status"] == "pronto",
        poke_interval=1, timeout=30, mode="poke",
    )
    esperar_planilha = FileSensor(
        task_id="esperar_planilha", filepath="/opt/airflow/dados/cap06/fornecedor_{{ ds }}.csv",
        poke_interval=1, timeout=5, soft_fail=True,
    )

    @task
    def importar_planilha():
        return "importado"

    esperar_pedido >> esperar_planilha >> importar_planilha()''',
     {"data": "2026-01-05"}),

    ("texto",
     "O FileSensor usa a conexão `fs_default` para saber a pasta base; neste ambiente ela aponta para `/`. Com "
     "`soft_fail=True`, o tempo esgotado vira `skipped`, e a tarefa seguinte também é pulada pela regra padrão. Sem "
     "`soft_fail`, o DAG terminaria como `failed`. Para esperas de horas, prefira `mode=\"reschedule\"` ou um "
     "sensor *deferrable* (`deferrable=True`): ele espera no **triggerer**, sem segurar um worker."),

    ("dag",
     "**Inferência sob demanda.** O CRM quer a pontuação de risco de um cliente na hora (Practical Guide, cap. 7). "
     "No arquivo `cap06_disparo.py`, crie:\n"
     "- `cap06_pontuar` (sem agenda, `params={\"cliente\": Param(\"u01\", type=\"string\")}`): `pontuar` (`@task`) "
     "faz `POST http://api-aurora:5000/pontuar` com `json={\"cliente\": params[\"cliente\"]}` e grava a resposta "
     "em `/opt/airflow/dados/cap06/risco_<cliente>.json`;\n"
     "- `cap06_orquestrador` (sem agenda): `pedir` (`TriggerDagRunOperator` de "
     "`airflow.providers.standard.operators.trigger_dagrun`) com `trigger_dag_id=\"cap06_pontuar\"` e "
     "`conf={\"cliente\": \"u07\"}`.\n\n"
     "O conferidor roda `cap06_pontuar` com `conf={\"cliente\": \"u07\"}`.",
     "cap06_disparo.py",
     r'''import json
import os

import pendulum
import requests
from airflow.sdk import DAG, Param, dag, task
from airflow.providers.standard.operators.trigger_dagrun import TriggerDagRunOperator

INICIO = pendulum.datetime(2026, 1, 1, tz="America/Sao_Paulo")


@dag(schedule=None, start_date=INICIO, params={"cliente": Param("u01", type="string")}, tags=["curso", "cap06"])
def cap06_pontuar():
    @task
    def pontuar(params=None):
        cliente = params["cliente"]
        resposta = requests.post("http://api-aurora:5000/pontuar", json={"cliente": cliente}, timeout=10).json()
        os.makedirs("/opt/airflow/dados/cap06", exist_ok=True)
        with open(f"/opt/airflow/dados/cap06/risco_{cliente}.json", "w") as f:
            json.dump(resposta, f)
        return resposta["risco"]

    pontuar()


cap06_pontuar()

with DAG(dag_id="cap06_orquestrador", schedule=None, start_date=INICIO, tags=["curso", "cap06"]):
    TriggerDagRunOperator(task_id="pedir", trigger_dag_id="cap06_pontuar", conf={"cliente": "u07"})''',
     {"dag": "cap06_pontuar", "conf": {"cliente": "u07"},
      "checagem": 'import json\nresultado = json.load(open("/opt/airflow/dados/cap06/risco_u07.json"))'}),

    ("tarefa",
     "**Pela API, como o CRM faria.** Dispare `cap06_pontuar` para o cliente `u11` com "
     "`disparar(\"cap06_pontuar\", conf={\"cliente\": \"u11\"})`, espere terminar e leia o JSON gerado.",
     r'''run_id = disparar("cap06_pontuar", conf={"cliente": "u11"})
print(esperar_run("cap06_pontuar", run_id))
dados("cap06/risco_u11.json").read_text()'''),

    ("texto",
     "## Para fixar\n"
     "- Assets desacoplam times: quem produz não precisa saber quem consome. A ligação fica visível em **Assets**.\n"
     "- O asset é **lógico**: o Airflow não olha o arquivo nem a tabela. O evento é emitido quando a tarefa "
     "produtora termina com sucesso, e você garante que ela de fato gravou.\n"
     "- O Airflow 3 trouxe o decorador `@asset` (um DAG de uma tarefa que produz um asset) e, no 3.4, partições "
     "de assets (Practical Guide, seção 9.1.2)."),
]
