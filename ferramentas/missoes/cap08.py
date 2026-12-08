TITULO = "Componentes próprios: hook, operador e sensor"
MISSAO = (
    "Vários DAGs do Mercado Aurora consultam a API de avaliações, que é **paginada**. Cada DAG repete o mesmo laço "
    "de páginas, com o mesmo bug. Você vai escrever um **hook** que sabe paginar, um **operador** que exporta "
    "avaliações para CSV (com campos de template) e um **sensor** que espera um pedido ficar pronto. Tudo num pacote "
    "`aurora/` dentro da pasta de DAGs, reutilizável por qualquer DAG."
)
ENTREGA = "escrever um hook com conexão e paginação, um operador com template_fields e um sensor com poke, e usá-los em DAGs."
LEITURA = [("Data Pipelines with Apache Airflow, 2ª ed., cap. 9 (Extending Airflow with custom operators and sensors)", ""),
           ("Data Pipelines with Apache Airflow, 1ª ed., cap. 8 (Building custom components)", ""),
           ("Criar um operador", "https://airflow.apache.org/docs/apache-airflow/stable/howto/custom-operator.html")]

HOOK = r'''import requests
from airflow.sdk import BaseHook


class AuroraHook(BaseHook):
    """Fala com a API do Mercado Aurora usando uma conexão do Airflow (padrão: api_aurora)."""

    conn_name_attr = "aurora_conn_id"
    default_conn_name = "api_aurora"
    hook_name = "Mercado Aurora"

    def __init__(self, aurora_conn_id: str = default_conn_name, tamanho_pagina: int = 20):
        super().__init__()
        self.aurora_conn_id = aurora_conn_id
        self.tamanho_pagina = tamanho_pagina
        self._sessao = None
        self._base = None

    def get_conn(self):
        if self._sessao is None:
            conexao = self.get_connection(self.aurora_conn_id)
            self._base = f"http://{conexao.host}:{conexao.port}"
            self._sessao = requests.Session()
        return self._sessao, self._base

    def avaliacoes(self, inicio: str, fim: str):
        """Gera as avaliações do período, página por página."""
        sessao, base = self.get_conn()
        pagina = 1
        while True:
            r = sessao.get(f"{base}/avaliacoes", timeout=10,
                           params={"inicio": inicio, "fim": fim, "pagina": pagina, "tamanho": self.tamanho_pagina})
            r.raise_for_status()
            corpo = r.json()
            yield from corpo["resultado"]
            if pagina * self.tamanho_pagina >= corpo["total"]:
                break
            pagina += 1

    def status_pedido(self, pedido: str) -> str:
        sessao, base = self.get_conn()
        r = sessao.get(f"{base}/pedido", params={"id": pedido}, timeout=10)
        r.raise_for_status()
        return r.json()["status"]
'''

OPERADOR = r'''import csv
import os

from airflow.sdk import BaseOperator

from aurora.hooks import AuroraHook


class AvaliacoesParaCsvOperator(BaseOperator):
    """Exporta as avaliações de [inicio, fim) para um CSV. inicio, fim e caminho aceitam templates."""

    template_fields = ("inicio", "fim", "caminho")

    def __init__(self, *, inicio: str, fim: str, caminho: str, aurora_conn_id: str = "api_aurora", **kwargs):
        super().__init__(**kwargs)
        self.inicio = inicio
        self.fim = fim
        self.caminho = caminho
        self.aurora_conn_id = aurora_conn_id

    def execute(self, context):
        hook = AuroraHook(aurora_conn_id=self.aurora_conn_id)
        linhas = list(hook.avaliacoes(self.inicio, self.fim))
        os.makedirs(os.path.dirname(self.caminho), exist_ok=True)
        with open(self.caminho, "w", newline="", encoding="utf-8") as f:
            w = csv.DictWriter(f, fieldnames=["dia", "usuario", "produto_id", "nota"])
            w.writeheader()
            w.writerows(linhas)
        self.log.info("Gravei %d avaliações em %s", len(linhas), self.caminho)
        return len(linhas)
'''

SENSOR = r'''from airflow.sdk import BaseSensorOperator

from aurora.hooks import AuroraHook


class PedidoProntoSensor(BaseSensorOperator):
    """Espera o pedido do fornecedor ficar com status "pronto"."""

    template_fields = ("pedido",)

    def __init__(self, *, pedido: str, aurora_conn_id: str = "api_aurora", **kwargs):
        super().__init__(**kwargs)
        self.pedido = pedido
        self.aurora_conn_id = aurora_conn_id

    def poke(self, context) -> bool:
        status = AuroraHook(aurora_conn_id=self.aurora_conn_id).status_pedido(self.pedido)
        self.log.info("Pedido %s: %s", self.pedido, status)
        return status == "pronto"
'''

PASSOS = [
    ("texto",
     "## Ideia em 30 segundos\n"
     "- **Hook** herda de `BaseHook` (de `airflow.sdk`), lê a conexão com `self.get_connection(id)` e esconde os "
     "detalhes do sistema (autenticação, paginação, retentativa).\n"
     "- **Operador** herda de `BaseOperator` e implementa `execute(self, context)`. O que ele devolve vira XCom. "
     "`template_fields` lista os atributos que passam pelo Jinja.\n"
     "- **Sensor** herda de `BaseSensorOperator` e implementa `poke(self, context)`, que devolve `True` quando a "
     "condição foi atendida.\n"
     "- O construtor do operador roda **toda vez que o arquivo do DAG é lido**: nada de chamar API ou banco no "
     "`__init__`, só guarde os parâmetros.\n"
     "- A pasta de DAGs entra no `sys.path`; por isso `from aurora.hooks import AuroraHook` funciona. Para "
     "compartilhar entre projetos, empacote como biblioteca Python (livro, seção 9.6)."),

    ("arquivo",
     "**O pacote.** Crie o arquivo vazio `aurora/__init__.py` (basta rodar a célula: ela já cria a pasta "
     "`aurora/`).",
     "aurora/__init__.py",
     '"""Componentes do Mercado Aurora para o Airflow."""'),

    ("arquivo",
     "**O hook.** Em `aurora/hooks.py`, escreva `AuroraHook(BaseHook)`:\n"
     "- `__init__(self, aurora_conn_id=\"api_aurora\", tamanho_pagina=20)`;\n"
     "- `get_conn()` lê a conexão e monta a URL base `http://host:porta` e uma `requests.Session` (guarde as duas "
     "para não refazer);\n"
     "- `avaliacoes(inicio, fim)` é um **gerador** que pede `/avaliacoes` página por página (`pagina`, `tamanho`) "
     "até cobrir o `total`;\n"
     "- `status_pedido(pedido)` devolve o `status` de `/pedido?id=...`.",
     "aurora/hooks.py", HOOK),

    ("dag",
     "**Usando o hook.** Crie `cap08_hook` (sem agenda) com uma `@task` `media_das_notas` que usa "
     "`AuroraHook(tamanho_pagina=10)` para ler as avaliações de 2026-01-04 a 2026-01-06, calcula a média das notas "
     "(2 casas) e a quantidade, e grava `{\"avaliacoes\": n, \"media\": m}` em "
     "`/opt/airflow/dados/cap08/media.json`. Com página de 10 itens, o hook vai fazer várias chamadas.",
     "cap08_hook.py",
     r'''import json
import os

import pendulum
from airflow.sdk import dag, task

from aurora.hooks import AuroraHook


@dag(schedule=None, start_date=pendulum.datetime(2026, 1, 1, tz="America/Sao_Paulo"), tags=["curso", "cap08"])
def cap08_hook():
    @task
    def media_das_notas():
        notas = [a["nota"] for a in AuroraHook(tamanho_pagina=10).avaliacoes("2026-01-04", "2026-01-06")]
        resumo = {"avaliacoes": len(notas), "media": round(sum(notas) / len(notas), 2)}
        os.makedirs("/opt/airflow/dados/cap08", exist_ok=True)
        with open("/opt/airflow/dados/cap08/media.json", "w") as f:
            json.dump(resumo, f)
        return resumo

    media_das_notas()


cap08_hook()''',
     {"checagem": 'import json\nresultado = json.load(open("/opt/airflow/dados/cap08/media.json"))'}),

    ("arquivo",
     "**O operador.** Em `aurora/operadores.py`, escreva `AvaliacoesParaCsvOperator(BaseOperator)` com "
     "`template_fields = (\"inicio\", \"fim\", \"caminho\")`. O `execute` usa o `AuroraHook`, grava o CSV "
     "(`dia,usuario,produto_id,nota`, criando a pasta), registra no `self.log` quantas linhas gravou e devolve "
     "esse número.",
     "aurora/operadores.py", OPERADOR),

    ("dag",
     "**Operador com template.** Crie `cap08_operador` (`CronDataIntervalTimetable(\"@daily\", "
     "timezone=\"America/Sao_Paulo\")`, `catchup=False`) com a tarefa `exportar` = "
     "`AvaliacoesParaCsvOperator(inicio=\"{{ data_interval_start | ds }}\", fim=\"{{ data_interval_end | ds }}\", "
     "caminho=\"/opt/airflow/dados/cap08/avaliacoes_{{ data_interval_start | ds }}.csv\")`.",
     "cap08_operador.py",
     r'''import pendulum
from airflow.sdk import DAG
from airflow.timetables.interval import CronDataIntervalTimetable

from aurora.operadores import AvaliacoesParaCsvOperator

with DAG(dag_id="cap08_operador", schedule=CronDataIntervalTimetable("@daily", timezone="America/Sao_Paulo"),
         start_date=pendulum.datetime(2026, 1, 1, tz="America/Sao_Paulo"), catchup=False, tags=["curso", "cap08"]):
    AvaliacoesParaCsvOperator(
        task_id="exportar",
        inicio="{{ data_interval_start | ds }}",
        fim="{{ data_interval_end | ds }}",
        caminho="/opt/airflow/dados/cap08/avaliacoes_{{ data_interval_start | ds }}.csv",
    )''',
     {"data": "2026-01-05",
      "checagem": ('linhas = open("/opt/airflow/dados/cap08/avaliacoes_2026-01-04.csv").read().splitlines()\n'
                   'resultado = [len(linhas), linhas[:3]]')}),

    ("arquivo",
     "**O sensor.** Em `aurora/sensores.py`, escreva `PedidoProntoSensor(BaseSensorOperator)` com "
     "`template_fields = (\"pedido\",)` e um `poke` que pergunta o status ao `AuroraHook` e devolve `True` quando "
     "for `\"pronto\"`.",
     "aurora/sensores.py", SENSOR),

    ("dag",
     "**Sensor próprio.** Crie `cap08_sensor` (sem agenda) com `esperar` = `PedidoProntoSensor(pedido=\"forn-"
     "{{ ds_nodash }}\", poke_interval=1, timeout=30, mode=\"poke\")` seguido de `receber` (`@task`) que devolve "
     "`\"recebido\"`.",
     "cap08_sensor.py",
     r'''import pendulum
from airflow.sdk import DAG, task

from aurora.sensores import PedidoProntoSensor

with DAG(dag_id="cap08_sensor", schedule=None,
         start_date=pendulum.datetime(2026, 1, 1, tz="America/Sao_Paulo"), tags=["curso", "cap08"]):
    esperar = PedidoProntoSensor(task_id="esperar", pedido="forn-{{ ds_nodash }}",
                                 poke_interval=1, timeout=30, mode="poke")

    @task
    def receber():
        return "recebido"

    esperar >> receber()''',
     {"data": "2026-01-05"}),

    ("texto",
     "## Indo além: operadores *deferrable*\n"
     "Um sensor em `poke` ocupa um worker parado enquanto espera. A versão **deferrable** (livro, seção 9.5) faz o "
     "`execute` chamar `self.defer(trigger=..., method_name=\"execute_complete\")`. Um **trigger** (classe "
     "assíncrona com `async def run()`) roda no componente `triggerer`, que acompanha milhares de esperas num "
     "processo só, e acorda a tarefa quando a condição acontece. Os sensores prontos dos providers já têm "
     "`deferrable=True`; escreva o seu só quando a espera é longa e frequente.\n\n"
     "## Para fixar\n"
     "- Hook = **como falar** com o sistema; operador = **o que fazer** numa tarefa; sensor = **o que esperar**.\n"
     "- O teste desses componentes é o assunto do próximo capítulo."),
]
