TITULO = "Templates e o contexto da tarefa"
MISSAO = (
    "O relatório de eventos precisa saber **para qual dia** está rodando, e o time quer escolher o tipo de evento "
    "na hora de disparar. Em vez de datas fixas no código, você vai usar o **contexto** que o Airflow entrega a "
    "cada tarefa: templates Jinja nos operadores, parâmetros com validação e o contexto dentro de funções Python."
)
ENTREGA = "usar variáveis de template e macros, ver um template renderizado, passar contexto a funções Python e criar parâmetros validados."
LEITURA = [("Data Pipelines with Apache Airflow, 2ª ed., cap. 5 (Templating tasks using the Airflow context)", ""),
           ("Referência de templates", "https://airflow.apache.org/docs/apache-airflow/stable/templates-ref.html"),
           ("Params", "https://airflow.apache.org/docs/apache-airflow/stable/core-concepts/params.html")]

PASSOS = [
    ("texto",
     "## Ideia em 30 segundos\n"
     "- Os campos listados em `template_fields` de um operador (no BashOperator, `bash_command` e `env`) passam pelo "
     "**Jinja** antes de a tarefa rodar: `{{ ds }}` vira `2026-01-05`.\n"
     "- Variáveis úteis: `ds`, `ds_nodash`, `logical_date`, `data_interval_start`, `data_interval_end`, `run_id`, "
     "`dag_run.conf`, `params`, `var.value.<nome>`, `conn.<id>`. Macros: `macros.ds_add(ds, -1)`, "
     "`macros.ds_format(...)`. Filtros: `| ds`, `| ts`.\n"
     "- O Airflow 3 removeu atalhos do Airflow 2 como `execution_date`, `next_ds`, `prev_ds`, `tomorrow_ds`. Use "
     "`logical_date` e o intervalo.\n"
     "- Em Python: o PythonOperator entrega o contexto pelos **nomes dos parâmetros** da função; `op_kwargs` também "
     "é campo de template; dentro de `@task`, `get_current_context()` devolve o contexto inteiro.\n"
     "- `params` com `Param(...)` validam o que chega pelo `conf` na hora de disparar."),

    ("dag",
     "**Bash com template.** Crie `cap04_templates` (agenda `@daily`, `catchup=False`) com a tarefa `mostrar` "
     "(BashOperator) que grava em `/opt/airflow/dados/cap04/mostrar_{{ ds_nodash }}.txt` a linha "
     "`{{ ds }} {{ ds_nodash }} {{ macros.ds_add(ds, -1) }} {{ dag.dag_id }}` (crie a pasta antes com `mkdir -p`).",
     "cap04_templates.py",
     r'''import pendulum
from airflow.sdk import DAG
from airflow.providers.standard.operators.bash import BashOperator

with DAG(dag_id="cap04_templates", schedule="@daily", catchup=False,
         start_date=pendulum.datetime(2026, 1, 1, tz="America/Sao_Paulo"), tags=["curso", "cap04"]):
    BashOperator(
        task_id="mostrar",
        bash_command=(
            "mkdir -p /opt/airflow/dados/cap04 && "
            "echo '{{ ds }} {{ ds_nodash }} {{ macros.ds_add(ds, -1) }} {{ dag.dag_id }}' "
            "> /opt/airflow/dados/cap04/mostrar_{{ ds_nodash }}.txt"
        ),
    )''',
     {"data": "2026-01-05",
      "checagem": 'resultado = open("/opt/airflow/dados/cap04/mostrar_20260105.txt").read().strip()'}),

    ("tarefa",
     "**Veja o template renderizado** sem rodar a tarefa: `airflow tasks render cap04_templates mostrar "
     "2026-01-05`. Na interface, cada tarefa executada tem a aba **Rendered Templates**, que mostra o mesmo.",
     r'''airflow("tasks", "render", "cap04_templates", "mostrar", "2026-01-05")'''),

    ("dag",
     "**Template em Python e parâmetro validado.** Crie `cap04_parametros` (sem agenda) com "
     "`params={\"tipo\": Param(\"compra\", enum=[\"visualizacao\", \"carrinho\", \"compra\"])}` e duas tarefas:\n"
     "1. `contar` (PythonOperator) com `op_kwargs={\"dia\": \"{{ ds }}\", \"tipo\": \"{{ params.tipo }}\"}`. A "
     "função busca os eventos de `dia` até `dia + 1` na API, conta os do `tipo` e grava o número em "
     "`/opt/airflow/dados/cap04/<tipo>_<dia>.txt`;\n"
     "2. `relatar` (`@task`): com `get_current_context()`, lê `ds` e `params[\"tipo\"]` e devolve o texto "
     "`\"<tipo> em <ds>\"`.\n\n"
     "`contar >> relatar`. O conferidor dispara com `conf={\"tipo\": \"carrinho\"}`, que substitui o padrão.",
     "cap04_parametros.py",
     r'''import os
from datetime import date, timedelta

import pendulum
import requests
from airflow.sdk import DAG, Param, get_current_context, task
from airflow.providers.standard.operators.python import PythonOperator


def _contar(dia, tipo):
    fim = (date.fromisoformat(dia) + timedelta(days=1)).isoformat()
    eventos = requests.get("http://api-aurora:5000/eventos", params={"inicio": dia, "fim": fim}, timeout=10).json()
    n = sum(1 for e in eventos if e["tipo"] == tipo)
    os.makedirs("/opt/airflow/dados/cap04", exist_ok=True)
    with open(f"/opt/airflow/dados/cap04/{tipo}_{dia}.txt", "w") as f:
        f.write(str(n))
    return n


with DAG(dag_id="cap04_parametros", schedule=None,
         start_date=pendulum.datetime(2026, 1, 1, tz="America/Sao_Paulo"),
         params={"tipo": Param("compra", enum=["visualizacao", "carrinho", "compra"])},
         tags=["curso", "cap04"]):
    contar = PythonOperator(task_id="contar", python_callable=_contar,
                            op_kwargs={"dia": "{{ ds }}", "tipo": "{{ params.tipo }}"})

    @task
    def relatar():
        ctx = get_current_context()
        return f"{ctx['params']['tipo']} em {ctx['ds']}"

    contar >> relatar()''',
     {"data": "2026-01-05", "conf": {"tipo": "carrinho"},
      "checagem": 'resultado = open("/opt/airflow/dados/cap04/carrinho_2026-01-05.txt").read()'}),

    ("texto",
     "Tente disparar o `cap04_parametros` pela interface (**Trigger**): o formulário vem com uma lista de opções, "
     "gerada a partir do `Param`. Um valor fora do `enum` é recusado antes de a execução começar."),

    ("dag",
     "**Macros suas.** Crie `cap04_macros` (agenda `@daily`) com `user_defined_macros={\"loja\": \"Mercado "
     "Aurora\", \"arquivo_do_dia\": arquivo_do_dia}`, em que `arquivo_do_dia(ds)` devolve "
     "`/opt/airflow/dados/cap04/<ds>_macros.txt`. A tarefa `anotar` (BashOperator) grava `{{ loja }}` nesse "
     "arquivo: `echo '{{ loja }}' > {{ arquivo_do_dia(ds) }}`.",
     "cap04_macros.py",
     r'''import pendulum
from airflow.sdk import DAG
from airflow.providers.standard.operators.bash import BashOperator


def arquivo_do_dia(ds):
    return f"/opt/airflow/dados/cap04/{ds}_macros.txt"


with DAG(dag_id="cap04_macros", schedule="@daily", catchup=False,
         start_date=pendulum.datetime(2026, 1, 1, tz="America/Sao_Paulo"),
         user_defined_macros={"loja": "Mercado Aurora", "arquivo_do_dia": arquivo_do_dia},
         tags=["curso", "cap04"]):
    BashOperator(task_id="anotar",
                 bash_command="mkdir -p /opt/airflow/dados/cap04 && echo '{{ loja }}' > {{ arquivo_do_dia(ds) }}")''',
     {"data": "2026-01-05",
      "checagem": 'resultado = open("/opt/airflow/dados/cap04/2026-01-05_macros.txt").read().strip()'}),

    ("texto",
     "## Para fixar\n"
     "- Template só funciona nos campos listados em `template_fields`. Um texto com `{{ ds }}` passado a um campo "
     "comum chega literal.\n"
     "- Se um operador ou parâmetro terminar em `.sql`, `.sh` ou outra extensão de `template_ext`, o Airflow lê o "
     "arquivo e renderiza o conteúdo. Por isso um comando que termina em `.sh` às vezes dá *TemplateNotFound*: "
     "termine o comando com um espaço."),
]
