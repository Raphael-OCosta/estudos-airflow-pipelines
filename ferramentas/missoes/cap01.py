TITULO = "Primeiro contato com o Airflow 3"
MISSAO = (
    "Você foi contratado pelo **Mercado Aurora**, um supermercado online, para colocar ordem nos pipelines de dados. "
    "Hoje eles rodam como scripts soltos no cron: quando um falha, ninguém sabe; quando a API cai, o relatório sai "
    "vazio. Neste capítulo você sobe o Airflow 3.4 no Docker, entende quem faz o quê na arquitetura nova e escreve "
    "o primeiro DAG, primeiro com operadores clássicos e depois com a TaskFlow API."
)
ENTREGA = "subir o ambiente, explicar os componentes do Airflow 3, escrever e rodar um DAG e acionar o Airflow pela API REST."
LEITURA = [("Data Pipelines with Apache Airflow, 2ª ed., cap. 1 e 2", ""),
           ("Practical Guide to Apache Airflow 3, cap. 1, 2 e 5", ""),
           ("Documentação: arquitetura do Airflow", "https://airflow.apache.org/docs/apache-airflow/stable/core-concepts/overview.html"),
           ("Documentação: Task SDK", "https://airflow.apache.org/docs/task-sdk/stable/index.html")]

PASSOS = [
    ("texto",
     "## Ideia em 30 segundos\n"
     "- **Pipeline como grafo**: um DAG (grafo acíclico dirigido) lista tarefas e as dependências entre elas. O "
     "Airflow decide **quando** rodar cada tarefa, **onde** e **o que fazer** quando ela falha.\n"
     "- **Operador** é o molde (BashOperator roda um comando, PythonOperator chama uma função); **tarefa** é o "
     "operador dentro de um DAG, com um `task_id`.\n"
     "- O DAG é **código Python**: versionado no Git, testável e revisado como qualquer código.\n"
     "- Duas formas de pensar (Practical Guide, cap. 1): **orientada a tarefas** (o que fazer, em que ordem) e "
     "**orientada a assets** (que dado eu produzo e quem depende dele). O capítulo 6 trata dos assets.\n\n"
     "## Os componentes do Airflow 3 (o que está rodando no seu Docker)\n"
     "| Contêiner | Papel |\n|---|---|\n"
     "| `airflow-apiserver` | interface web, API REST v2 e a **Execution API** que as tarefas usam |\n"
     "| `airflow-scheduler` | decide o que rodar e entrega ao **executor** (aqui, LocalExecutor) |\n"
     "| `airflow-dag-processor` | lê os arquivos de DAG e grava a versão serializada no banco (no Airflow 2 isso era do scheduler) |\n"
     "| `airflow-triggerer` | acompanha tarefas *deferrable* (esperas longas sem ocupar um worker) |\n"
     "| `postgres` | banco de **metadados** (estado de cada execução) e o armazém `dw` do curso |\n"
     "| `api-aurora` | a API simulada do Mercado Aurora (produtos, eventos, avaliações) |\n\n"
     "A mudança grande do Airflow 3: as tarefas **não acessam mais o banco de metadados direto**. Elas falam com o "
     "apiserver pelo **Task SDK**. Por isso os imports novos vêm de `airflow.sdk`."),

    ("pronto",
     "**Situação do ambiente.** A Preparação já subiu tudo. Veja os contêineres e a versão.",
     r'''situacao()
airflow("version")'''),

    ("tarefa",
     "**Pergunte ao Airflow.** Use `airflow(...)` (a linha de comando dentro do contêiner) para ver o executor "
     "configurado (`config get-value core executor`) e o fuso horário padrão (`config get-value core "
     "default_timezone`).",
     r'''airflow("config", "get-value", "core", "executor")
airflow("config", "get-value", "core", "default_timezone")'''),

    ("dag",
     "**Seu primeiro DAG.** Crie o DAG `cap01_ola` (sem agenda: `schedule=None`, `start_date` em 01/01/2026 no fuso "
     "de São Paulo) com duas tarefas:\n"
     "- `dizer_ola`: um `BashOperator` que roda `echo \"Olá, Mercado Aurora\"`;\n"
     "- `contar_letras`: um `PythonOperator` que chama uma função que devolve `len(\"Mercado Aurora\")`.\n\n"
     "Ligue `dizer_ola >> contar_letras`. Imports: `from airflow.sdk import DAG` e os operadores de "
     "`airflow.providers.standard.operators.bash` e `.python`.",
     "cap01_ola.py",
     r'''import pendulum
from airflow.sdk import DAG
from airflow.providers.standard.operators.bash import BashOperator
from airflow.providers.standard.operators.python import PythonOperator


def _contar_letras():
    return len("Mercado Aurora")


with DAG(
    dag_id="cap01_ola",
    schedule=None,
    start_date=pendulum.datetime(2026, 1, 1, tz="America/Sao_Paulo"),
    tags=["curso", "cap01"],
):
    dizer_ola = BashOperator(task_id="dizer_ola", bash_command='echo "Olá, Mercado Aurora"')
    contar_letras = PythonOperator(task_id="contar_letras", python_callable=_contar_letras)
    dizer_ola >> contar_letras''',
     {"inicio": "import pendulum\nfrom airflow.sdk import DAG\n"}),

    ("texto",
     "O conferidor rodou o DAG com `dag.test()`: executa tudo num processo só, sem esperar o agendador. É o jeito "
     "mais rápido de testar enquanto escreve. Na vida real o DAG vai para a pasta `dags/`, o DAG Processor lê o "
     "arquivo (aqui a cada 15 s) e o scheduler dispara nas datas certas."),

    ("dag",
     "**O mesmo DAG com TaskFlow.** Reescreva como `cap01_ola_taskflow` usando os decoradores `@dag` e `@task` de "
     "`airflow.sdk`. As tarefas são as funções `dizer_ola()` (use `@task.bash`, que devolve o comando como texto) "
     "e `contar_letras()`. Ligue as duas e chame `cap01_ola_taskflow()` no fim do arquivo (sem essa chamada o DAG "
     "não existe).",
     "cap01_ola_taskflow.py",
     r'''import pendulum
from airflow.sdk import dag, task


@dag(schedule=None, start_date=pendulum.datetime(2026, 1, 1, tz="America/Sao_Paulo"), tags=["curso", "cap01"])
def cap01_ola_taskflow():
    @task.bash
    def dizer_ola():
        return 'echo "Olá, Mercado Aurora"'

    @task
    def contar_letras():
        return len("Mercado Aurora")

    dizer_ola() >> contar_letras()


cap01_ola_taskflow()''',
     {"inicio": "import pendulum\nfrom airflow.sdk import dag, task\n"}),

    ("tarefa",
     "**Pela interface.** Abra http://localhost:8080 (o modo de estudo não pede login). Ache o `cap01_ola`, veja o "
     "**Graph** e o código em **Code**. Depois, aqui no caderno, espere o DAG Processor achar o arquivo com "
     "`esperar_dag(\"cap01_ola\")` e mostre os campos `dag_id`, `is_paused` e `bundle_name` da resposta.",
     r'''info = esperar_dag("cap01_ola")
{k: info[k] for k in ("dag_id", "is_paused", "bundle_name")}'''),

    ("tarefa",
     "**Pela API REST.** Todo DAG nasce pausado. Use `api(\"PATCH\", \"/dags/cap01_ola\", is_paused=False)` para "
     "despausar, dispare com `api(\"POST\", \"/dags/cap01_ola/dagRuns\", logical_date=None)` e espere o fim com "
     "`esperar_run(dag_id, run_id)`. Agora quem rodou foi o scheduler de verdade: veja a execução na interface.",
     r'''api("PATCH", "/dags/cap01_ola", is_paused=False)
run = api("POST", "/dags/cap01_ola/dagRuns", logical_date=None)
print(run["dag_run_id"], "->", esperar_run("cap01_ola", run["dag_run_id"]))'''),

    ("texto",
     "## Para fixar\n"
     "- O arquivo do DAG é lido muitas vezes (a cada poucos segundos). Ele só **descreve** o trabalho; o trabalho "
     "pesado fica dentro das tarefas.\n"
     "- `dag.test()` para desenvolver, o scheduler para produção, a API REST para integrar com outros sistemas."),
]
