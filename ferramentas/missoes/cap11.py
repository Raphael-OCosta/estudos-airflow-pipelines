TITULO = "Produção, segurança, nuvem e migração do Airflow 2"
MISSAO = (
    "O Mercado Aurora vai levar o Airflow para produção e ainda tem DAGs antigos, escritos para o Airflow 2. Antes "
    "de escolher onde rodar, você precisa entender o que muda em produção (executor, banco, logs, métricas, "
    "segurança), conhecer as opções gerenciadas na nuvem e saber migrar um DAG antigo para o Airflow 3, com ajuda "
    "do `ruff`."
)
ENTREGA = "inspecionar a saúde e a configuração do Airflow, comparar executores e formas de implantação, aplicar regras de segurança e migrar um DAG do Airflow 2 para o 3."
LEITURA = [("Data Pipelines with Apache Airflow, 2ª ed., cap. 11, 15, 16 e 17", ""),
           ("Data Pipelines with Apache Airflow, 1ª ed., cap. 15 a 18 (Airflow na AWS, Azure e GCP)", ""),
           ("Practical Guide to Apache Airflow 3, cap. 5, 6 e 8", ""),
           ("Atualizar para o Airflow 3", "https://airflow.apache.org/docs/apache-airflow/stable/installation/upgrading_to_airflow3.html"),
           ("Helm chart oficial", "https://airflow.apache.org/docs/helm-chart/stable/index.html")]

LEGADO = r'''from datetime import datetime

from airflow import DAG
from airflow.operators.bash import BashOperator
from airflow.operators.python import PythonOperator
from airflow.utils.dates import days_ago


def _resumo(execution_date, **context):
    with open("/opt/airflow/dados/cap11/resumo.txt", "w") as f:
        f.write(execution_date.strftime("%Y-%m-%d"))


with DAG("cap11_migrado", schedule_interval="@daily", start_date=days_ago(3), catchup=False) as dag:
    inicio = BashOperator(task_id="inicio", bash_command="mkdir -p /opt/airflow/dados/cap11 && echo {{ execution_date }}")
    resumo = PythonOperator(task_id="resumo", python_callable=_resumo, provide_context=True)
    inicio >> resumo
'''

PASSOS = [
    ("texto",
     "## Ideia em 30 segundos\n"
     "- **Executor** decide onde as tarefas rodam: `LocalExecutor` (processos na mesma máquina, este curso), "
     "`CeleryExecutor` (fila + workers), `KubernetesExecutor` (um pod por tarefa), `EdgeExecutor` (workers "
     "remotos, Airflow 3). O Airflow 3 permite vários executores ao mesmo tempo, escolhidos por tarefa.\n"
     "- **Banco de metadados** de produção: Postgres ou MySQL gerenciado, com backup. Nunca SQLite.\n"
     "- **Escala**: vários schedulers e apiservers em paralelo; limites como `parallelism`, "
     "`max_active_tasks_per_dag`, pools.\n"
     "- **Logs** das tarefas em armazenamento remoto (S3, Blob, GCS); **métricas** por StatsD ou OpenTelemetry "
     "para Prometheus/Grafana; **alertas** de scheduler parado e de fila crescendo (livro 2ª ed., cap. 15).\n"
     "- **Segurança** (cap. 16): *auth manager* com papéis (o FAB tem RBAC; o *Simple*, usado aqui, é só para "
     "desenvolvimento), chave Fernet para cifrar senhas de conexões no banco, HTTPS, login corporativo "
     "(LDAP/OAuth) e *secrets backend* (Key Vault, Secrets Manager, Vault) no lugar de senhas no banco.\n"
     "- **Remote Execution** (Practical Guide, cap. 5): as tarefas podem rodar em outra rede ou nuvem e falar com o "
     "Airflow só pela Execution API."),

    ("tarefa",
     "**Saúde do ambiente.** Chame `api(\"GET\", \"/monitor/health\")` e veja o estado de cada componente "
     "(metadatabase, scheduler, triggerer, dag_processor). Depois consulte `core parallelism` e "
     "`scheduler scheduler_heartbeat_sec` com `airflow(\"config\", \"get-value\", ...)`.",
     r'''saude = api("GET", "/monitor/health")
print({k: v.get("status") for k, v in saude.items()})
airflow("config", "get-value", "core", "parallelism")
airflow("config", "get-value", "scheduler", "scheduler_heartbeat_sec")'''),

    ("texto",
     "## Onde rodar o Airflow\n"
     "| Opção | Quando faz sentido |\n|---|---|\n"
     "| **Astronomer (Astro)** | serviço gerenciado pela empresa que mais contribui com o Airflow; Astro CLI para o "
     "ambiente local (Practical Guide, cap. 6) |\n"
     "| **Amazon MWAA** | já está na AWS; integra com IAM, S3 e CloudWatch (1ª ed., cap. 16) |\n"
     "| **Google Cloud Composer** | já está no GCP; DAGs num bucket do Cloud Storage (1ª ed., cap. 18) |\n"
     "| **Azure** | Apache Airflow Job no Microsoft Fabric (Data Factory), ou Airflow próprio no AKS com o Helm "
     "chart (1ª ed., cap. 17 mostra o caminho com contêineres) |\n"
     "| **Kubernetes com o Helm chart oficial** | controle total, time de plataforma disponível (2ª ed., seção 17.2) |\n"
     "| **Docker Compose** | desenvolvimento e estudo, como este curso; não é recomendado para produção |\n\n"
     "Nos três casos de nuvem, o padrão é o mesmo: DAGs versionados no Git, publicados por CI/CD (num bucket ou "
     "num `GitDagBundle`), conexões no gerenciador de segredos da nuvem e logs no armazenamento da nuvem."),

    ("texto",
     "## Tarefas em contêineres (livro 2ª ed., cap. 11)\n"
     "Quando cada tarefa precisa de bibliotecas diferentes (uma usa pandas 1, outra pandas 2), rode a tarefa num "
     "contêiner próprio: `DockerOperator` (um servidor com Docker) ou `KubernetesPodOperator` (um pod no cluster). O "
     "Airflow só orquestra; a imagem traz o ambiente. Exemplo:\n"
     "```python\nfrom airflow.providers.cncf.kubernetes.operators.pod import KubernetesPodOperator\n\n"
     "treinar = KubernetesPodOperator(\n    task_id=\"treinar\", name=\"treinar-modelo\", namespace=\"dados\",\n"
     "    image=\"aurora/treino:1.4\", cmds=[\"python\", \"treinar.py\"],\n"
     "    arguments=[\"--dia\", \"{{ data_interval_start | ds }}\"],\n)\n```\n"
     "Neste curso isso fica só como leitura: o Docker do curso não expõe o *socket* para o Airflow, por "
     "segurança."),

    ("texto",
     "## Do Airflow 2 para o 3 (Practical Guide, cap. 8)\n"
     "| Airflow 2 | Airflow 3 |\n|---|---|\n"
     "| `from airflow import DAG`, `from airflow.decorators import dag, task` | `from airflow.sdk import DAG, dag, task` |\n"
     "| `airflow.operators.bash/python/empty` | `airflow.providers.standard.operators.*` |\n"
     "| `schedule_interval=`, `timetable=` | `schedule=` |\n"
     "| `execution_date`, `next_ds`, `prev_ds`, `tomorrow_ds` | `logical_date` e `data_interval_*` |\n"
     "| `days_ago(3)` | `pendulum.datetime(...)` fixo |\n"
     "| `provide_context=True` | não existe mais (o contexto vai sempre) |\n"
     "| tarefas acessando o banco de metadados | proibido; use a API REST ou o Task SDK |\n"
     "| SubDAGs, SLA | TaskGroups, Deadline Alerts |\n"
     "| API REST `/api/v1` | `/api/v2` com token JWT |\n"
     "| `catchup=True` por padrão | `catchup=False` por padrão |\n\n"
     "O `ruff` tem regras `AIR3xx` que apontam boa parte disso automaticamente."),

    ("pronto",
     "**Um DAG antigo.** Esta célula grava um DAG do Airflow 2 em `dados/legado/` (fora da pasta de DAGs, para não "
     "gerar erro de importação).",
     "LEGADO = '''" + LEGADO + "'''\n"
     "dados(\"legado\").mkdir(exist_ok=True)\n"
     "dados(\"legado/cap11_legado.py\").write_text(LEGADO, encoding=\"utf-8\")\n"
     "print(LEGADO)"),

    ("tarefa",
     "**Deixe o ruff apontar.** Rode no contêiner `ruff check --select AIR --preview --no-cache "
     "/opt/airflow/dados/legado/cap11_legado.py` com `bash(...)` e leia cada aviso.",
     r'''saida = bash("ruff check --select AIR --preview --no-cache --output-format concise /opt/airflow/dados/legado/cap11_legado.py")'''),

    ("dag",
     "**Migre.** Reescreva o DAG antigo para o Airflow 3 em `cap11_migrado.py`, mantendo `dag_id`, tarefas, "
     "comportamento e a tag `curso`: imports novos, `schedule=\"@daily\"`, `start_date` fixo em 01/01/2026 (São "
     "Paulo), `catchup=False`, `logical_date` no lugar de `execution_date` (no Bash e no Python) e sem "
     "`provide_context`. O `resumo` grava a `logical_date` (AAAA-MM-DD) em `/opt/airflow/dados/cap11/resumo.txt`.",
     "cap11_migrado.py",
     r'''import pendulum
from airflow.sdk import DAG
from airflow.providers.standard.operators.bash import BashOperator
from airflow.providers.standard.operators.python import PythonOperator


def _resumo(logical_date):
    with open("/opt/airflow/dados/cap11/resumo.txt", "w") as f:
        f.write(logical_date.strftime("%Y-%m-%d"))


with DAG("cap11_migrado", schedule="@daily", catchup=False, tags=["curso", "cap11"],
         start_date=pendulum.datetime(2026, 1, 1, tz="America/Sao_Paulo")):
    inicio = BashOperator(task_id="inicio",
                          bash_command="mkdir -p /opt/airflow/dados/cap11 && echo {{ logical_date }}")
    resumo = PythonOperator(task_id="resumo", python_callable=_resumo)
    inicio >> resumo''',
     {"data": "2026-01-05", "checagem": 'resultado = open("/opt/airflow/dados/cap11/resumo.txt").read()'}),

    ("tarefa",
     "**Confirme com o ruff** que o arquivo migrado (`/opt/airflow/<sua pasta de DAGs>/cap11_migrado.py`) passa "
     "nas regras `AIR`. Use `pasta_dags().name` para montar o caminho.",
     r'''bash(f"ruff check --select AIR --preview --no-cache /opt/airflow/{pasta_dags().name}/cap11_migrado.py")'''),

    ("texto",
     "## Para fixar\n"
     "- Migrar costuma ser 80% imports e nomes de parâmetros; os 20% difíceis são tarefas que liam ou escreviam "
     "direto no banco de metadados. Elas precisam passar a usar a API.\n"
     "- Antes de atualizar a produção: `ruff` nos DAGs, `airflow config lint` na configuração, teste num ambiente "
     "de homologação com uma cópia do banco (Practical Guide, seção 8.3)."),
]
