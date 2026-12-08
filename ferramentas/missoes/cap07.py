TITULO = "Sistemas externos: conexões, hooks e o armazém"
MISSAO = (
    "Arquivos em pasta não servem como fonte para o time de BI. O Mercado Aurora tem um armazém **Postgres** (o "
    "banco `dw`) e você vai carregar nele os eventos de cada dia, sem nenhuma senha no código: as credenciais "
    "ficam em **conexões** do Airflow, e o trabalho com cada sistema fica com os **hooks** e operadores dos "
    "*providers*."
)
ENTREGA = "usar conexões e variáveis, criar tabelas com SQLExecuteQueryOperator, buscar dados com HttpHook e carregar com PostgresHook de forma idempotente."
LEITURA = [("Data Pipelines with Apache Airflow, 2ª ed., cap. 8 (Communicating with external systems)", ""),
           ("Data Pipelines with Apache Airflow, 1ª ed., cap. 7 (Communicating with external systems)", ""),
           ("Conexões", "https://airflow.apache.org/docs/apache-airflow/stable/authoring-and-scheduling/connections.html"),
           ("Variáveis", "https://airflow.apache.org/docs/apache-airflow/stable/core-concepts/variables.html"),
           ("Provider common.sql", "https://airflow.apache.org/docs/apache-airflow-providers-common-sql/stable/")]

PASSOS = [
    ("texto",
     "## Ideia em 30 segundos\n"
     "- **Conexão**: host, porta, usuário, senha e extras, com um id (`dw`, `api_aurora`). Pode vir da interface, "
     "de variável de ambiente `AIRFLOW_CONN_<ID>` (é o que este ambiente usa, veja o `docker-compose.yml`) ou de um "
     "*secrets backend* (Vault, Azure Key Vault, AWS Secrets Manager).\n"
     "- **Hook**: a classe que sabe falar com um sistema usando uma conexão (`PostgresHook`, `HttpHook`, `S3Hook`). "
     "Operadores usam hooks por dentro.\n"
     "- **Provider**: pacote que traz hooks e operadores de um sistema (`apache-airflow-providers-postgres`).\n"
     "- **Variável**: configuração simples (`Variable.get(\"pasta_dados\")` ou `{{ var.value.pasta_dados }}`). Leia "
     "dentro da tarefa, não no topo do arquivo, porque o arquivo é lido a cada poucos segundos.\n"
     "- Carga idempotente no banco: **apague o intervalo e insira de novo** (ou use `INSERT ... ON CONFLICT`)."),

    ("tarefa",
     "**Veja as conexões.** Mostre a conexão `dw` com `airflow(\"connections\", \"get\", \"dw\", \"-o\", \"json\")` "
     "e a variável `pasta_dados` com `airflow(\"variables\", \"get\", \"pasta_dados\")`. As duas vêm de variáveis de "
     "ambiente do contêiner.",
     r'''airflow("connections", "get", "dw", "-o", "json")
airflow("variables", "get", "pasta_dados")'''),

    ("dag",
     "**Criar as tabelas.** Crie `cap07_tabelas` (sem agenda) com uma tarefa `criar` (`SQLExecuteQueryOperator` de "
     "`airflow.providers.common.sql.operators.sql`, `conn_id=\"dw\"`) que executa:\n"
     "```sql\nCREATE SCHEMA IF NOT EXISTS aurora;\n"
     "CREATE TABLE IF NOT EXISTS aurora.eventos (id TEXT PRIMARY KEY, dia DATE NOT NULL, usuario TEXT,\n"
     "  produto_id INT, tipo TEXT, quantidade INT, momento TIMESTAMP);\n"
     "CREATE TABLE IF NOT EXISTS aurora.resumo_diario (dia DATE, tipo TEXT, eventos INT, PRIMARY KEY (dia, tipo));\n```",
     "cap07_tabelas.py",
     r'''import pendulum
from airflow.sdk import DAG
from airflow.providers.common.sql.operators.sql import SQLExecuteQueryOperator

SQL = """
CREATE SCHEMA IF NOT EXISTS aurora;
CREATE TABLE IF NOT EXISTS aurora.eventos (id TEXT PRIMARY KEY, dia DATE NOT NULL, usuario TEXT,
  produto_id INT, tipo TEXT, quantidade INT, momento TIMESTAMP);
CREATE TABLE IF NOT EXISTS aurora.resumo_diario (dia DATE, tipo TEXT, eventos INT, PRIMARY KEY (dia, tipo));
"""

with DAG(dag_id="cap07_tabelas", schedule=None,
         start_date=pendulum.datetime(2026, 1, 1, tz="America/Sao_Paulo"), tags=["curso", "cap07"]):
    SQLExecuteQueryOperator(task_id="criar", conn_id="dw", sql=SQL)''',
     {"checagem": ('from airflow.providers.postgres.hooks.postgres import PostgresHook\n'
                   'resultado = [r[0] for r in PostgresHook(postgres_conn_id="dw").get_records('
                   '"SELECT table_name FROM information_schema.tables WHERE table_schema = \'aurora\' '
                   'AND table_name IN (\'eventos\', \'resumo_diario\') ORDER BY 1")]')}),

    ("dag",
     "**Carga diária idempotente.** Crie `cap07_carga` (`CronDataIntervalTimetable(\"@daily\", timezone="
     "\"America/Sao_Paulo\")`, `catchup=False`) com:\n"
     "1. `extrair` (`@task`): `HttpHook(method=\"GET\", http_conn_id=\"api_aurora\").run(\"eventos\", "
     "data={\"inicio\": ..., \"fim\": ...}).json()` com as datas do intervalo;\n"
     "2. `carregar(eventos)` (`@task`): com `PostgresHook(postgres_conn_id=\"dw\")`, apaga de `aurora.eventos` as "
     "linhas do dia (`DELETE ... WHERE dia = %s`) e insere tudo com `insert_rows` (coluna `dia` = início do "
     "intervalo); devolve quantas linhas inseriu;\n"
     "3. `resumir` (`SQLExecuteQueryOperator`): apaga e recalcula `aurora.resumo_diario` do dia com "
     "`INSERT ... SELECT dia, tipo, count(*) ... GROUP BY dia, tipo`, usando `'{{ data_interval_start | ds }}'` no "
     "SQL.\n\n`carregar(extrair()) >> resumir`. Pré-requisito: o 7.2 já criou as tabelas.",
     "cap07_carga.py",
     r'''import pendulum
from airflow.sdk import DAG, task
from airflow.providers.common.sql.operators.sql import SQLExecuteQueryOperator
from airflow.providers.http.hooks.http import HttpHook
from airflow.providers.postgres.hooks.postgres import PostgresHook
from airflow.timetables.interval import CronDataIntervalTimetable

with DAG(dag_id="cap07_carga", schedule=CronDataIntervalTimetable("@daily", timezone="America/Sao_Paulo"),
         start_date=pendulum.datetime(2026, 1, 1, tz="America/Sao_Paulo"), catchup=False, tags=["curso", "cap07"]):

    @task
    def extrair(data_interval_start=None, data_interval_end=None):
        resposta = HttpHook(method="GET", http_conn_id="api_aurora").run(
            "eventos", data={"inicio": data_interval_start.strftime("%Y-%m-%d"),
                             "fim": data_interval_end.strftime("%Y-%m-%d")})
        return resposta.json()

    @task
    def carregar(eventos, data_interval_start=None):
        dia = data_interval_start.strftime("%Y-%m-%d")
        hook = PostgresHook(postgres_conn_id="dw")
        hook.run("DELETE FROM aurora.eventos WHERE dia = %s", parameters=(dia,))
        linhas = [(e["id"], dia, e["usuario"], e["produto_id"], e["tipo"], e["quantidade"], e["momento"])
                  for e in eventos]
        hook.insert_rows("aurora.eventos", linhas,
                         target_fields=["id", "dia", "usuario", "produto_id", "tipo", "quantidade", "momento"])
        return len(linhas)

    resumir = SQLExecuteQueryOperator(
        task_id="resumir", conn_id="dw",
        sql="""
        DELETE FROM aurora.resumo_diario WHERE dia = '{{ data_interval_start | ds }}';
        INSERT INTO aurora.resumo_diario (dia, tipo, eventos)
        SELECT dia, tipo, count(*) FROM aurora.eventos
        WHERE dia = '{{ data_interval_start | ds }}' GROUP BY dia, tipo;
        """,
    )

    carregar(extrair()) >> resumir''',
     {"data": "2026-01-05",
      "checagem": ('from airflow.providers.postgres.hooks.postgres import PostgresHook\n'
                   'h = PostgresHook(postgres_conn_id="dw")\n'
                   'resultado = [h.get_first("SELECT count(*) FROM aurora.eventos WHERE dia = \'2026-01-04\'")[0],\n'
                   '             [list(r) for r in h.get_records("SELECT tipo, eventos FROM aurora.resumo_diario '
                   'WHERE dia = \'2026-01-04\' ORDER BY tipo")]]')}),

    ("tarefa",
     "**Prove a idempotência.** Rode o mesmo DAG de novo com `inspecionar(\"cap07_carga.py\", rodar=True, "
     "data=\"2026-01-05\")` e conte as linhas do dia 2026-01-04 direto no Postgres (porta 5433 no Windows). Use "
     "`bash(...)` com `psql`, ou o `PostgresHook` numa checagem: `inspecionar(..., checagem=...)`. O número tem "
     "de ser o mesmo da primeira carga.",
     r'''inspecionar("cap07_carga.py", rodar=True, data="2026-01-05",
            checagem='from airflow.providers.postgres.hooks.postgres import PostgresHook\n'
                     'resultado = PostgresHook(postgres_conn_id="dw").get_first('
                     '"SELECT count(*) FROM aurora.eventos WHERE dia = \'2026-01-04\'")[0]')'''),

    ("dag",
     "**Variáveis no lugar de caminhos fixos.** Crie `cap07_variaveis` (sem agenda) com:\n"
     "- `exportar` (`@task`): lê `Variable.get(\"pasta_dados\")` **dentro da tarefa**, consulta `aurora.resumo_diario` "
     "do dia 2026-01-04 e grava `<pasta>/cap07/resumo_2026-01-04.csv` (`tipo,eventos`, ordenado por tipo);\n"
     "- `conferir_arquivo` (BashOperator): `wc -l {{ var.value.pasta_dados }}/cap07/resumo_2026-01-04.csv`.",
     "cap07_variaveis.py",
     r'''import csv
import os

import pendulum
from airflow.sdk import DAG, Variable, task
from airflow.providers.postgres.hooks.postgres import PostgresHook
from airflow.providers.standard.operators.bash import BashOperator

with DAG(dag_id="cap07_variaveis", schedule=None,
         start_date=pendulum.datetime(2026, 1, 1, tz="America/Sao_Paulo"), tags=["curso", "cap07"]):

    @task
    def exportar():
        pasta = Variable.get("pasta_dados")
        linhas = PostgresHook(postgres_conn_id="dw").get_records(
            "SELECT tipo, eventos FROM aurora.resumo_diario WHERE dia = '2026-01-04' ORDER BY tipo")
        os.makedirs(f"{pasta}/cap07", exist_ok=True)
        with open(f"{pasta}/cap07/resumo_2026-01-04.csv", "w", newline="", encoding="utf-8") as f:
            w = csv.writer(f)
            w.writerow(["tipo", "eventos"])
            w.writerows(linhas)

    conferir_arquivo = BashOperator(task_id="conferir_arquivo",
                                    bash_command="wc -l {{ var.value.pasta_dados }}/cap07/resumo_2026-01-04.csv")
    exportar() >> conferir_arquivo''',
     {"checagem": 'resultado = open("/opt/airflow/dados/cap07/resumo_2026-01-04.csv").read().splitlines()'}),

    ("tarefa",
     "**Os dados no pandas.** Do Windows, leia `aurora.resumo_diario` com o pandas pela porta 5433, usando o "
     "`psycopg2` (já está no `.venv`): "
     "`pd.read_sql(\"SELECT * FROM aurora.resumo_diario ORDER BY dia, tipo\", psycopg2.connect(...))`, com host "
     "`localhost`, porta `5433`, banco `dw` e usuário/senha `airflow` (credenciais só deste laboratório local).",
     r'''import psycopg2
with psycopg2.connect(host="localhost", port=5433, dbname="dw", user="airflow", password="airflow") as cx:
    resumo = pd.read_sql("SELECT * FROM aurora.resumo_diario ORDER BY dia, tipo", cx)
resumo'''),

    ("texto",
     "## Para fixar\n"
     "- O código do DAG não tem senha nenhuma: troque o ambiente (dev, homologação, produção) trocando só as "
     "conexões.\n"
     "- O livro (2ª ed., seção 8.3) mostra o padrão **mover dados entre sistemas** (Postgres para S3) e reforça: "
     "o Airflow **orquestra**, ele não deve carregar milhões de linhas na memória do worker. Para volume grande, "
     "mande o trabalho para o banco (`INSERT ... SELECT`, `COPY`) ou para um Spark/dbt, como o `resumir` fez."),
]
