TITULO = "Anatomia de um DAG: o catálogo do Mercado Aurora"
MISSAO = (
    "O time de compras quer, todo dia, um resumo do catálogo por categoria. A versão atual é um script que baixa, "
    "calcula e grava tudo de uma vez; se a API falha no meio, ninguém percebe. Você vai quebrar o trabalho em "
    "tarefas pequenas, passar dados entre elas do jeito certo (arquivo para dado grande, XCom para dado pequeno) e "
    "fazer o DAG sobreviver a uma API instável com retentativas."
)
ENTREGA = "dividir um script em tarefas, usar Bash, Python e TaskFlow juntos, passar dados por arquivo e por XCom e configurar retentativas."
LEITURA = [("Data Pipelines with Apache Airflow, 2ª ed., cap. 2 (Anatomy of an Airflow DAG)", ""),
           ("Practical Guide to Apache Airflow 3, cap. 2 (Write your first pipeline)", ""),
           ("TaskFlow API", "https://airflow.apache.org/docs/apache-airflow/stable/core-concepts/taskflow.html"),
           ("XComs", "https://airflow.apache.org/docs/apache-airflow/stable/core-concepts/xcoms.html")]

PASSOS = [
    ("texto",
     "## Ideia em 30 segundos\n"
     "- Cada tarefa deve fazer **uma coisa**: baixar, transformar, publicar. Se uma falha, você refaz só ela.\n"
     "- Tarefas podem rodar em máquinas diferentes. Não conte com variáveis em memória entre elas: passe dados por "
     "**arquivo/armazenamento** (dado grande) ou por **XCom** (dado pequeno, guardado no banco).\n"
     "- Na TaskFlow, o `return` de uma `@task` vira XCom, e passar o resultado como argumento cria a dependência.\n"
     "- `retries` e `retry_delay` fazem o Airflow tentar de novo sozinho. Bom para falha passageira, como uma API "
     "sobrecarregada.\n\n"
     "A API do Mercado Aurora fica em `http://api-aurora:5000` **de dentro dos contêineres** (no seu Windows, "
     "`http://localhost:5000`). As saídas vão para `/opt/airflow/dados`, que é a pasta `dados/` do curso."),

    ("tarefa",
     "**Conheça a API.** Do Windows, use `requests` para baixar `http://localhost:5000/produtos` e mostre como "
     "DataFrame.",
     r'''import requests
pd.DataFrame(requests.get("http://localhost:5000/produtos").json())'''),

    ("dag",
     "**Três tarefas, três operadores.** Crie `cap02_catalogo` (sem agenda) com:\n"
     "1. `baixar` (BashOperator): `mkdir -p /opt/airflow/dados/cap02 && curl -sf -o "
     "/opt/airflow/dados/cap02/produtos.json http://api-aurora:5000/produtos`;\n"
     "2. `resumir` (PythonOperator): lê o JSON e grava `/opt/airflow/dados/cap02/categorias.csv` com as colunas "
     "`categoria,produtos,preco_medio` (preço médio com 2 casas), uma linha por categoria em ordem alfabética;\n"
     "3. `avisar` (BashOperator): `echo \"categorias: $(wc -l < /opt/airflow/dados/cap02/categorias.csv)\"`.\n\n"
     "Ordem: `baixar >> resumir >> avisar`.",
     "cap02_catalogo.py",
     r'''import csv
import json
from collections import defaultdict

import pendulum
from airflow.sdk import DAG
from airflow.providers.standard.operators.bash import BashOperator
from airflow.providers.standard.operators.python import PythonOperator

PASTA = "/opt/airflow/dados/cap02"


def _resumir():
    with open(f"{PASTA}/produtos.json", encoding="utf-8") as f:
        produtos = json.load(f)
    grupos = defaultdict(list)
    for p in produtos:
        grupos[p["categoria"]].append(p["preco"])
    with open(f"{PASTA}/categorias.csv", "w", newline="", encoding="utf-8") as f:
        w = csv.writer(f)
        w.writerow(["categoria", "produtos", "preco_medio"])
        for cat in sorted(grupos):
            precos = grupos[cat]
            w.writerow([cat, len(precos), round(sum(precos) / len(precos), 2)])


with DAG(dag_id="cap02_catalogo", schedule=None,
         start_date=pendulum.datetime(2026, 1, 1, tz="America/Sao_Paulo"), tags=["curso", "cap02"]):
    baixar = BashOperator(
        task_id="baixar",
        bash_command=f"mkdir -p {PASTA} && curl -sf -o {PASTA}/produtos.json http://api-aurora:5000/produtos",
    )
    resumir = PythonOperator(task_id="resumir", python_callable=_resumir)
    avisar = BashOperator(task_id="avisar", bash_command=f'echo "categorias: $(wc -l < {PASTA}/categorias.csv)"')
    baixar >> resumir >> avisar''',
     {"checagem": 'resultado = open("/opt/airflow/dados/cap02/categorias.csv", encoding="utf-8").read().splitlines()'}),

    ("tarefa",
     "**Confira a saída.** Leia `dados(\"cap02/categorias.csv\")` com o pandas.",
     r'''pd.read_csv(dados("cap02/categorias.csv"))'''),

    ("dag",
     "**A versão TaskFlow, com XCom.** Crie `cap02_catalogo_taskflow` com três `@task`:\n"
     "- `buscar()` devolve a lista de produtos (use `requests.get(...).json()`);\n"
     "- `por_categoria(produtos)` devolve um dicionário `{categoria: quantidade}`;\n"
     "- `salvar(contagem)` grava `/opt/airflow/dados/cap02/contagem.json` (chaves ordenadas) e devolve o caminho.\n\n"
     "Encadeie passando os resultados: `salvar(por_categoria(buscar()))`. Repare que você não escreveu `>>`.",
     "cap02_catalogo_taskflow.py",
     r'''import json
import os
from collections import Counter

import pendulum
import requests
from airflow.sdk import dag, task


@dag(schedule=None, start_date=pendulum.datetime(2026, 1, 1, tz="America/Sao_Paulo"), tags=["curso", "cap02"])
def cap02_catalogo_taskflow():
    @task
    def buscar():
        r = requests.get("http://api-aurora:5000/produtos", timeout=10)
        r.raise_for_status()
        return r.json()

    @task
    def por_categoria(produtos):
        return dict(Counter(p["categoria"] for p in produtos))

    @task
    def salvar(contagem):
        os.makedirs("/opt/airflow/dados/cap02", exist_ok=True)
        caminho = "/opt/airflow/dados/cap02/contagem.json"
        with open(caminho, "w", encoding="utf-8") as f:
            json.dump(contagem, f, sort_keys=True)
        return caminho

    salvar(por_categoria(buscar()))


cap02_catalogo_taskflow()''',
     {"checagem": 'import json\nresultado = json.load(open("/opt/airflow/dados/cap02/contagem.json"))'}),

    ("texto",
     "**Quando usar XCom?** Para valores pequenos: um caminho, uma contagem, uma lista curta de ids. A lista de "
     "produtos aqui é pequena e cabe bem. Um milhão de linhas, não: o XCom fica no banco de metadados. Nesse caso, "
     "grave em arquivo ou num armazém e passe só o caminho. No Airflow 3 dá para trocar o *backend* de XCom por um "
     "armazenamento de objetos (Practical Guide, cap. 6)."),

    ("dag",
     "**API instável, DAG resiliente.** O endpoint `/instavel?chave=...` falha (HTTP 503) nas duas primeiras "
     "chamadas e responde na terceira. Crie `cap02_instavel` com uma tarefa `chamar_api` (`@task(retries=3, "
     "retry_delay=timedelta(seconds=2))`) que chama `http://api-aurora:5000/instavel` com `params={\"chave\": "
     "\"cap02\"}`, usa `raise_for_status()` e grava em `/opt/airflow/dados/cap02/tentativa.txt` o número da tentativa "
     "que deu certo. Ele está no contexto da tarefa: `get_current_context()[\"ti\"].try_number`.",
     "cap02_instavel.py",
     r'''from datetime import timedelta

import pendulum
import requests
from airflow.sdk import dag, get_current_context, task


@dag(schedule=None, start_date=pendulum.datetime(2026, 1, 1, tz="America/Sao_Paulo"), tags=["curso", "cap02"])
def cap02_instavel():
    @task(retries=3, retry_delay=timedelta(seconds=2))
    def chamar_api():
        r = requests.get("http://api-aurora:5000/instavel", params={"chave": "cap02"}, timeout=10)
        r.raise_for_status()
        with open("/opt/airflow/dados/cap02/tentativa.txt", "w") as f:
            f.write(str(get_current_context()["ti"].try_number))

    chamar_api()


cap02_instavel()''',
     {"checagem": 'resultado = open("/opt/airflow/dados/cap02/tentativa.txt").read()'}),

    ("texto",
     "A tarefa terminou como `success`, mas só na terceira tentativa. Na interface, a execução mostra as tentativas "
     "e o log de cada uma. Regra prática: retentativa resolve falha **passageira** (rede, limite de requisições). "
     "Falha **permanente** (senha errada, coluna que sumiu) só atrasa o alerta. Por isso, use poucas tentativas e "
     "aumente a espera a cada uma (`retry_exponential_backoff=True`)."),
]
