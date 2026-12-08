# Apache Airflow 3 na prática

Pipelines de dados com Airflow 3, do primeiro DAG à produção, com conferidor automático.

O curso junta o melhor de três livros num único roteiro prático sobre o **Mercado Aurora**, um supermercado online fictício.

| Fonte | O que veio dela |
|---|---|
| *Data Pipelines with Apache Airflow*, 2ª edição (Manning) | Espinha dorsal: DAGs, agendamento, templates, dependências, assets, sistemas externos, componentes próprios, testes, boas práticas, segurança e operação |
| *Data Pipelines with Apache Airflow*, 1ª edição | Capítulos de nuvem (AWS, Azure, GCP) e de contêineres, que a 2ª edição resume |
| *Practical Guide to Apache Airflow 3* (Manning) | O que é novo no Airflow 3: Task SDK, DAG bundles, versões de DAG, Execution API, inferência sob demanda e a migração do Airflow 2 |

O PDF do repositório `handavidbang/airflow` e o do link cloudfront são a 1ª edição do mesmo livro. Por isso entram como uma fonte só.

Todo o código usa a API atual do Airflow 3.4: `airflow.sdk`, operadores de `airflow.providers.standard`, `schedule=`, assets e API REST `/api/v2`. Os exemplos dos livros que ainda usam o Airflow 2 foram reescritos.

## Capítulos

| Cap. | Conteúdo |
|---|---|
| 1 | Arquitetura do Airflow 3, primeiro DAG (clássico e TaskFlow), interface e API REST |
| 2 | Anatomia de um DAG: operadores, TaskFlow, XCom, retentativas |
| 3 | Agendamento por tempo, intervalos de dados, cargas incrementais, *backfill*, atomicidade e idempotência |
| 4 | Templates Jinja, contexto da tarefa, `Param` e macros |
| 5 | Dependências, *branch*, *short-circuit*, TaskGroups e tarefas dinâmicas (`expand`) |
| 6 | Assets (produtor e consumidor, metadados, condições), sensores e gatilhos externos |
| 7 | Conexões, hooks, Postgres como armazém, Variables e carga idempotente |
| 8 | Hook, operador e sensor próprios |
| 9 | Testes com pytest: integridade dos DAGs, hooks, operadores e execução |
| 10 | Fábrica de DAGs, callbacks, pools, concorrência e versões de DAG |
| 11 | Produção: executores, segurança, nuvem (Astro, MWAA, Composer, Fabric, Helm) e migração do Airflow 2 com `ruff` |
| 12 | Projeto final: ingestão, métricas e pontuação de risco ligadas por assets |

## Como usar

1. Instale o **Docker Desktop** e deixe-o aberto.
2. Crie o ambiente dos cadernos:
   ```powershell
   py -3.12 -m venv .venv
   .venv\Scripts\python.exe -m pip install -r requirements-estudos.txt
   ```
3. Abra `praticar/cap01_...ipynb` no VS Code, escolha o kernel `.venv` e rode a Preparação. Ela sobe o Airflow 3.4, o Postgres e a API do Mercado Aurora com `docker compose`. A primeira vez demora alguns minutos.
4. Interface do Airflow: http://localhost:8080. A API REST fica em `/api/v2`. Neste laboratório local todo usuário é administrador, porque o *auth manager* simples só serve para estudo.
5. Cada exercício grava um arquivo em `dags/` (ou em `testes/`) com `%%writefile`. A célula `conferir("n.k")` lê o DAG no contêiner e roda com `dag.test()`. Depois compara tarefas, dependências, agenda, estados e dados com o gabarito.
6. O gabarito está em `resolvidos/`. Ele grava em `dags_gabarito/` e não mistura com o seu código. Para conferir tudo: `.venv\Scripts\python.exe ferramentas\testar_cadernos.py`.

Para desligar o laboratório: `parar()` num caderno, ou `docker compose down` na pasta do curso. Para apagar também o banco: `docker compose down -v`.

Guia em PDF: [Guia_de_Estudos.pdf](Guia_de_Estudos.pdf).

## Estrutura

- `docker-compose.yml` e `docker/`: Airflow 3.4 (apiserver, scheduler, dag-processor, triggerer), Postgres 16 (metadados e o banco `dw`) e a API do Mercado Aurora.
- `comum/af.py`: atalhos dos cadernos (`subir`, `api`, `disparar`, `airflow`, `bash`, `dados`) e o conferidor.
- `comum/af_interno/`: código que roda dentro do contêiner (API de dados e inspeção dos DAGs).
- `ferramentas/missoes/capNN.py`: fonte dos cadernos. `gerar_cadernos.py` gera `praticar/` e `resolvidos/`. `testar_cadernos.py` roda o gabarito.

## Direitos

Os livros ficam só como referência: nenhum trecho deles está no repositório. Explicações, exercícios, dados, API de exemplo, conferidor e código deste curso são autorais, sob licença MIT.
