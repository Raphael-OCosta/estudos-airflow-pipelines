r"""Gera o guia da trilha prática (guia_pdf/guia_trilha.html -> Guia_de_Estudos.pdf) a partir das missões.

Uso (na raiz):  .venv\Scripts\python.exe ferramentas\gerar_guia.py   (precisa do Microsoft Edge)
"""
import html
import importlib.util
import re
import subprocess
import tempfile
import time
from pathlib import Path

RAIZ = Path(__file__).resolve().parent.parent
E = html.escape


def carregar(arq):
    spec = importlib.util.spec_from_file_location(arq.stem, arq)
    m = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(m)
    return m


def inline(t):
    return re.sub(r"`([^`]+)`", r"<code>\1</code>", E(t))


linhas, total = [], 0
for arq in sorted((RAIZ / "ferramentas" / "missoes").glob("cap*.py")):
    m = carregar(arq)
    n = int(re.search(r"\d+", arq.stem).group())
    passos = sum(1 for p in m.PASSOS if p[0] in ("tarefa", "dag", "arquivo", "teste"))
    total += passos
    linhas.append(f"<tr><td>{n}</td><td><b>{E(m.TITULO)}</b><br><span class='p'>{inline(m.ENTREGA)}</span></td>"
                  f"<td>{passos}</td></tr>")

CSS = """
@page{size:A4;margin:16mm 15mm 18mm 15mm}html{-webkit-print-color-adjust:exact;print-color-adjust:exact}
body{font-family:"Segoe UI",Calibri,Arial,sans-serif;color:#1f2933;font-size:11pt;line-height:1.55;margin:0}
.pg{break-after:page}.capa{height:250mm;display:flex;flex-direction:column;justify-content:center;
background:linear-gradient(160deg,#0d3b66,#017a82);color:#fff;border-radius:10px;padding:0 16mm}
.capa .tag{letter-spacing:.2em;text-transform:uppercase;font-size:10pt;opacity:.85}
.capa h1{font-size:30pt;margin:4mm 0 2mm;line-height:1.15}.capa h2{font-weight:400;font-size:15pt;color:#fff;border:0;margin:0 0 10mm}
.capa .lema{font-size:13pt;border-left:4px solid #9fe0e3;padding-left:5mm;max-width:145mm}
h2{color:#0d3b66;font-size:18pt;margin:0 0 4mm;padding-bottom:2mm;border-bottom:2px solid #e6eef6}
h3{color:#0d3b66;font-size:13pt;margin:6mm 0 2mm}code{font-family:Consolas,monospace;font-size:9.3pt;background:#f2f5f8;padding:0 4px;border-radius:3px}
kbd{border:1px solid #c9d2db;border-bottom-width:2px;border-radius:4px;padding:0 5px;font-size:9.5pt}
.passo{display:flex;gap:4mm;margin:0 0 3.5mm;break-inside:avoid}.n{flex:0 0 9mm;height:9mm;border-radius:50%;background:#0d3b66;color:#fff;display:flex;align-items:center;justify-content:center;font-weight:700}
.box{border-radius:7px;padding:3mm 5mm;margin:3mm 0;break-inside:avoid}.dica{background:#e8f5ee;border-left:4px solid #2e7d5b}.aviso{background:#fff5df;border-left:4px solid #a86b00}
table{border-collapse:collapse;width:100%;font-size:9.8pt;margin:2mm 0}th{background:#0d3b66;color:#fff;text-align:left;padding:2mm}
td{padding:1.6mm 2mm;border-bottom:1px solid #e3e8ee;vertical-align:top}tr:nth-child(even) td{background:#f7f9fb}.p{color:#5b6b7a;font-size:9pt}
.linha{display:flex;gap:3mm;margin:2mm 0}.min{flex:0 0 22mm;font-weight:700;color:#017a82}
"""

corpo = f"""
<section class="pg capa"><div class="tag">Guia de estudos · trilha prática</div>
<h1>Apache Airflow 3 na prática</h1><h2>Pipelines de dados do primeiro DAG à produção, com conferidor automático</h2>
<p class="lema">Três livros num roteiro só: <i>Data Pipelines with Apache Airflow</i> (2ª e 1ª edições) e
<i>Practical Guide to Apache Airflow 3</i>. Você escreve cada DAG, o Airflow de verdade roda no Docker, e um
conferidor compara estrutura, execução e dados com o gabarito.</p></section>

<section class="pg"><h2>1. Como o curso funciona</h2>
<div class="passo"><div class="n">1</div><div><b>Missão</b>: cada capítulo abre com um problema do Mercado Aurora e as ideias em 30 segundos.</div></div>
<div class="passo"><div class="n">2</div><div><b>Exercício de DAG</b>: uma célula que começa com <code>%%writefile ../dags/arquivo.py</code>. Escreva o DAG embaixo dessa linha e rode com <kbd>Shift</kbd>+<kbd>Enter</kbd>.</div></div>
<div class="passo"><div class="n">3</div><div><b>Conferidor</b>: <code>conferir("n.k")</code> lê o arquivo dentro do contêiner, roda com <code>dag.test()</code> e compara tarefas, dependências, agenda, estado de cada tarefa e os dados gerados. Responde <i>Certo!</i> ou diz o que falta.</div></div>
<div class="passo"><div class="n">4</div><div><b>Tarefas na plataforma</b>: alguns passos usam a API REST (<code>api(...)</code>, <code>disparar(...)</code>) ou a CLI (<code>airflow(...)</code>) para ver o scheduler trabalhar de verdade, com backfill, assets e versões.</div></div>
<div class="passo"><div class="n">5</div><div><b>Gabarito</b> em <code>resolvidos/</code>, gravando em <code>dags_gabarito/</code>. Travou por mais de 10 minutos? Olhe, entenda e escreva de novo sem copiar.</div></div>
<h3>Ambiente</h3>
<p>Docker Desktop com Airflow 3.4 (apiserver, scheduler, dag-processor e triggerer, LocalExecutor), Postgres 16 (metadados e o armazém <code>dw</code>, porta 5433) e uma API de dados do Mercado Aurora (porta 5000). Interface em <code>http://localhost:8080</code>. Python 3.12 num <code>.venv</code> para os cadernos.</p>
<h3>Primeira vez</h3>
<div class="passo"><div class="n">1</div><div>Abra o Docker Desktop. No VS Code, abra a pasta <code>airflow_pipelines</code>.</div></div>
<div class="passo"><div class="n">2</div><div>Crie o <code>.venv</code> e instale <code>requirements-estudos.txt</code> (README).</div></div>
<div class="passo"><div class="n">3</div><div>Abra <code>praticar/cap01_…ipynb</code>, escolha o kernel <b>.venv</b> e rode a Preparação: ela sobe os contêineres (alguns minutos na primeira vez).</div></div>
<div class="box aviso">O laboratório usa um login simples em que todo usuário é administrador. Serve só para estudo local, nunca para produção.</div>
</section>

<section class="pg"><h2>2. De onde vem cada assunto</h2>
<table><tr><th>Capítulo</th><th>Data Pipelines 2ª ed.</th><th>Outras fontes</th></tr>
<tr><td>1. Primeiro contato</td><td>1, 2</td><td>Practical Guide 1 e 2 (arquitetura do Airflow 3)</td></tr>
<tr><td>2. Anatomia de um DAG</td><td>2</td><td>Practical Guide 3 (Task SDK)</td></tr>
<tr><td>3. Agendamento por tempo</td><td>3</td><td>1ª ed. 3</td></tr>
<tr><td>4. Templates</td><td>5</td><td>1ª ed. 4</td></tr>
<tr><td>5. Dependências</td><td>6</td><td>1ª ed. 5</td></tr>
<tr><td>6. Assets e gatilhos</td><td>4, 7</td><td>Practical Guide 4 e 7 (assets, inferência sob demanda)</td></tr>
<tr><td>7. Sistemas externos</td><td>8</td><td>1ª ed. 7</td></tr>
<tr><td>8. Componentes próprios</td><td>9</td><td>1ª ed. 8</td></tr>
<tr><td>9. Testes</td><td>10</td><td>1ª ed. 9</td></tr>
<tr><td>10. Boas práticas</td><td>12</td><td>Practical Guide 3 (versões de DAG)</td></tr>
<tr><td>11. Produção e migração</td><td>11, 15, 16, 17</td><td>1ª ed. 15 a 18 (nuvem); Practical Guide 5, 6 e 8</td></tr>
<tr><td>12. Projeto final</td><td>13, 14</td><td>todas</td></tr>
</table>
<div class="box dica">Os exemplos dos livros que usam o Airflow 2 foram reescritos para o Airflow 3: <code>airflow.sdk</code>, <code>schedule=</code>, <code>logical_date</code>, assets e API <code>/api/v2</code>.</div>
</section>

<section class="pg"><h2>3. Mapa do curso ({total} passos)</h2>
<table><tr><th>Cap.</th><th>Missão e entrega</th><th>Passos</th></tr>{''.join(linhas)}</table>
<h3>Rotina de 60 minutos</h3>
<div class="linha"><div class="min">0–5 min</div><div>Rode a Preparação (o Docker sobe em segundos se já estiver criado) e releia o fechamento do dia anterior.</div></div>
<div class="linha"><div class="min">5–45 min</div><div>Resolva os exercícios em ordem até o conferidor dizer <i>Certo!</i>.</div></div>
<div class="linha"><div class="min">45–55 min</div><div>Abra o DAG na interface (Grid, Graph, Logs) e veja o que aconteceu em cada tarefa.</div></div>
<div class="linha"><div class="min">55–60 min</div><div>Preencha o Fechamento do caderno e faça commit + Sync no VS Code.</div></div>
<div class="box dica">Fontes: <i>Data Pipelines with Apache Airflow</i> (2ª e 1ª ed., Manning) e <i>Practical Guide to Apache Airflow 3</i> (Manning), só como referência. Explicações, exercícios, dados, API de exemplo e conferidor deste curso são autorais.</div>
</section>
"""

saida = RAIZ / "guia_pdf" / "guia_trilha.html"
saida.parent.mkdir(exist_ok=True)
saida.write_text('<!doctype html><html lang="pt-BR"><head><meta charset="utf-8"><title>Guia Airflow 3 na prática</title>'
                 f"<style>{CSS}</style></head><body>{corpo}</body></html>", encoding="utf-8")
pdf = RAIZ / "Guia_de_Estudos.pdf"
edge = r"C:\Program Files (x86)\Microsoft\Edge\Application\msedge.exe"
perfil = tempfile.mkdtemp(prefix="edge_guia_")      # perfil separado: funciona mesmo com o Edge aberto
subprocess.run([edge, "--headless=new", "--disable-gpu", f"--user-data-dir={perfil}", "--no-pdf-header-footer",
                f"--print-to-pdf={pdf}", saida.as_uri()], check=True, capture_output=True, timeout=120)
for _ in range(60):                                  # o Edge às vezes termina de gravar depois de sair
    if pdf.exists():
        break
    time.sleep(0.5)
print("Guia gerado:", pdf, pdf.exists())
