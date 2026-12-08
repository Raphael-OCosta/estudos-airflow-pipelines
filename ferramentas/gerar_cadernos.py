"""Gera a trilha prática de Airflow a partir de ferramentas/missoes/capNN.py.

  praticar/capNN_*.ipynb   -> explicação curta + célula %%writefile vazia: você escreve o DAG
  resolvidos/capNN_*.ipynb -> a mesma trilha com o código pronto (escreve em dags_gabarito/ e testes_gabarito/)
  comum/esperado.json      -> o que o conferidor usa (o resultado do gabarito é gravado por testar_cadernos.py --gravar)

Tipos de passo em PASSOS:
  ("texto", markdown)                               -> explicação
  ("pronto", markdown, codigo)                      -> código de apoio já preenchido nos dois
  ("tarefa", markdown, codigo)                      -> exercício em Python no próprio caderno (sem conferidor)
  ("dag", markdown, arquivo, codigo[, opcoes])      -> exercício de DAG; opcoes: data, conf, dag, checagem,
                                                       rodar (padrão True), agenda (comparar agenda, padrão True),
                                                       inicio (esqueleto que já vem na célula de praticar)
  ("arquivo", markdown, caminho, codigo)            -> módulo de apoio dentro da pasta de DAGs (hooks, operadores)
  ("teste", markdown, arquivo, codigo)              -> arquivo de pytest, conferido com conferir_testes

Uso (na raiz):  .venv\\Scripts\\python.exe ferramentas\\gerar_cadernos.py   (nunca sobrescreve praticar/)
"""
import hashlib
import importlib.util
import json
import re
import unicodedata
from pathlib import Path

RAIZ = Path(__file__).resolve().parent.parent
ESPERADO = RAIZ / "comum" / "esperado.json"

PREPARACAO = '''import sys
sys.path.insert(0, "../comum")                 # af.py: ponte com o Airflow no Docker e o conferidor
import pandas as pd
from af import (subir, parar, situacao, airflow, bash, api, esperar_dag, esperar_run, disparar,
                inspecionar, conferir, rodar_pytest, conferir_testes, dados, pasta_dags, usar_gabarito)
usar_gabarito({gabarito})                      # praticar: dags/ e testes/ | resolvidos: dags_gabarito/ e testes_gabarito/
subir()'''


def slug(t):
    t = unicodedata.normalize("NFKD", t).encode("ascii", "ignore").decode()
    return re.sub(r"[^a-z0-9]+", "_", t.lower()).strip("_")[:45].strip("_")


def md(s):
    return {"cell_type": "markdown", "metadata": {}, "source": s}


def code(s=""):
    return {"cell_type": "code", "metadata": {}, "execution_count": None, "outputs": [], "source": s}


def caderno(cells):
    for i, c in enumerate(cells):
        c["id"] = f"c{i:03d}"
    return {"cells": cells, "nbformat": 4, "nbformat_minor": 5,
            "metadata": {"kernelspec": {"name": "python3", "display_name": "Python 3 (.venv)", "language": "python"},
                         "language_info": {"name": "python"}}}


def carregar(arq):
    spec = importlib.util.spec_from_file_location(arq.stem, arq)
    m = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(m)
    return m


antigo = json.loads(ESPERADO.read_text(encoding="utf-8")) if ESPERADO.exists() else {}
esperado, total = {}, 0
for arq in sorted((RAIZ / "ferramentas" / "missoes").glob("cap*.py")):
    s = carregar(arq)
    n = int(re.search(r"\d+", arq.stem).group())
    nome = f"cap{n:02d}_{slug(s.TITULO)}.ipynb"
    leitura = "\n".join(f"- [{sec}]({url})" if url else f"- {sec}" for sec, url in s.LEITURA)
    for pasta in ("praticar", "resolvidos"):
        pratica = pasta == "praticar"
        dags, testes = ("dags", "testes") if pratica else ("dags_gabarito", "testes_gabarito")
        cab = (f"# Capítulo {n} — {s.TITULO}\n\n## Missão\n{s.MISSAO}\n\n"
               f"**No fim deste caderno você saberá:** {s.ENTREGA}\n\n**Para consultar (opcional):**\n{leitura}\n\n"
               + ("**Como usar:** nos exercícios de DAG, escreva o código embaixo da linha `%%writefile` (ela grava o "
                  "arquivo na pasta `dags/`, que o Airflow lê) e rode com `Shift+Enter`. Depois rode a célula "
                  "`conferir(\"n.k\")`: ela lê o arquivo no Airflow, roda o DAG e compara com o gabarito. "
                  f"Travou por mais de 10 minutos? O gabarito está em `../resolvidos/{nome}`." if pratica else
                  "**Gabarito:** a mesma trilha com o código pronto, gravado em `dags_gabarito/` para não apagar o "
                  "seu trabalho. Tente primeiro em `praticar/`."))
        cells = [md(cab), md("## Preparação\nConecta ao Airflow (sobe o Docker se precisar). Rode antes de tudo."),
                 code(PREPARACAO.format(gabarito=not pratica))]
        k = 0
        for passo in s.PASSOS:
            tipo = passo[0]
            if tipo == "texto":
                cells.append(md(passo[1]))
            elif tipo == "pronto":
                cells += [md(passo[1]), code(passo[2].replace("{DAGS}", dags).replace("{TESTES}", testes))]
            elif tipo == "tarefa":
                k += 1
                cells += [md(f"### {n}.{k} " + passo[1]), code("" if pratica else passo[2])]
            elif tipo == "arquivo":
                k += 1
                cells += [md(f"### {n}.{k} " + passo[1]),
                          code(f"%%writefile ../{dags}/{passo[2]}\n" + ("" if pratica else passo[3].strip() + "\n"))]
            elif tipo == "dag":
                k += 1
                ident = f"{n}.{k}"
                op = passo[4] if len(passo) > 4 else {}
                corpo = op.get("inicio", "") if pratica else passo[3].strip() + "\n"
                e = {"arquivo": passo[2], **{c: op[c] for c in ("data", "conf", "dag", "checagem", "rodar", "agenda")
                                             if c in op}}
                e["hash"] = hashlib.sha1(json.dumps([passo[3], e], sort_keys=True).encode()).hexdigest()[:12]
                if antigo.get(ident, {}).get("hash") == e["hash"] and "resultado" in antigo[ident]:
                    e["resultado"] = antigo[ident]["resultado"]
                esperado[ident] = e
                cells += [md(f"### {ident} " + passo[1]), code(f"%%writefile ../{dags}/{passo[2]}\n" + corpo),
                          code(f'conferir("{ident}")')]
            elif tipo == "teste":
                k += 1
                ident = f"{n}.{k}"
                e = {"arquivo": passo[2], "hash": hashlib.sha1(passo[3].encode()).hexdigest()[:12]}
                if antigo.get(ident, {}).get("hash") == e["hash"] and "resultado" in antigo[ident]:
                    e["resultado"] = antigo[ident]["resultado"]
                esperado[ident] = e
                cells += [md(f"### {ident} " + passo[1]),
                          code(f"%%writefile ../{testes}/{passo[2]}\n" + ("" if pratica else passo[3].strip() + "\n")),
                          code(f'conferir_testes("{ident}")')]
        cells.append(md("## Fechamento\n\n- O que eu aprendi hoje:\n- Um trecho de DAG que quero guardar:\n"
                        "- O que ainda não ficou claro:\n"))
        destino = RAIZ / pasta / nome
        destino.parent.mkdir(exist_ok=True)
        if pratica and destino.exists():
            print("já existe, mantido:", destino.relative_to(RAIZ))
            continue
        destino.write_text(json.dumps(caderno(cells), ensure_ascii=False, indent=1), encoding="utf-8")
    total += k
    print(f"cap {n:02d}: {k} passos -> {nome}")
ESPERADO.write_text(json.dumps(esperado, ensure_ascii=False, indent=1), encoding="utf-8")
sem = [i for i, e in esperado.items() if "resultado" not in e]
print("Total de passos:", total, "| conferidos automaticamente:", len(esperado),
      "| sem gabarito gravado:", len(sem))
