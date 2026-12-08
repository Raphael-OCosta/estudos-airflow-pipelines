r"""Roda os cadernos de resolvidos/ (gabarito) no Airflow do Docker e mostra o primeiro erro de cada um.
Também falha se algum conferidor do gabarito disser "Ainda não".

Uso (na raiz):
  .venv\Scripts\python.exe ferramentas\testar_cadernos.py            -> todos os capítulos
  .venv\Scripts\python.exe ferramentas\testar_cadernos.py 3 6        -> só os capítulos 3 e 6
  .venv\Scripts\python.exe ferramentas\testar_cadernos.py --gravar 3 -> grava o resultado do gabarito em esperado.json
"""
import os
import sys
import time
from pathlib import Path

import nbformat
from nbclient import NotebookClient
from nbclient.exceptions import CellExecutionError

RAIZ = Path(__file__).resolve().parent.parent
args = sys.argv[1:]
if "--gravar" in args:
    os.environ["AF_GRAVAR"] = "1"
    args.remove("--gravar")
caps = {int(a) for a in args}
erros = 0
for nb_path in sorted((RAIZ / "resolvidos").glob("cap*.ipynb")):
    if caps and int(nb_path.name[3:5]) not in caps:
        continue
    nb = nbformat.read(nb_path, as_version=4)
    t = time.time()
    try:
        NotebookClient(nb, timeout=900, kernel_name="python3",
                       resources={"metadata": {"path": str(nb_path.parent)}}).execute()
        textos = [o.get("text", "") for c in nb.cells if c.cell_type == "code" for o in c.get("outputs", [])]
        ruins = [l.strip() for t_ in textos for l in t_.splitlines() if "Ainda não" in l or "Sem gabarito" in l]
        certos = sum(t_.count("Certo!") for t_ in textos)
        if ruins:
            erros += 1
            print("ERRO", nb_path.name, "->", " | ".join(ruins)[:600])
        else:
            print("ok  ", nb_path.name, f"({certos} conferidos, {time.time() - t:.0f} s)")
    except CellExecutionError as e:
        erros += 1
        linhas = [l for l in str(e).splitlines() if l.strip()]
        print("ERRO", nb_path.name, "->", " | ".join(linhas[-4:])[:800])
print("Cadernos com erro:", erros)
sys.exit(1 if erros else 0)
