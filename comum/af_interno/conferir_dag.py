"""Roda DENTRO do contêiner do Airflow. Lê um arquivo de DAG, descreve a estrutura e, se pedido, executa com dag.test().

Uso: python /opt/airflow/af_interno/conferir_dag.py ARQUIVO [--raiz PASTA] [--rodar] [--dag ID] [--data AAAA-MM-DD]
                                                         [--conf JSON] [--checagem CODIGO_BASE64]
A última linha da saída é  @@RESULTADO@@ {json}  (o resto é o log do Airflow).
"""
import argparse
import base64
import json
import sys
import traceback
from collections import Counter


def _condicao(c):
    """Descreve a condição de assets de forma estável: a, (a & b), (a | b)."""
    nome = type(c).__name__
    if nome.endswith(("AssetAll", "AssetAny")):
        partes = sorted(_condicao(o) for o in c.objects)
        return "(" + (" & " if nome.endswith("AssetAll") else " | ").join(partes) + ")"
    return getattr(c, "name", None) or getattr(c, "uri", None) or repr(c)


def agenda(tt):
    nome = type(tt).__name__
    partes = []
    for a in ("expression", "_expression"):
        if getattr(tt, a, None):
            partes.append(str(getattr(tt, a)))
            break
    for a in ("_delta", "delta"):
        if getattr(tt, a, None) is not None:
            partes.append(str(getattr(tt, a)))
            break
    if getattr(tt, "timetable", None) is not None:          # AssetOrTimeSchedule
        partes.append(agenda(tt.timetable))
    if getattr(tt, "asset_condition", None) is not None and not type(tt.asset_condition).__name__.startswith("_Null"):
        partes.append(_condicao(tt.asset_condition))
    return f"{nome}: {' + '.join(partes)}" if partes else nome


def estrutura(dag):
    tarefas = sorted(dag.task_dict)
    arestas = sorted([u, d] for u in tarefas for d in sorted(dag.task_dict[u].downstream_task_ids))
    return {"tarefas": tarefas, "arestas": arestas, "agenda": agenda(dag.timetable)}


def estados(dag_id, run_id):
    from sqlalchemy import select
    from airflow.models.taskinstance import TaskInstance as TI
    from airflow.utils.session import create_session
    with create_session() as s:
        tis = s.scalars(select(TI).where(TI.dag_id == dag_id, TI.run_id == run_id)).all()
        por_tarefa = {}
        for ti in tis:
            por_tarefa.setdefault(ti.task_id, []).append(str(ti.state.value if hasattr(ti.state, "value") else ti.state))
    saida = {}
    for tarefa, lista in sorted(por_tarefa.items()):
        if len(lista) == 1:
            saida[tarefa] = lista[0]
        else:  # tarefa mapeada (expand): resume como "success x3"
            saida[tarefa] = ", ".join(f"{st} x{n}" for st, n in sorted(Counter(lista).items()))
    return saida


def main():
    p = argparse.ArgumentParser()
    p.add_argument("arquivo")
    p.add_argument("--raiz", default=None)
    p.add_argument("--rodar", action="store_true")
    p.add_argument("--dag", default=None)
    p.add_argument("--data", default=None)
    p.add_argument("--conf", default=None)
    p.add_argument("--checagem", default=None)
    a = p.parse_args()
    if a.raiz:
        sys.path.insert(0, a.raiz)
    res = {"erros": {}, "dags": {}}
    try:
        from pathlib import Path
        from airflow.dag_processing.dagbag import BundleDagBag, sync_bag_to_db
        raiz = Path(a.raiz or Path(a.arquivo).parent)
        pacote = "gabarito" if raiz.name == "dags_gabarito" else "dags-folder"     # os dois "dag bundles" do curso
        bag = BundleDagBag(dag_folder=a.arquivo, bundle_path=raiz, bundle_name=pacote, safe_mode=False)
        res["erros"] = {k.rsplit("/", 1)[-1]: v[-1500:] for k, v in bag.import_errors.items()}
        for dag_id, dag in sorted(bag.dags.items()):
            res["dags"][dag_id] = estrutura(dag)
        if a.rodar and not res["erros"] and bag.dags:
            dag_id = a.dag or sorted(bag.dags)[0]
            if dag_id not in bag.dags:
                res["erro_execucao"] = f"o arquivo não tem o DAG '{dag_id}'"
            else:
                from airflow.sdk import timezone
                sync_bag_to_db(bag, pacote, None)      # dag.test() precisa do DAG serializado no banco
                dag = bag.dags[dag_id]
                kw = {}
                if a.data:
                    kw["logical_date"] = timezone.parse(a.data)
                if a.conf:
                    kw["run_conf"] = json.loads(a.conf)
                dr = dag.test(**kw)
                res["dags"][dag_id]["estado_run"] = str(getattr(dr.state, "value", dr.state))
                res["dags"][dag_id]["estados"] = estados(dag_id, dr.run_id)
        if a.checagem:
            ambiente = {}
            exec(base64.b64decode(a.checagem).decode("utf-8"), ambiente)
            res["checagem"] = ambiente.get("resultado")
    except Exception:
        res["erro_execucao"] = traceback.format_exc()[-2500:]
    print("@@RESULTADO@@ " + json.dumps(res, ensure_ascii=False, default=str), flush=True)


if __name__ == "__main__":
    main()
