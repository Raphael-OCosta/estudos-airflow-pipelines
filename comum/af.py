"""Ponte entre os cadernos (Windows) e o Airflow que roda no Docker, mais o conferidor das respostas.

Nos cadernos você escreve um DAG com %%writefile, e conferir("n.k") pede ao contêiner do Airflow para:
  1. ler o arquivo (erros de importação aparecem aqui, como na interface);
  2. comparar a estrutura com a do gabarito: tarefas, dependências e agenda;
  3. rodar o DAG com dag.test() e comparar o estado de cada tarefa (e, se houver, uma checagem dos dados).

Funções:
  subir() / parar() / situacao()       -> controla o ambiente (docker compose)
  airflow("dags", "list")             -> roda a linha de comando do Airflow no contêiner
  inspecionar("arquivo.py", rodar=True, data="2026-01-05")  -> o que o conferidor vê, sem comparar
  conferir("n.k")                     -> confere o exercício n.k
  rodar_pytest("test_x.py")           -> roda pytest no contêiner;  conferir_testes("n.k")
  api("GET", "/dags")                 -> chama a API REST v2 do Airflow (http://localhost:8080/api/v2)
  dados("saida/x.csv")                -> caminho, no Windows, de um arquivo da pasta dados/
"""
from __future__ import annotations

import base64
import json
import os
import subprocess
import time
from datetime import datetime
from pathlib import Path

RAIZ = Path(__file__).resolve().parent.parent
ESPERADO = RAIZ / "comum" / "esperado.json"
URL = "http://localhost:8080"
SERVICO = "airflow-scheduler"
_modo = {"dags": "dags", "testes": "testes"}
GRAVAR = os.environ.get("AF_GRAVAR") == "1"      # só para quem mantém o curso: grava o resultado do gabarito
for _p in ("dags/aurora", "dags_gabarito/aurora", "testes", "testes_gabarito", "dados"):
    (RAIZ / _p).mkdir(parents=True, exist_ok=True)   # o %%writefile não cria pastas


def usar_gabarito(sim: bool = True) -> None:
    """Os cadernos de resolvidos/ escrevem em dags_gabarito/ e testes_gabarito/, para não apagar o seu trabalho."""
    _modo.update({"dags": "dags_gabarito", "testes": "testes_gabarito"} if sim else {"dags": "dags", "testes": "testes"})


def pasta_dags() -> Path:
    return RAIZ / _modo["dags"]


def dados(relativo: str = "") -> Path:
    return RAIZ / "dados" / relativo


# ------------------------------------------------------------------ ambiente
def _compose(*args: str, timeout: int = 900) -> subprocess.CompletedProcess:
    return subprocess.run(["docker", "compose", *args], cwd=RAIZ, capture_output=True, text=True,
                          encoding="utf-8", errors="replace", timeout=timeout)


def _no_ar(caminho: str, porta: int = 8080) -> bool:
    import urllib.request
    try:
        with urllib.request.urlopen(f"http://localhost:{porta}{caminho}", timeout=3) as r:
            return r.status == 200
    except Exception:
        return False


def subir(esperar: int = 300) -> None:
    """Sobe (ou confere) o ambiente. A primeira vez constrói a imagem e demora alguns minutos."""
    if _no_ar("/api/v2/monitor/health") and _no_ar("/saude", 5000):
        print("Ambiente no ar: http://localhost:8080")
        return
    r = _compose("up", "-d", "--build")
    if r.returncode != 0:
        raise RuntimeError("docker compose up falhou. O Docker Desktop está aberto?\n" + r.stderr[-1500:])
    inicio = time.time()
    while time.time() - inicio < esperar:
        if _no_ar("/api/v2/monitor/health") and _no_ar("/saude", 5000):
            print(f"Ambiente no ar em {time.time() - inicio:.0f} s: http://localhost:8080")
            return
        time.sleep(3)
    raise RuntimeError("O Airflow não respondeu a tempo. Veja: docker compose logs airflow-apiserver")


def parar() -> None:
    """Para os contêineres sem apagar nada (o banco e os logs ficam)."""
    print(_compose("stop").stderr[-500:])


def situacao() -> None:
    print(_compose("ps", "--format", "table {{.Service}}\t{{.Status}}").stdout)


def _exec(*cmd: str, timeout: int = 600, ambiente: dict | None = None) -> subprocess.CompletedProcess:
    extra = [x for k, v in (ambiente or {}).items() for x in ("-e", f"{k}={v}")]
    return _compose("exec", "-T", *extra, SERVICO, *cmd, timeout=timeout)


def airflow(*args: str, mostrar: bool = True) -> str:
    """Linha de comando do Airflow dentro do contêiner. Ex.: airflow("dags", "list")."""
    r = _exec("airflow", *args)
    saida = (r.stdout + ("\n" + r.stderr if r.returncode else "")).strip()
    if mostrar:
        print(saida[-6000:])
    return saida


def bash(comando: str, mostrar: bool = True) -> str:
    r = _exec("bash", "-c", comando)
    saida = (r.stdout + r.stderr).strip()
    if mostrar:
        print(saida[-6000:])
    return saida


# ------------------------------------------------------------------ API REST
_token = {"valor": None}


def api(metodo: str, caminho: str, **corpo):
    """Chama a API REST v2. O modo de estudo dispensa senha; o token JWT vem de /auth/token."""
    import requests
    if _token["valor"] is None:
        r = requests.get(f"{URL}/auth/token", timeout=10)
        if r.status_code >= 400:
            r = requests.post(f"{URL}/auth/token", json={}, timeout=10)
        _token["valor"] = r.json()["access_token"]
    r = requests.request(metodo, f"{URL}/api/v2{caminho}", json=corpo if corpo else None, timeout=30,
                         headers={"Authorization": f"Bearer {_token['valor']}"})
    if r.status_code >= 400:
        raise RuntimeError(f"{metodo} {caminho} -> {r.status_code}: {r.text[:500]}")
    return r.json() if r.text else None


def esperar_dag(dag_id: str, timeout: int = 180) -> dict:
    """Espera o DAG Processor ler o arquivo novo (ele relê a pasta a cada 15 s neste ambiente)."""
    inicio = time.time()
    while time.time() - inicio < timeout:
        try:
            return api("GET", f"/dags/{dag_id}")
        except RuntimeError as e:
            if "404" not in str(e):
                raise
        time.sleep(3)
    erros = api("GET", "/importErrors").get("import_errors", [])
    raise TimeoutError(f"O DAG {dag_id} não apareceu em {timeout} s. Erros de importação: "
                       + "; ".join(e["filename"] for e in erros))


def esperar_run(dag_id: str, run_id: str, timeout: int = 300) -> str:
    """Espera uma execução terminar e devolve o estado final (success ou failed)."""
    inicio = time.time()
    while time.time() - inicio < timeout:
        estado = api("GET", f"/dags/{dag_id}/dagRuns/{run_id}")["state"]
        if estado in ("success", "failed"):
            return estado
        time.sleep(3)
    raise TimeoutError(f"A execução {run_id} de {dag_id} não terminou em {timeout} s")


def disparar(dag_id: str, conf: dict | None = None, logical_date: str | None = None) -> str:
    """Atalho: despausa o DAG, dispara uma execução e devolve o run_id."""
    esperar_dag(dag_id)
    api("PATCH", f"/dags/{dag_id}", is_paused=False)
    try:
        run = api("POST", f"/dags/{dag_id}/dagRuns", logical_date=logical_date, conf=conf or {})
    except RuntimeError as erro:
        if "409" not in str(erro) or not logical_date:
            raise
        # já existe uma execução nessa data (de uma tentativa anterior): apaga e dispara de novo
        alvo = datetime.fromisoformat(logical_date)
        for r in api("GET", f"/dags/{dag_id}/dagRuns?limit=100")["dag_runs"]:
            if r.get("logical_date") and datetime.fromisoformat(r["logical_date"]) == alvo:
                api("DELETE", f"/dags/{dag_id}/dagRuns/{r['dag_run_id']}")
        run = api("POST", f"/dags/{dag_id}/dagRuns", logical_date=logical_date, conf=conf or {})
    return run["dag_run_id"]


# ------------------------------------------------------------------ inspecionar e conferir
def inspecionar(arquivo: str, rodar: bool = False, data: str | None = None, conf: dict | None = None,
                dag: str | None = None, checagem: str | None = None, mostrar: bool = True) -> dict:
    """Pede ao contêiner para ler (e, com rodar=True, executar) um arquivo da sua pasta de DAGs."""
    pasta = _modo["dags"]
    if not (RAIZ / pasta / arquivo).exists():
        raise FileNotFoundError(f"{pasta}/{arquivo} não existe. Rode antes a célula com %%writefile.")
    cmd = ["python", "/opt/airflow/af_interno/conferir_dag.py", f"/opt/airflow/{pasta}/{arquivo}",
           "--raiz", f"/opt/airflow/{pasta}"]
    if rodar:
        cmd.append("--rodar")
    if data:
        cmd += ["--data", data]
    if conf:
        cmd += ["--conf", json.dumps(conf)]
    if dag:
        cmd += ["--dag", dag]
    if checagem:
        cmd += ["--checagem", base64.b64encode(checagem.encode()).decode()]
    r = _exec(*cmd, ambiente={"AIRFLOW__LOGGING__LOGGING_LEVEL": "WARNING"})
    linhas = (r.stdout + r.stderr).splitlines()
    marcador = [l for l in linhas if l.startswith("@@RESULTADO@@ ")]
    if not marcador:
        raise RuntimeError("O conferidor não respondeu. O ambiente está no ar? Rode subir().\n"
                           + "\n".join(linhas[-20:]))
    res = json.loads(marcador[-1][len("@@RESULTADO@@ "):])
    res["log"] = [l for l in linhas if not l.startswith("@@RESULTADO@@")][-40:]
    if mostrar:
        _mostrar(res)
    return res


def _mostrar(res: dict) -> None:
    for arq, erro in res["erros"].items():
        print(f"Erro de importação em {arq}:\n{erro.strip()[-1200:]}")
    for dag_id, d in res["dags"].items():
        print(f"DAG {dag_id} | agenda {d['agenda']} | {len(d['tarefas'])} tarefa(s)")
        if "estados" in d:
            print("   execução:", d.get("estado_run"), "|",
                  ", ".join(f"{t}={s}" for t, s in d["estados"].items()))
    if res.get("erro_execucao"):
        print("Erro ao executar:\n" + res["erro_execucao"].strip()[-1500:])
    if "checagem" in res:
        print("   checagem:", res["checagem"])


def _esperado() -> dict:
    return json.loads(ESPERADO.read_text(encoding="utf-8"))


def conferir(ident: str) -> None:
    """Confere o exercício: estrutura, execução e dados contra o resultado do gabarito."""
    tudo = _esperado()
    e = tudo[ident]
    res = inspecionar(e["arquivo"], rodar=e.get("rodar", True), data=e.get("data"), conf=e.get("conf"),
                      dag=e.get("dag"), checagem=e.get("checagem"), mostrar=False)
    if GRAVAR:
        if res["erros"] or res.get("erro_execucao") or not res["dags"]:
            _mostrar(res)
            print("\n".join(res["log"][-15:]))
            raise RuntimeError(f"[{ident}] o gabarito falhou; nada gravado")
        e["resultado"] = {k: res[k] for k in ("dags", "checagem") if k in res}
        ESPERADO.write_text(json.dumps(tudo, ensure_ascii=False, indent=1), encoding="utf-8")
        _mostrar(res)
        print(f"[{ident}] Certo! (resultado do gabarito gravado)")
        return
    veredito = _comparar(ident, e, res)
    if "estados diferentes" in veredito or "erro ao executar" in veredito:
        # uma tarefa pode falhar por motivo passageiro (contêiner ocupado); tenta mais uma vez antes de reprovar
        res = inspecionar(e["arquivo"], rodar=e.get("rodar", True), data=e.get("data"), conf=e.get("conf"),
                          dag=e.get("dag"), checagem=e.get("checagem"), mostrar=False)
        veredito = _comparar(ident, e, res)
    _mostrar(res)
    print(veredito)


def _comparar(ident: str, e: dict, res: dict) -> str:
    if res["erros"]:
        return f"[{ident}] Ainda não: o arquivo tem erro de importação (veja acima)."
    if res.get("erro_execucao"):
        return f"[{ident}] Ainda não: deu erro ao executar (veja acima)."
    ref = e.get("resultado")
    if not ref:
        return f"[{ident}] Sem gabarito gravado para comparar."
    faltam = sorted(set(ref["dags"]) - set(res["dags"]))
    if faltam:
        return f"[{ident}] Ainda não: não achei o(s) DAG(s) {faltam}. Confira o dag_id. Achei: {sorted(res['dags'])}"
    for dag_id, r in ref["dags"].items():
        m = res["dags"][dag_id]
        if m["tarefas"] != r["tarefas"]:
            fal = sorted(set(r["tarefas"]) - set(m["tarefas"]))
            sob = sorted(set(m["tarefas"]) - set(r["tarefas"]))
            return f"[{ident}] Ainda não ({dag_id}): tarefas que faltam {fal or '-'} | tarefas a mais {sob or '-'}"
        if m["arestas"] != r["arestas"]:
            fal = [f"{a} >> {b}" for a, b in r["arestas"] if [a, b] not in m["arestas"]]
            sob = [f"{a} >> {b}" for a, b in m["arestas"] if [a, b] not in r["arestas"]]
            return f"[{ident}] Ainda não ({dag_id}): dependências que faltam {fal or '-'} | a mais {sob or '-'}"
        if e.get("agenda", True) and m["agenda"] != r["agenda"]:
            return f"[{ident}] Ainda não ({dag_id}): a agenda deveria ser '{r['agenda']}', veio '{m['agenda']}'"
        if "estados" in r:
            if m.get("estados") != r["estados"]:
                dif = [f"{t}: esperado {s}, veio {m.get('estados', {}).get(t)}" for t, s in r["estados"].items()
                       if m.get("estados", {}).get(t) != s]
                return f"[{ident}] Ainda não ({dag_id}): estados diferentes -> " + "; ".join(dif[:6])
    if "checagem" in ref and res.get("checagem") != ref["checagem"]:
        return (f"[{ident}] Ainda não: o DAG rodou, mas os dados não batem. Esperado {ref['checagem']!r}, "
                f"veio {res.get('checagem')!r}")
    return f"[{ident}] Certo!"


# ------------------------------------------------------------------ testes (capítulo 9)
def rodar_pytest(arquivo: str, mostrar: bool = True) -> dict:
    pasta, dags = _modo["testes"], _modo["dags"]
    r = _exec("python", "-m", "pytest", "-q", "-p", "no:cacheprovider", f"/opt/airflow/{pasta}/{arquivo}",
              ambiente={"PYTHONPATH": f"/opt/airflow/{dags}:/opt/airflow/af_interno",
                        "AIRFLOW__CORE__DAGS_FOLDER": f"/opt/airflow/{dags}"})
    saida = (r.stdout + r.stderr).strip()
    import re
    contagem = {k: int(n) for n, k in re.findall(r"(\d+) (passed|failed|error|errors)", saida.splitlines()[-1] if saida else "")}
    if mostrar:
        print(saida[-3000:])
    return {"passed": contagem.get("passed", 0), "failed": contagem.get("failed", 0) +
            contagem.get("error", 0) + contagem.get("errors", 0)}


def conferir_testes(ident: str) -> None:
    tudo = _esperado()
    e = tudo[ident]
    r = rodar_pytest(e["arquivo"])
    if GRAVAR:
        if r["failed"] or not r["passed"]:
            raise RuntimeError(f"[{ident}] os testes do gabarito falharam")
        e["resultado"] = r
        ESPERADO.write_text(json.dumps(tudo, ensure_ascii=False, indent=1), encoding="utf-8")
        print(f"[{ident}] Certo! (gabarito gravado: {r['passed']} testes)")
        return
    ref = e.get("resultado", {"passed": 1})
    if r["failed"]:
        print(f"[{ident}] Ainda não: {r['failed']} teste(s) falharam.")
    elif r["passed"] < ref["passed"]:
        print(f"[{ident}] Ainda não: passaram {r['passed']} teste(s), o exercício pede pelo menos {ref['passed']}.")
    else:
        print(f"[{ident}] Certo! {r['passed']} teste(s) passaram.")
