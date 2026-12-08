from aurora import operadores
from aurora.operadores import AvaliacoesParaCsvOperator

FALSAS = [{"dia": "2026-01-04", "usuario": "u01", "produto_id": 3, "nota": 5},
          {"dia": "2026-01-04", "usuario": "u02", "produto_id": 7, "nota": 2}]


def test_grava_csv(tmp_path, monkeypatch):
    monkeypatch.setattr(operadores.AuroraHook, "avaliacoes", lambda self, inicio, fim: iter(FALSAS))
    destino = tmp_path / "sub" / "avaliacoes.csv"
    op = AvaliacoesParaCsvOperator(task_id="t", inicio="2026-01-04", fim="2026-01-05", caminho=str(destino))
    assert op.execute(context={}) == 2
    linhas = destino.read_text(encoding="utf-8").splitlines()
    assert linhas[0] == "dia,usuario,produto_id,nota"
    assert len(linhas) == 3


def test_campos_de_template():
    assert set(AvaliacoesParaCsvOperator.template_fields) == {"inicio", "fim", "caminho"}
