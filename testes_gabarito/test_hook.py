from aurora.hooks import AuroraHook


class RespostaFalsa:
    def __init__(self, corpo):
        self.corpo = corpo

    def raise_for_status(self):
        pass

    def json(self):
        return self.corpo


class SessaoFalsa:
    def __init__(self, itens):
        self.itens = itens
        self.chamadas = []

    def get(self, url, params=None, timeout=None):
        self.chamadas.append((url, dict(params or {})))
        if url.endswith("/pedido"):
            return RespostaFalsa({"id": params["id"], "status": "pronto"})
        p, t = params["pagina"], params["tamanho"]
        return RespostaFalsa({"resultado": self.itens[(p - 1) * t: p * t], "total": len(self.itens)})


def test_paginacao(monkeypatch):
    itens = [{"dia": "2026-01-04", "usuario": f"u{i}", "produto_id": i, "nota": 5} for i in range(5)]
    hook, sessao = AuroraHook(tamanho_pagina=2), SessaoFalsa(itens)
    monkeypatch.setattr(hook, "get_conn", lambda: (sessao, "http://falso"))
    assert list(hook.avaliacoes("2026-01-04", "2026-01-05")) == itens
    assert [c[1]["pagina"] for c in sessao.chamadas] == [1, 2, 3]


def test_status_pedido(monkeypatch):
    hook, sessao = AuroraHook(), SessaoFalsa([])
    monkeypatch.setattr(hook, "get_conn", lambda: (sessao, "http://falso"))
    assert hook.status_pedido("p1") == "pronto"
