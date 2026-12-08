"""API simulada do Mercado Aurora (só biblioteca padrão). Roda no contêiner api-aurora, porta 5000.

Os dados são determinísticos: o mesmo dia sempre gera os mesmos eventos, então o conferidor consegue comparar
o resultado do seu DAG com o do gabarito.

  GET /saude                                   -> {"ok": true}
  GET /produtos                                -> catálogo (12 produtos)
  GET /eventos?inicio=AAAA-MM-DD&fim=AAAA-MM-DD -> eventos dos dias em [inicio, fim)
  GET /avaliacoes?inicio=..&fim=..&pagina=1&tamanho=50 -> avaliações paginadas {"resultado": [...], "total": n}
  GET /instavel?chave=x                        -> falha (503) em 2 de cada 3 chamadas da mesma chave (a 3ª funciona)
  GET /pedido?id=x                             -> {"status": "processando"} nas 2 primeiras consultas, depois "pronto"
  POST /pontuar  {"cliente": "u07"}            -> {"cliente": "u07", "risco": 0.42} (o "modelo" de inferência)
"""
import json
import random
from collections import defaultdict
from datetime import date, datetime, timedelta
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import parse_qs, urlparse

PRODUTOS = [
    {"id": 1, "nome": "Café torrado 500 g", "categoria": "mercearia", "preco": 24.90},
    {"id": 2, "nome": "Arroz integral 1 kg", "categoria": "mercearia", "preco": 9.50},
    {"id": 3, "nome": "Azeite extravirgem", "categoria": "mercearia", "preco": 39.90},
    {"id": 4, "nome": "Banana prata (kg)", "categoria": "hortifruti", "preco": 6.80},
    {"id": 5, "nome": "Tomate italiano (kg)", "categoria": "hortifruti", "preco": 8.90},
    {"id": 6, "nome": "Alface crespa", "categoria": "hortifruti", "preco": 3.50},
    {"id": 7, "nome": "Leite integral 1 L", "categoria": "laticinios", "preco": 5.20},
    {"id": 8, "nome": "Queijo minas 500 g", "categoria": "laticinios", "preco": 27.00},
    {"id": 9, "nome": "Iogurte natural", "categoria": "laticinios", "preco": 4.30},
    {"id": 10, "nome": "Detergente 500 ml", "categoria": "limpeza", "preco": 2.90},
    {"id": 11, "nome": "Sabão em pó 1 kg", "categoria": "limpeza", "preco": 18.40},
    {"id": 12, "nome": "Pão de forma", "categoria": "padaria", "preco": 8.70},
]
TIPOS = ["visualizacao"] * 6 + ["carrinho"] * 3 + ["compra"] * 2
_contadores = defaultdict(int)


def eventos_do_dia(dia: date) -> list[dict]:
    rnd = random.Random(dia.isoformat())
    n = 40 + rnd.randint(0, 20)
    saida = []
    for i in range(n):
        momento = datetime(dia.year, dia.month, dia.day) + timedelta(seconds=rnd.randint(0, 86399))
        saida.append({"id": f"{dia:%Y%m%d}-{i:03d}", "usuario": f"u{rnd.randint(1, 25):02d}",
                      "produto_id": rnd.randint(1, 12), "tipo": rnd.choice(TIPOS),
                      "quantidade": rnd.randint(1, 4), "momento": momento.isoformat()})
    return sorted(saida, key=lambda e: e["momento"])


def avaliacoes_do_dia(dia: date) -> list[dict]:
    rnd = random.Random("aval" + dia.isoformat())
    return [{"usuario": f"u{rnd.randint(1, 25):02d}", "produto_id": rnd.randint(1, 12),
             "nota": rnd.randint(1, 5), "dia": dia.isoformat()} for _ in range(30 + rnd.randint(0, 15))]


def _dias(q):
    inicio = date.fromisoformat(q["inicio"][0][:10])
    fim = date.fromisoformat(q["fim"][0][:10])
    return [inicio + timedelta(days=k) for k in range((fim - inicio).days)]


class Handler(BaseHTTPRequestHandler):
    def _json(self, codigo, corpo):
        dados = json.dumps(corpo, ensure_ascii=False).encode()
        self.send_response(codigo)
        self.send_header("Content-Type", "application/json; charset=utf-8")
        self.send_header("Content-Length", str(len(dados)))
        self.end_headers()
        self.wfile.write(dados)

    def do_GET(self):
        url = urlparse(self.path)
        q = parse_qs(url.query)
        try:
            if url.path == "/saude":
                return self._json(200, {"ok": True})
            if url.path == "/produtos":
                return self._json(200, PRODUTOS)
            if url.path == "/eventos":
                return self._json(200, [e for d in _dias(q) for e in eventos_do_dia(d)])
            if url.path == "/avaliacoes":
                todas = [a for d in _dias(q) for a in avaliacoes_do_dia(d)]
                pagina, tamanho = int(q.get("pagina", ["1"])[0]), int(q.get("tamanho", ["50"])[0])
                fatia = todas[(pagina - 1) * tamanho: pagina * tamanho]
                return self._json(200, {"resultado": fatia, "total": len(todas)})
            if url.path == "/instavel":
                chave = q.get("chave", ["padrao"])[0]
                _contadores["inst:" + chave] += 1
                n = _contadores["inst:" + chave]
                if n % 3 != 0:      # 1ª e 2ª chamada falham, a 3ª funciona (e o ciclo recomeça)
                    return self._json(503, {"erro": "serviço sobrecarregado, tente de novo", "tentativa": n})
                return self._json(200, {"ok": True, "tentativa": n})
            if url.path == "/pedido":
                chave = q.get("id", ["0"])[0]
                _contadores["ped:" + chave] += 1
                pronto = _contadores["ped:" + chave] > 2
                return self._json(200, {"id": chave, "status": "pronto" if pronto else "processando"})
            return self._json(404, {"erro": "rota não existe"})
        except (KeyError, ValueError) as e:
            return self._json(400, {"erro": f"parâmetro inválido: {e}"})

    def do_POST(self):
        url = urlparse(self.path)
        tamanho = int(self.headers.get("Content-Length", 0))
        corpo = json.loads(self.rfile.read(tamanho) or b"{}")
        if url.path == "/pontuar":
            cliente = str(corpo.get("cliente", ""))
            risco = round(random.Random("risco" + cliente).random(), 2)
            return self._json(200, {"cliente": cliente, "risco": risco})
        return self._json(404, {"erro": "rota não existe"})

    def log_message(self, *args):
        pass


if __name__ == "__main__":
    print("API Aurora na porta 5000", flush=True)
    ThreadingHTTPServer(("0.0.0.0", 5000), Handler).serve_forever()
