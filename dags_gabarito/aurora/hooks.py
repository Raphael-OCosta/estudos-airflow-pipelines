import requests
from airflow.sdk import BaseHook


class AuroraHook(BaseHook):
    """Fala com a API do Mercado Aurora usando uma conexão do Airflow (padrão: api_aurora)."""

    conn_name_attr = "aurora_conn_id"
    default_conn_name = "api_aurora"
    hook_name = "Mercado Aurora"

    def __init__(self, aurora_conn_id: str = default_conn_name, tamanho_pagina: int = 20):
        super().__init__()
        self.aurora_conn_id = aurora_conn_id
        self.tamanho_pagina = tamanho_pagina
        self._sessao = None
        self._base = None

    def get_conn(self):
        if self._sessao is None:
            conexao = self.get_connection(self.aurora_conn_id)
            self._base = f"http://{conexao.host}:{conexao.port}"
            self._sessao = requests.Session()
        return self._sessao, self._base

    def avaliacoes(self, inicio: str, fim: str):
        """Gera as avaliações do período, página por página."""
        sessao, base = self.get_conn()
        pagina = 1
        while True:
            r = sessao.get(f"{base}/avaliacoes", timeout=10,
                           params={"inicio": inicio, "fim": fim, "pagina": pagina, "tamanho": self.tamanho_pagina})
            r.raise_for_status()
            corpo = r.json()
            yield from corpo["resultado"]
            if pagina * self.tamanho_pagina >= corpo["total"]:
                break
            pagina += 1

    def status_pedido(self, pedido: str) -> str:
        sessao, base = self.get_conn()
        r = sessao.get(f"{base}/pedido", params={"id": pedido}, timeout=10)
        r.raise_for_status()
        return r.json()["status"]
