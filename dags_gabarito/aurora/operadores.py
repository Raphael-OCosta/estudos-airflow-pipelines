import csv
import os

from airflow.sdk import BaseOperator

from aurora.hooks import AuroraHook


class AvaliacoesParaCsvOperator(BaseOperator):
    """Exporta as avaliações de [inicio, fim) para um CSV. inicio, fim e caminho aceitam templates."""

    template_fields = ("inicio", "fim", "caminho")

    def __init__(self, *, inicio: str, fim: str, caminho: str, aurora_conn_id: str = "api_aurora", **kwargs):
        super().__init__(**kwargs)
        self.inicio = inicio
        self.fim = fim
        self.caminho = caminho
        self.aurora_conn_id = aurora_conn_id

    def execute(self, context):
        hook = AuroraHook(aurora_conn_id=self.aurora_conn_id)
        linhas = list(hook.avaliacoes(self.inicio, self.fim))
        os.makedirs(os.path.dirname(self.caminho), exist_ok=True)
        with open(self.caminho, "w", newline="", encoding="utf-8") as f:
            w = csv.DictWriter(f, fieldnames=["dia", "usuario", "produto_id", "nota"])
            w.writeheader()
            w.writerows(linhas)
        self.log.info("Gravei %d avaliações em %s", len(linhas), self.caminho)
        return len(linhas)
