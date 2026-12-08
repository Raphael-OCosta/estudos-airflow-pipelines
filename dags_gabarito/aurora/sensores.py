from airflow.sdk import BaseSensorOperator

from aurora.hooks import AuroraHook


class PedidoProntoSensor(BaseSensorOperator):
    """Espera o pedido do fornecedor ficar com status "pronto"."""

    template_fields = ("pedido",)

    def __init__(self, *, pedido: str, aurora_conn_id: str = "api_aurora", **kwargs):
        super().__init__(**kwargs)
        self.pedido = pedido
        self.aurora_conn_id = aurora_conn_id

    def poke(self, context) -> bool:
        status = AuroraHook(aurora_conn_id=self.aurora_conn_id).status_pedido(self.pedido)
        self.log.info("Pedido %s: %s", self.pedido, status)
        return status == "pronto"
