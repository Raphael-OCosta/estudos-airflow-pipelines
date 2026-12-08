import os

import pendulum
from airflow.sdk import Asset, Param, dag, task
from airflow.providers.postgres.hooks.postgres import PostgresHook

FATOS = Asset("aurora_fatos_compras")


@dag(schedule=[FATOS], start_date=pendulum.datetime(2026, 1, 1, tz="America/Sao_Paulo"),
     params={"dia": Param("2026-01-04", type="string")}, tags=["curso", "cap12"])
def cap12_metricas():
    @task
    def descobrir_dia(triggering_asset_events=None, params=None):
        eventos = list(triggering_asset_events[FATOS]) if triggering_asset_events else []
        return eventos[-1].extra["dia"] if eventos else params["dia"]

    @task
    def categorias(dia):
        linhas = PostgresHook(postgres_conn_id="dw").get_records(
            "SELECT DISTINCT categoria FROM aurora.fatos_compras WHERE dia = %s ORDER BY 1", parameters=(dia,))
        return [l[0] for l in linhas]

    @task
    def metricas_categoria(categoria, dia):
        hook = PostgresHook(postgres_conn_id="dw")
        pedidos, itens, faturamento = hook.get_first(
            "SELECT count(*), sum(quantidade), sum(valor) FROM aurora.fatos_compras WHERE dia = %s AND categoria = %s",
            parameters=(dia, categoria))
        hook.run("""INSERT INTO aurora.vendas_dia (dia, categoria, pedidos, itens, faturamento)
                    VALUES (%s, %s, %s, %s, %s)
                    ON CONFLICT (dia, categoria) DO UPDATE
                    SET pedidos = EXCLUDED.pedidos, itens = EXCLUDED.itens, faturamento = EXCLUDED.faturamento""",
                 parameters=(dia, categoria, pedidos, itens, faturamento))
        return {"categoria": categoria, "pedidos": pedidos, "itens": int(itens), "faturamento": float(faturamento)}

    @task
    def relatorio(dia, metricas):
        linhas = sorted(metricas, key=lambda m: -m["faturamento"])
        texto = [f"# Vendas de {dia}", "", "| categoria | pedidos | itens | faturamento |", "|---|---|---|---|"]
        texto += [f"| {m['categoria']} | {m['pedidos']} | {m['itens']} | {m['faturamento']:.2f} |" for m in linhas]
        os.makedirs("/opt/airflow/dados/cap12", exist_ok=True)
        caminho = f"/opt/airflow/dados/cap12/relatorio_{dia}.md"
        with open(caminho, "w", encoding="utf-8") as f:
            f.write("\n".join(texto) + "\n")
        return caminho

    dia = descobrir_dia()
    relatorio(dia, metricas_categoria.partial(dia=dia).expand(categoria=categorias(dia)))


cap12_metricas()
