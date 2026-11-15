from pyspark import pipelines as dp
from pyspark.sql import functions as F

CAT = spark.conf.get("projeto_erp.catalogo")

PROPRIEDADES = {"camada": "gold", "dominio": "vendas", "contem_pii": "nao"}
PROPRIEDADES_PII = {**PROPRIEDADES, "contem_pii": "pseudonimizada"}


def silver(tabela):
    return spark.read.table(f"{CAT}.silver.{tabela}")


def referencia():
    return silver("parametros_execucao").select("data_referencia")


def itens_de_venda():
    return (
        silver("item_venda")
        .filter("eh_venda_confirmada AND NOT eh_servico")
        .crossJoin(referencia())
        .filter(F.col("dia_pedido") <= F.col("data_referencia"))
    )


@dp.materialized_view(
    name=f"{CAT}.gold.fato_vendas_diarias",
    comment="Demanda e receita das vendas confirmadas de mercadoria, bonificação incluída. 1 linha por produto, CD e dia do pedido no fuso do CD. Só existem dias com venda: use fato_estoque_diario ou densifique antes de calcular médias.",
    cluster_by=["produto_id", "cd_id"],
    table_properties=PROPRIEDADES,
    schema="""
        produto_id BIGINT COMMENT 'Variante do produto. Chave com cd_id e dia.',
        cd_id BIGINT COMMENT 'CD que atende o pedido. Chave com produto_id e dia.',
        dia DATE COMMENT 'Dia do pedido no fuso do CD. Chave com produto_id e cd_id.',
        qtd_pedida DECIMAL(18,3) COMMENT 'Quantidade pedida, bonificação incluída. É a demanda do dia.',
        qtd_entregue DECIMAL(18,3) COMMENT 'Quantidade entregue até a data de referência.',
        qtd_bonificada DECIMAL(18,3) COMMENT 'Parte da quantidade pedida que é bonificação, isto é, mercadoria com preço zero.',
        valor_pedido DECIMAL(18,2) COMMENT 'Subtotal das linhas sem impostos, em R$.',
        valor_realizado DECIMAL(18,2) COMMENT 'Receita da parte entregue, em R$: subtotal da linha vezes quantidade entregue dividida pela pedida, somado linha a linha.',
        pedidos BIGINT COMMENT 'Pedidos distintos no dia. Não é aditivo: não some entre dias, produtos ou CDs.',
        clientes BIGINT COMMENT 'Clientes distintos no dia. Não é aditivo: não some entre dias, produtos ou CDs.',
        data_referencia DATE COMMENT 'Data de referência da execução (o hoje das métricas).'
    """,
)
@dp.expect_all_or_fail({
    "produto_presente": "produto_id IS NOT NULL",
    "cd_presente": "cd_id IS NOT NULL",
    "dia_ate_a_referencia": "dia <= data_referencia",
})
def fato_vendas_diarias():
    return (
        itens_de_venda()
        .groupBy("produto_id", "cd_id", F.col("dia_pedido").alias("dia"), "data_referencia")
        .agg(
            F.sum("qtd_pedida").alias("qtd_pedida"),
            F.sum("qtd_entregue").alias("qtd_entregue"),
            F.sum(F.when(F.col("eh_bonificacao"), F.col("qtd_pedida")).otherwise(F.lit(0))).alias("qtd_bonificada"),
            F.sum("valor_subtotal").alias("valor_pedido"),
            F.sum(
                F.col("valor_subtotal") * F.col("qtd_entregue") / F.expr("nullif(qtd_pedida, 0)")
            ).alias("valor_realizado"),
            F.count_distinct("pedido_venda_id").alias("pedidos"),
            F.count_distinct("cliente_id").alias("clientes"),
        )
        .select(
            F.col("produto_id").cast("bigint"),
            F.col("cd_id").cast("bigint"),
            "dia",
            F.col("qtd_pedida").cast("decimal(18,3)"),
            F.col("qtd_entregue").cast("decimal(18,3)"),
            F.col("qtd_bonificada").cast("decimal(18,3)"),
            F.col("valor_pedido").cast("decimal(18,2)"),
            F.col("valor_realizado").cast("decimal(18,2)"),
            F.col("pedidos").cast("bigint"),
            F.col("clientes").cast("bigint"),
            "data_referencia",
        )
    )


@dp.materialized_view(
    name=f"{CAT}.gold.fato_atendimento_cliente",
    comment="Quanto do que cada cliente pediu foi entregue, por CD, categoria e mês do pedido. 1 linha por cliente, CD, categoria e mês. Entregas ainda em andamento contam como não atendidas: use só meses completos.",
    table_properties=PROPRIEDADES_PII,
    schema="""
        cliente_id BIGINT COMMENT 'Cliente consolidado. Chave com cd_id, categoria_id e mes.',
        cd_id BIGINT COMMENT 'CD que atende o pedido. Chave com cliente_id, categoria_id e mes.',
        categoria_id BIGINT COMMENT 'Categoria do produto. Chave com cliente_id, cd_id e mes.',
        mes DATE COMMENT 'Primeiro dia do mês do pedido. Chave com cliente_id, cd_id e categoria_id.',
        qtd_pedida DECIMAL(18,3) COMMENT 'Quantidade pedida no mês.',
        qtd_entregue DECIMAL(18,3) COMMENT 'Quantidade entregue até a data de referência.',
        qtd_nao_atendida DECIMAL(18,3) COMMENT 'Soma, linha a linha, do que foi pedido e não entregue, sem contar linhas com entrega a mais que o pedido.',
        linhas_com_falta BIGINT COMMENT 'Linhas de pedido com alguma quantidade não entregue.',
        pedidos BIGINT COMMENT 'Pedidos distintos no mês. Não é aditivo entre CDs e categorias.',
        mes_completo BOOLEAN COMMENT 'Verdadeiro quando o último dia do mês é anterior à data de referência. Em mês incompleto as entregas em andamento aparecem como não atendidas.',
        data_referencia DATE COMMENT 'Data de referência da execução (o hoje das métricas).'
    """,
)
@dp.expect_all_or_fail({
    "cliente_presente": "cliente_id IS NOT NULL",
    "categoria_presente": "categoria_id IS NOT NULL",
    "mes_presente": "mes IS NOT NULL",
})
def fato_atendimento_cliente():
    produtos = spark.read.table(f"{CAT}.gold.dim_produto").select("produto_id", "categoria_id")
    return (
        itens_de_venda()
        .join(produtos, "produto_id", "left")
        .withColumn("mes", F.trunc("dia_pedido", "month"))
        .groupBy("cliente_id", "cd_id", "categoria_id", "mes", "data_referencia")
        .agg(
            F.sum("qtd_pedida").alias("qtd_pedida"),
            F.sum("qtd_entregue").alias("qtd_entregue"),
            F.sum(F.greatest(F.col("qtd_nao_entregue"), F.lit(0))).alias("qtd_nao_atendida"),
            F.count_if(F.col("qtd_nao_entregue") > 0).alias("linhas_com_falta"),
            F.count_distinct("pedido_venda_id").alias("pedidos"),
        )
        .withColumn("mes_completo", F.last_day("mes") < F.col("data_referencia"))
        .select(
            F.col("cliente_id").cast("bigint"),
            F.col("cd_id").cast("bigint"),
            F.col("categoria_id").cast("bigint"),
            "mes",
            F.col("qtd_pedida").cast("decimal(18,3)"),
            F.col("qtd_entregue").cast("decimal(18,3)"),
            F.col("qtd_nao_atendida").cast("decimal(18,3)"),
            F.col("linhas_com_falta").cast("bigint"),
            F.col("pedidos").cast("bigint"),
            "mes_completo",
            "data_referencia",
        )
    )
