from pyspark import pipelines as dp
from pyspark.sql import Window
from pyspark.sql import functions as F

CAT = spark.conf.get("projeto_erp.catalogo")

PROPRIEDADES = {"camada": "gold", "dominio": "estoque", "contem_pii": "nao"}

MEDIDAS = [
    "qtd_entrada_compra",
    "qtd_saida_venda",
    "qtd_devolucao_cliente",
    "qtd_devolucao_fornecedor",
    "qtd_ajuste",
    "qtd_perda",
    "qtd_transferencia",
]


def silver(tabela):
    return spark.read.table(f"{CAT}.silver.{tabela}")


def referencia():
    return silver("parametros_execucao").select("data_referencia")


def soma_tipo(tipos, inverter=False):
    quantidade = F.col("quantidade_sinalizada")
    valor = -quantidade if inverter else quantidade
    return F.sum(F.when(F.col("tipo_movimento").isin(*tipos), valor).otherwise(F.lit(0)))


@dp.materialized_view(
    name=f"{CAT}.gold.fato_estoque_diario",
    comment="Estoque no fim de cada dia, reconstruído do razão, com as movimentações do dia. 1 linha por produto, CD e dia, do primeiro movimento do par até a data de referência.",
    cluster_by=["produto_id", "cd_id"],
    table_properties=PROPRIEDADES,
    schema="""
        produto_id BIGINT COMMENT 'Variante do produto. Chave com cd_id e dia.',
        cd_id BIGINT COMMENT 'Centro de distribuição. Chave com produto_id e dia.',
        dia DATE COMMENT 'Dia no fuso do CD. Chave com produto_id e cd_id. A série de cada par começa no primeiro movimento dele e vai até a data de referência, sem lacunas.',
        categoria_id BIGINT COMMENT 'Categoria do produto.',
        uf STRING COMMENT 'UF do CD.',
        estoque_final DECIMAL(18,3) COMMENT 'Estoque físico no fim do dia: soma acumulada das movimentações concluídas do par até o dia, inclusive.',
        qtd_entrada_compra DECIMAL(18,3) COMMENT 'Recebimentos de compra no dia, positivos.',
        qtd_saida_venda DECIMAL(18,3) COMMENT 'Vendas entregues no dia, em quantidade positiva. Diminuem o estoque.',
        qtd_devolucao_cliente DECIMAL(18,3) COMMENT 'Devoluções de clientes no dia, positivas. Aumentam o estoque.',
        qtd_devolucao_fornecedor DECIMAL(18,3) COMMENT 'Devoluções a fornecedores no dia, negativas. Diminuem o estoque.',
        qtd_ajuste DECIMAL(18,3) COMMENT 'Ajustes de inventário no dia, entradas positivas e saídas negativas.',
        qtd_perda DECIMAL(18,3) COMMENT 'Perdas e sucata no dia, negativas.',
        qtd_transferencia DECIMAL(18,3) COMMENT 'Transferências entre CDs no dia, líquidas para este CD: entradas positivas e saídas negativas.',
        dia_em_ruptura BOOLEAN COMMENT 'Verdadeiro quando o estoque final do dia é menor ou igual a zero.',
        data_referencia DATE COMMENT 'Data de referência da execução (o hoje das métricas).'
    """,
)
@dp.expect_all_or_fail({
    "estoque_calculado": "estoque_final IS NOT NULL",
    "serie_ate_a_referencia": "dia <= data_referencia",
})
def fato_estoque_diario():
    ref = referencia()
    produtos = (
        spark.read.table(f"{CAT}.gold.dim_produto")
        .filter("NOT eh_servico")
        .select("produto_id", "categoria_id")
    )
    cds = spark.read.table(f"{CAT}.gold.dim_cd").select("cd_id", "uf")
    razao = (
        silver("razao_estoque")
        .crossJoin(ref)
        .filter(F.col("dia_movimento") <= F.col("data_referencia"))
        .join(produtos.select("produto_id"), "produto_id", "inner")
    )
    por_dia = razao.groupBy("produto_id", "cd_id", F.col("dia_movimento").alias("dia")).agg(
        soma_tipo(["compra_recebida"]).alias("qtd_entrada_compra"),
        soma_tipo(["venda_entregue"], inverter=True).alias("qtd_saida_venda"),
        soma_tipo(["devolucao_cliente"]).alias("qtd_devolucao_cliente"),
        soma_tipo(["devolucao_fornecedor"]).alias("qtd_devolucao_fornecedor"),
        soma_tipo(["ajuste_entrada", "ajuste_saida"]).alias("qtd_ajuste"),
        soma_tipo(["perda_sucata"]).alias("qtd_perda"),
        soma_tipo(["transferencia"]).alias("qtd_transferencia"),
        F.sum("quantidade_sinalizada").alias("variacao_do_dia"),
    )
    serie = (
        razao.groupBy("produto_id", "cd_id")
        .agg(F.min("dia_movimento").alias("primeiro_dia"))
        .crossJoin(ref)
        .select(
            "produto_id",
            "cd_id",
            F.explode(F.sequence("primeiro_dia", "data_referencia")).alias("dia"),
            "data_referencia",
        )
    )
    zerado = [F.coalesce(F.col(c), F.lit(0)).alias(c) for c in MEDIDAS + ["variacao_do_dia"]]
    densa = serie.join(por_dia, ["produto_id", "cd_id", "dia"], "left").select(
        "produto_id", "cd_id", "dia", "data_referencia", *zerado
    )
    janela = (
        Window.partitionBy("produto_id", "cd_id")
        .orderBy("dia")
        .rowsBetween(Window.unboundedPreceding, Window.currentRow)
    )
    return (
        densa.withColumn("estoque_final", F.sum("variacao_do_dia").over(janela))
        .join(produtos, "produto_id", "left")
        .join(cds, "cd_id", "left")
        .select(
            "produto_id",
            "cd_id",
            "dia",
            F.col("categoria_id").cast("bigint"),
            "uf",
            F.col("estoque_final").cast("decimal(18,3)"),
            *[F.col(c).cast("decimal(18,3)") for c in MEDIDAS],
            (F.col("estoque_final") <= 0).alias("dia_em_ruptura"),
            "data_referencia",
        )
    )
