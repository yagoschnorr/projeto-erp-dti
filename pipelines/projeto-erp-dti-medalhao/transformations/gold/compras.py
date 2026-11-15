from pyspark import pipelines as dp
from pyspark.sql import functions as F

CAT = spark.conf.get("projeto_erp.catalogo")

PROPRIEDADES = {"camada": "gold", "dominio": "compras", "contem_pii": "nao"}


def silver(tabela):
    return spark.read.table(f"{CAT}.silver.{tabela}")


def referencia():
    return silver("parametros_execucao").select("data_referencia")


def recebimentos_ate_a_referencia():
    return (
        silver("recebimento_compra")
        .crossJoin(referencia())
        .filter(F.col("dia_recebimento") <= F.col("data_referencia"))
    )


@dp.materialized_view(
    name=f"{CAT}.gold.fato_compras_abertas",
    comment="Linhas de compra com quantidade ainda por chegar, com atraso e chegada esperada ajustada pelo histórico do fornecedor. 1 linha por linha de pedido de compra com saldo pendente (item_compra_id).",
    table_properties=PROPRIEDADES,
    schema="""
        item_compra_id BIGINT COMMENT 'Linha do pedido de compra. Chave.',
        pedido_compra_id BIGINT COMMENT 'Pedido de compra.',
        fornecedor_id BIGINT COMMENT 'Fornecedor do pedido.',
        cd_id BIGINT COMMENT 'CD que recebe a compra.',
        produto_id BIGINT COMMENT 'Variante do produto comprada.',
        qtd_pedida DECIMAL(18,3) COMMENT 'Quantidade pedida na linha.',
        qtd_recebida DECIMAL(18,3) COMMENT 'Quantidade já recebida da linha.',
        qtd_pendente DECIMAL(18,3) COMMENT 'O que falta chegar: soma da quantidade demandada dos recebimentos pendentes. Nunca é pedida menos recebida.',
        valor_pendente DECIMAL(18,2) COMMENT 'Quantidade pendente vezes o preço unitário da linha, em R$.',
        dia_previsto DATE COMMENT 'Dia previsto de chegada, no fuso do CD.',
        esta_atrasada BOOLEAN COMMENT 'Verdadeiro quando o dia previsto é anterior à data de referência.',
        dias_atraso INT COMMENT 'Dias entre o dia previsto e a data de referência. Zero quando a linha não está atrasada.',
        atraso_mediano_fornecedor_dias DECIMAL(9,2) COMMENT 'Mediana, em dias, do atraso dos recebimentos do fornecedor até a data de referência. Valores negativos são entregas adiantadas.',
        usou_mediana_geral BOOLEAN COMMENT 'Verdadeiro quando o fornecedor não tem recebimentos e a mediana usada é a de todos os fornecedores.',
        chegada_esperada DATE COMMENT 'Dia em que a quantidade deve chegar. Linha atrasada: data de referência mais o atraso mediano do fornecedor, no mínimo 1 dia. Linha no prazo: o maior entre o dia previsto e o dia seguinte à data de referência.',
        data_referencia DATE COMMENT 'Data de referência da execução (o hoje das métricas).'
    """,
)
@dp.expect_all_or_fail({
    "item_compra_id_presente": "item_compra_id IS NOT NULL",
    "qtd_pendente_positiva": "qtd_pendente > 0",
    "chegada_depois_da_referencia": "chegada_esperada > data_referencia",
})
def fato_compras_abertas():
    recebimentos = recebimentos_ate_a_referencia()
    mediana_fornecedor = recebimentos.groupBy("fornecedor_id").agg(
        F.expr("percentile(dias_atraso, 0.5)").alias("_mediana_fornecedor")
    )
    mediana_geral = recebimentos.agg(F.expr("percentile(dias_atraso, 0.5)").alias("_mediana_geral"))
    itens = (
        silver("item_compra")
        .filter("qtd_pendente > 0")
        .crossJoin(referencia())
        .join(mediana_fornecedor, "fornecedor_id", "left")
        .crossJoin(mediana_geral)
        .withColumn("_mediana", F.coalesce(F.col("_mediana_fornecedor"), F.col("_mediana_geral")))
        .withColumn(
            "esta_atrasada",
            F.coalesce(F.col("dia_previsto") < F.col("data_referencia"), F.lit(False)),
        )
    )
    return itens.select(
        F.col("item_compra_id").cast("bigint"),
        F.col("pedido_compra_id").cast("bigint"),
        F.col("fornecedor_id").cast("bigint"),
        F.col("cd_id").cast("bigint"),
        F.col("produto_id").cast("bigint"),
        F.col("qtd_pedida").cast("decimal(18,3)"),
        F.col("qtd_recebida").cast("decimal(18,3)"),
        F.col("qtd_pendente").cast("decimal(18,3)"),
        (F.col("qtd_pendente") * F.col("preco_unitario")).cast("decimal(18,2)").alias("valor_pendente"),
        "dia_previsto",
        "esta_atrasada",
        F.when(
            F.col("esta_atrasada"), F.datediff("data_referencia", "dia_previsto")
        ).otherwise(F.lit(0)).cast("int").alias("dias_atraso"),
        F.col("_mediana").cast("decimal(9,2)").alias("atraso_mediano_fornecedor_dias"),
        F.col("_mediana_fornecedor").isNull().alias("usou_mediana_geral"),
        F.when(
            F.col("esta_atrasada"),
            F.expr("date_add(data_referencia, greatest(1, cast(round(_mediana) as int)))"),
        ).otherwise(
            F.greatest(F.date_add(F.col("data_referencia"), 1), F.col("dia_previsto"))
        ).alias("chegada_esperada"),
        "data_referencia",
    )


@dp.materialized_view(
    name=f"{CAT}.gold.fato_recebimento_fornecedor",
    comment="Entrega de cada linha de compra recebida: lead time, atraso e se veio em mais de um recebimento. 1 linha por linha de pedido de compra com algum recebimento (item_compra_id).",
    table_properties=PROPRIEDADES,
    schema="""
        item_compra_id BIGINT COMMENT 'Linha do pedido de compra. Chave.',
        pedido_compra_id BIGINT COMMENT 'Pedido de compra.',
        fornecedor_id BIGINT COMMENT 'Fornecedor do pedido.',
        cd_id BIGINT COMMENT 'CD que recebeu.',
        produto_id BIGINT COMMENT 'Variante do produto recebida.',
        qtd_recebida DECIMAL(18,3) COMMENT 'Soma dos recebimentos da linha até a data de referência.',
        n_recebimentos INT COMMENT 'Quantidade de recebimentos da linha.',
        data_aprovacao DATE COMMENT 'Dia da aprovação do pedido, no fuso do CD.',
        dia_previsto DATE COMMENT 'Dia previsto de chegada, no fuso do CD.',
        ultimo_recebimento DATE COMMENT 'Dia do último recebimento da linha.',
        lead_time_dias INT COMMENT 'Dias entre a aprovação do pedido e o último recebimento.',
        dias_atraso INT COMMENT 'Dias entre o dia previsto e o último recebimento. Negativo é entrega adiantada.',
        recebeu_parcial BOOLEAN COMMENT 'Verdadeiro quando a linha foi recebida em mais de um recebimento.',
        no_prazo BOOLEAN COMMENT 'Verdadeiro quando o último recebimento foi até o dia previsto.',
        data_referencia DATE COMMENT 'Data de referência da execução (o hoje das métricas).'
    """,
)
@dp.expect_all_or_fail({
    "item_compra_id_presente": "item_compra_id IS NOT NULL",
    "ao_menos_um_recebimento": "n_recebimentos >= 1",
})
def fato_recebimento_fornecedor():
    return (
        recebimentos_ate_a_referencia()
        .filter("item_compra_id IS NOT NULL")
        .groupBy("item_compra_id", "data_referencia")
        .agg(
            F.max("pedido_compra_id").alias("pedido_compra_id"),
            F.max("fornecedor_id").alias("fornecedor_id"),
            F.max("cd_id").alias("cd_id"),
            F.max("produto_id").alias("produto_id"),
            F.sum("quantidade").alias("qtd_recebida"),
            F.count("*").alias("n_recebimentos"),
            F.max(F.to_date("data_aprovacao_local")).alias("data_aprovacao"),
            F.max("dia_previsto").alias("dia_previsto"),
            F.max("dia_recebimento").alias("ultimo_recebimento"),
            F.max("dias_atraso").alias("dias_atraso"),
        )
        .select(
            F.col("item_compra_id").cast("bigint"),
            F.col("pedido_compra_id").cast("bigint"),
            F.col("fornecedor_id").cast("bigint"),
            F.col("cd_id").cast("bigint"),
            F.col("produto_id").cast("bigint"),
            F.col("qtd_recebida").cast("decimal(18,3)"),
            F.col("n_recebimentos").cast("int"),
            "data_aprovacao",
            "dia_previsto",
            "ultimo_recebimento",
            F.datediff("ultimo_recebimento", "data_aprovacao").cast("int").alias("lead_time_dias"),
            F.col("dias_atraso").cast("int"),
            (F.col("n_recebimentos") > 1).alias("recebeu_parcial"),
            (F.col("dias_atraso") <= 0).alias("no_prazo"),
            "data_referencia",
        )
    )
