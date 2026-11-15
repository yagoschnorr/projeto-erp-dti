from pyspark import pipelines as dp
from pyspark.sql import functions as F

CAT = spark.conf.get("projeto_erp.catalogo")

PROPRIEDADES_FINANCEIRO = {"camada": "gold", "dominio": "financeiro", "contem_pii": "nao"}
PROPRIEDADES_COMPRAS = {"camada": "gold", "dominio": "compras", "contem_pii": "nao"}


def silver(tabela):
    return spark.read.table(f"{CAT}.silver.{tabela}")


def gold(tabela):
    return spark.read.table(f"{CAT}.gold.{tabela}")


def referencia():
    return silver("parametros_execucao").select("data_referencia")


@dp.materialized_view(
    name=f"{CAT}.gold.fato_contas_pagar",
    comment="Parcelas a pagar lançadas, com situação, dias vencidos e faixa de aging contra a data de referência. Rascunho fica de fora. 1 linha por parcela (parcela_id).",
    table_properties=PROPRIEDADES_FINANCEIRO,
    schema="""
        parcela_id BIGINT COMMENT 'Parcela da fatura de fornecedor. Chave.',
        titulo_id BIGINT COMMENT 'Fatura de fornecedor da parcela.',
        fornecedor_id BIGINT COMMENT 'Fornecedor.',
        numero_nf STRING COMMENT 'Número da nota fiscal do fornecedor.',
        pedido_compra_id BIGINT COMMENT 'Pedido de compra de origem da fatura, quando encontrado.',
        data_emissao DATE COMMENT 'Data de emissão da fatura.',
        data_vencimento DATE COMMENT 'Vencimento da parcela. Nulo em parcelas sem vencimento.',
        valor_parcela DECIMAL(18,2) COMMENT 'Valor da parcela, em R$.',
        saldo_aberto DECIMAL(18,2) COMMENT 'Saldo a pagar da parcela, em R$. Zero quando a parcela está paga.',
        situacao STRING COMMENT 'paga: sem saldo. sem_vencimento: com saldo e sem data de vencimento. vencida: com saldo e vencimento anterior à data de referência. a_vencer: com saldo e vencimento a partir da data de referência.',
        dias_vencidos INT COMMENT 'Dias entre o vencimento e a data de referência. Só preenchido nas parcelas vencidas.',
        faixa_aging STRING COMMENT 'Faixa de atraso: 1-30, 31-60, 61-90 ou 90+ dias nas vencidas. Nas demais, repete a situação: a_vencer, paga ou sem_vencimento.',
        data_referencia DATE COMMENT 'Data de referência da execução (o hoje das métricas).'
    """,
)
@dp.expect_all_or_fail({
    "parcela_id_presente": "parcela_id IS NOT NULL",
    "situacao_valida": "situacao IN ('paga', 'sem_vencimento', 'vencida', 'a_vencer')",
})
def fato_contas_pagar():
    titulos = silver("titulo_pagar").select("titulo_id", "numero_nf", "pedido_compra_id", "data_emissao")
    base = (
        silver("parcela_pagar")
        .filter("NOT eh_rascunho")
        .join(titulos, "titulo_id", "left")
        .crossJoin(referencia())
        .withColumn(
            "situacao",
            F.when(F.col("saldo_aberto") <= 0, F.lit("paga"))
            .when(F.col("data_vencimento").isNull(), F.lit("sem_vencimento"))
            .when(F.col("data_vencimento") < F.col("data_referencia"), F.lit("vencida"))
            .otherwise(F.lit("a_vencer")),
        )
        .withColumn(
            "dias_vencidos",
            F.when(F.col("situacao") == "vencida", F.datediff("data_referencia", "data_vencimento")),
        )
    )
    return base.select(
        F.col("parcela_id").cast("bigint"),
        F.col("titulo_id").cast("bigint"),
        F.col("fornecedor_id").cast("bigint"),
        "numero_nf",
        F.col("pedido_compra_id").cast("bigint"),
        "data_emissao",
        "data_vencimento",
        F.col("valor_parcela").cast("decimal(18,2)"),
        F.col("saldo_aberto").cast("decimal(18,2)"),
        "situacao",
        F.col("dias_vencidos").cast("int"),
        F.when(F.col("situacao") != "vencida", F.col("situacao"))
        .when(F.col("dias_vencidos") <= 30, F.lit("1-30"))
        .when(F.col("dias_vencidos") <= 60, F.lit("31-60"))
        .when(F.col("dias_vencidos") <= 90, F.lit("61-90"))
        .otherwise(F.lit("90+"))
        .alias("faixa_aging"),
        "data_referencia",
    )


@dp.materialized_view(
    name=f"{CAT}.gold.kpi_fornecedor",
    comment="Indicadores de cada fornecedor para priorizar compras: pontualidade, lead time contra o prometido, compras em atraso e saldo a pagar. 1 linha por fornecedor (fornecedor_id).",
    table_properties=PROPRIEDADES_COMPRAS,
    schema="""
        fornecedor_id BIGINT COMMENT 'Fornecedor. Chave.',
        fornecedor STRING COMMENT 'Razão social do fornecedor.',
        uf STRING COMMENT 'UF do fornecedor.',
        linhas_recebidas BIGINT COMMENT 'Linhas de compra do fornecedor com algum recebimento.',
        pct_no_prazo DECIMAL(9,4) COMMENT 'Percentual, de 0 a 100, das linhas recebidas cujo último recebimento foi até o dia previsto.',
        atraso_medio_dias DECIMAL(9,2) COMMENT 'Média, em dias, do atraso do último recebimento. Negativo é adiantado.',
        atraso_mediano_dias DECIMAL(9,2) COMMENT 'Mediana, em dias, do atraso do último recebimento.',
        pct_parcial DECIMAL(9,4) COMMENT 'Percentual, de 0 a 100, das linhas recebidas em mais de um recebimento.',
        lead_time_p50_dias DECIMAL(9,2) COMMENT 'Mediana do lead time real, da aprovação ao último recebimento, em dias.',
        lead_time_p90_dias DECIMAL(9,2) COMMENT 'Percentil 90 do lead time real, em dias.',
        prazo_prometido_medio_dias DECIMAL(9,2) COMMENT 'Média do prazo de entrega prometido pelo fornecedor, em dias.',
        lead_time_p50_menos_prometido_dias DECIMAL(9,2) COMMENT 'Lead time mediano menos o prazo prometido médio. Positivo é entrega mais lenta que o prometido.',
        lead_time_p90_menos_prometido_dias DECIMAL(9,2) COMMENT 'Lead time p90 menos o prazo prometido médio.',
        linhas_abertas BIGINT COMMENT 'Linhas de compra com quantidade ainda por chegar.',
        qtd_pendente DECIMAL(18,3) COMMENT 'Quantidade ainda por chegar, somadas as linhas abertas.',
        linhas_atrasadas BIGINT COMMENT 'Linhas abertas com dia previsto anterior à data de referência.',
        qtd_atrasada DECIMAL(18,3) COMMENT 'Quantidade por chegar nas linhas atrasadas.',
        saldo_a_pagar DECIMAL(18,2) COMMENT 'Saldo das parcelas lançadas ainda em aberto, em R$.',
        saldo_vencido DECIMAL(18,2) COMMENT 'Parte do saldo a pagar com vencimento anterior à data de referência, em R$.',
        sem_historico BOOLEAN COMMENT 'Verdadeiro quando o fornecedor ainda não tem nenhum recebimento: os indicadores de pontualidade ficam nulos.',
        data_referencia DATE COMMENT 'Data de referência da execução (o hoje das métricas).'
    """,
)
@dp.expect_all_or_fail({
    "fornecedor_id_presente": "fornecedor_id IS NOT NULL",
    "pct_no_prazo_entre_0_e_100": "pct_no_prazo IS NULL OR pct_no_prazo BETWEEN 0 AND 100",
})
def kpi_fornecedor():
    recebimento = gold("fato_recebimento_fornecedor").groupBy("fornecedor_id").agg(
        F.count("*").alias("linhas_recebidas"),
        (F.count_if("no_prazo") * 100 / F.count("*")).alias("pct_no_prazo"),
        F.avg("dias_atraso").alias("atraso_medio_dias"),
        F.expr("percentile(dias_atraso, 0.5)").alias("atraso_mediano_dias"),
        (F.count_if("recebeu_parcial") * 100 / F.count("*")).alias("pct_parcial"),
        F.expr("percentile(lead_time_dias, 0.5)").alias("lead_time_p50_dias"),
        F.expr("percentile(lead_time_dias, 0.9)").alias("lead_time_p90_dias"),
    )
    abertas = gold("fato_compras_abertas").groupBy("fornecedor_id").agg(
        F.count("*").alias("linhas_abertas"),
        F.sum("qtd_pendente").alias("qtd_pendente"),
        F.count_if("esta_atrasada").alias("linhas_atrasadas"),
        F.sum(F.when(F.col("esta_atrasada"), F.col("qtd_pendente")).otherwise(F.lit(0))).alias("qtd_atrasada"),
    )
    a_pagar = gold("fato_contas_pagar").groupBy("fornecedor_id").agg(
        F.sum("saldo_aberto").alias("saldo_a_pagar"),
        F.sum(F.when(F.col("situacao") == "vencida", F.col("saldo_aberto")).otherwise(F.lit(0))).alias("saldo_vencido"),
    )
    return (
        gold("dim_fornecedor")
        .select(
            "fornecedor_id",
            F.col("nome").alias("fornecedor"),
            "uf",
            "prazo_prometido_medio_dias",
            "data_referencia",
        )
        .join(recebimento, "fornecedor_id", "left")
        .join(abertas, "fornecedor_id", "left")
        .join(a_pagar, "fornecedor_id", "left")
        .select(
            F.col("fornecedor_id").cast("bigint"),
            "fornecedor",
            "uf",
            F.coalesce(F.col("linhas_recebidas"), F.lit(0)).cast("bigint").alias("linhas_recebidas"),
            F.col("pct_no_prazo").cast("decimal(9,4)"),
            F.col("atraso_medio_dias").cast("decimal(9,2)"),
            F.col("atraso_mediano_dias").cast("decimal(9,2)"),
            F.col("pct_parcial").cast("decimal(9,4)"),
            F.col("lead_time_p50_dias").cast("decimal(9,2)"),
            F.col("lead_time_p90_dias").cast("decimal(9,2)"),
            F.col("prazo_prometido_medio_dias").cast("decimal(9,2)"),
            (F.col("lead_time_p50_dias") - F.col("prazo_prometido_medio_dias")).cast("decimal(9,2)").alias(
                "lead_time_p50_menos_prometido_dias"
            ),
            (F.col("lead_time_p90_dias") - F.col("prazo_prometido_medio_dias")).cast("decimal(9,2)").alias(
                "lead_time_p90_menos_prometido_dias"
            ),
            F.coalesce(F.col("linhas_abertas"), F.lit(0)).cast("bigint").alias("linhas_abertas"),
            F.coalesce(F.col("qtd_pendente"), F.lit(0)).cast("decimal(18,3)").alias("qtd_pendente"),
            F.coalesce(F.col("linhas_atrasadas"), F.lit(0)).cast("bigint").alias("linhas_atrasadas"),
            F.coalesce(F.col("qtd_atrasada"), F.lit(0)).cast("decimal(18,3)").alias("qtd_atrasada"),
            F.coalesce(F.col("saldo_a_pagar"), F.lit(0)).cast("decimal(18,2)").alias("saldo_a_pagar"),
            F.coalesce(F.col("saldo_vencido"), F.lit(0)).cast("decimal(18,2)").alias("saldo_vencido"),
            (F.coalesce(F.col("linhas_recebidas"), F.lit(0)) == 0).alias("sem_historico"),
            "data_referencia",
        )
    )
