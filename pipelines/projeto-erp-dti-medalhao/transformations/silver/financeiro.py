from pyspark import pipelines as dp
from pyspark.sql import Window
from pyspark.sql import functions as F

from utilities.transformacoes import COLUNAS_RASTREIO, preparar

CAT = spark.conf.get("projeto_erp.catalogo")

PROPRIEDADES = {
    "camada": "silver", "dominio": "financeiro", "contem_pii": "nao",
    "delta.feature.timestampNTZ": "supported",
}


def controle():
    return spark.read.table(f"{CAT}.silver.extracao")


def linhas_a_pagar():
    return preparar(spark.read.table(f"{CAT}.bronze.account_move_line"), controle()).filter(
        F.col("account_type") == "liability_payable"
    )


@dp.materialized_view(
    name=f"{CAT}.silver.titulo_pagar",
    comment="Faturas de fornecedor (account_move in_invoice), com o pedido de compra de origem. 1 linha por fatura.",
    table_properties=PROPRIEDADES,
)
@dp.expect_or_fail("fornecedor_presente", "fornecedor_id IS NOT NULL")
@dp.expect("pedido_de_origem_encontrado", "pedido_compra_numero IS NULL OR pedido_compra_id IS NOT NULL")
@dp.expect("nf_unica_por_fornecedor", "NOT nf_repetida")
def titulo_pagar():
    pedidos = spark.read.table(f"{CAT}.silver.pedido_compra").select(
        F.col("numero").alias("_numero_pedido"), F.col("pedido_compra_id"),
    )
    lancada = F.col("state") == "posted"
    w_nf = Window.partitionBy("partner_id", "ref")
    faturas_lancadas_da_nf = F.sum(F.when(lancada, 1).otherwise(0)).over(w_nf)
    return (
        preparar(spark.read.table(f"{CAT}.bronze.account_move"), controle())
        .filter(F.col("move_type") == "in_invoice")
        .join(pedidos, F.col("invoice_origin") == F.col("_numero_pedido"), "left")
        .select(
            F.col("id").cast("bigint").alias("titulo_id"),
            F.when(F.col("name") != "/", F.col("name")).alias("numero"),
            F.col("partner_id").cast("bigint").alias("fornecedor_id"),
            F.col("ref").alias("numero_nf"),
            F.col("invoice_date").alias("data_emissao"),
            F.col("invoice_date_due").alias("data_vencimento"),
            F.col("date").alias("data_lancamento"),
            F.col("invoice_origin").alias("pedido_compra_numero"),
            F.col("pedido_compra_id").cast("bigint").alias("pedido_compra_id"),
            F.col("invoice_payment_term_id").cast("bigint").alias("condicao_pagamento_id"),
            F.col("amount_untaxed").cast("decimal(18,2)").alias("valor_sem_impostos"),
            F.col("amount_tax").cast("decimal(18,2)").alias("valor_impostos"),
            F.col("amount_total").cast("decimal(18,2)").alias("valor_total"),
            F.col("amount_residual").cast("decimal(18,2)").alias("saldo_aberto"),
            F.col("payment_state").alias("situacao_pagamento"),
            F.col("state").alias("estado"),
            (F.col("state") == "draft").alias("eh_rascunho"),
            (lancada & F.col("ref").isNotNull() & (faturas_lancadas_da_nf > 1)).alias("nf_repetida"),
            F.col("create_date").alias("criado_em_utc"),
            F.col("write_date").alias("atualizado_em_utc"),
            *COLUNAS_RASTREIO,
        )
    )


@dp.materialized_view(
    name=f"{CAT}.silver.parcela_pagar",
    comment="Parcelas a pagar das faturas de fornecedor (linhas a crédito da conta de fornecedores). 1 linha por parcela. Vencida é calculada na gold, contra a data de referência.",
    table_properties=PROPRIEDADES,
)
@dp.expect_all_or_fail({
    "titulo_presente": "titulo_id IS NOT NULL",
    "saldo_ate_o_valor": "saldo_aberto BETWEEN 0 AND valor_parcela",
})
@dp.expect("parcela_com_vencimento", "NOT sem_vencimento")
def parcela_pagar():
    return linhas_a_pagar().filter(F.col("credit") > 0).select(
        F.col("id").cast("bigint").alias("parcela_id"),
        F.col("move_id").cast("bigint").alias("titulo_id"),
        F.col("partner_id").cast("bigint").alias("fornecedor_id"),
        F.col("date_maturity").alias("data_vencimento"),
        F.col("credit").cast("decimal(18,2)").alias("valor_parcela"),
        (-F.col("amount_residual")).cast("decimal(18,2)").alias("saldo_aberto"),
        F.col("matching_number").alias("conciliacao"),
        F.col("reconciled").alias("conciliada"),
        (F.col("parent_state") == "draft").alias("eh_rascunho"),
        F.col("date_maturity").isNull().alias("sem_vencimento"),
        *COLUNAS_RASTREIO,
    )


@dp.materialized_view(
    name=f"{CAT}.silver.pagamento",
    comment="Pagamentos a fornecedores (linhas a débito da conta de fornecedores). 1 linha por baixa.",
    table_properties=PROPRIEDADES,
)
@dp.expect_or_fail("fornecedor_presente", "fornecedor_id IS NOT NULL")
def pagamento():
    return linhas_a_pagar().filter(F.col("debit") > 0).select(
        F.col("id").cast("bigint").alias("pagamento_id"),
        F.col("move_id").cast("bigint").alias("lancamento_id"),
        F.col("move_name").alias("numero_lancamento"),
        F.col("partner_id").cast("bigint").alias("fornecedor_id"),
        F.col("date").alias("data_pagamento"),
        F.col("debit").cast("decimal(18,2)").alias("valor_pago"),
        F.col("matching_number").alias("conciliacao"),
        F.coalesce(F.col("matching_number").startswith("P"), F.lit(False)).alias("eh_parcial"),
        *COLUNAS_RASTREIO,
    )
