from pyspark import pipelines as dp
from pyspark.sql import functions as F

from utilities.transformacoes import COLUNAS_RASTREIO, dia_local, para_local, preparar

CAT = spark.conf.get("projeto_erp.catalogo")
FUSO_PADRAO = spark.conf.get("projeto_erp.fuso_padrao")

PROPRIEDADES = {
    "camada": "silver", "dominio": "compras", "contem_pii": "nao",
    "delta.feature.timestampNTZ": "supported",
}


def controle():
    return spark.read.table(f"{CAT}.silver.extracao")


@dp.materialized_view(
    name=f"{CAT}.silver.pedido_compra",
    comment="Pedidos de compra com CD de recebimento e datas no fuso desse CD. 1 linha por pedido.",
    table_properties=PROPRIEDADES,
)
@dp.expect_or_fail("fornecedor_presente", "fornecedor_id IS NOT NULL")
@dp.expect("cd_identificado", "cd_id IS NOT NULL")
@dp.expect("prevista_depois_do_pedido", "NOT prevista_antes_do_pedido")
def pedido_compra():
    tipo = spark.read.table(f"{CAT}.silver.tipo_operacao").select(
        F.col("tipo_operacao_id").alias("_tipo_id"), F.col("cd_id").alias("cd_id"),
    )
    cds = spark.read.table(f"{CAT}.silver.cd").select(F.col("cd_id").alias("_cd_id"), F.col("fuso").alias("_fuso_cd"))
    fuso = F.col("fuso")
    return (
        preparar(spark.read.table(f"{CAT}.bronze.purchase_order"), controle())
        .join(tipo, F.col("picking_type_id") == F.col("_tipo_id"), "left")
        .join(cds, F.col("cd_id") == F.col("_cd_id"), "left")
        .withColumn("fuso", F.coalesce(F.col("_fuso_cd"), F.lit(FUSO_PADRAO)))
        .select(
            F.col("id").cast("bigint").alias("pedido_compra_id"),
            F.col("name").alias("numero"),
            F.col("partner_id").cast("bigint").alias("fornecedor_id"),
            F.col("partner_ref").alias("ref_fornecedor"),
            F.col("state").alias("estado"),
            F.col("state").isin("purchase", "done").alias("eh_confirmado"),
            F.col("state").isin("draft", "sent").alias("eh_cotacao"),
            (F.col("state") == "cancel").alias("eh_cancelado"),
            F.col("picking_type_id").cast("bigint").alias("tipo_operacao_id"),
            F.col("cd_id").cast("bigint").alias("cd_id"),
            "fuso",
            F.col("date_order").alias("data_pedido_utc"),
            para_local("date_order", fuso).alias("data_pedido_local"),
            dia_local("date_order", fuso).alias("dia_pedido"),
            F.col("date_approve").alias("data_aprovacao_utc"),
            para_local("date_approve", fuso).alias("data_aprovacao_local"),
            F.col("date_planned").alias("data_prevista_utc"),
            para_local("date_planned", fuso).alias("data_prevista_local"),
            dia_local("date_planned", fuso).alias("dia_previsto"),
            F.col("user_id").cast("bigint").alias("comprador_id"),
            F.col("payment_term_id").cast("bigint").alias("condicao_pagamento_id"),
            F.col("origin").alias("origem"),
            F.col("amount_untaxed").cast("decimal(18,2)").alias("valor_sem_impostos"),
            F.col("amount_tax").cast("decimal(18,2)").alias("valor_impostos"),
            F.col("amount_total").cast("decimal(18,2)").alias("valor_total"),
            F.col("receipt_status").alias("status_recebimento"),
            F.col("invoice_status").alias("status_faturamento"),
            F.coalesce(F.col("date_planned") < F.col("date_order"), F.lit(False)).alias("prevista_antes_do_pedido"),
            F.col("create_date").alias("criado_em_utc"),
            F.col("write_date").alias("atualizado_em_utc"),
            *COLUNAS_RASTREIO,
        )
    )


@dp.materialized_view(
    name=f"{CAT}.silver.item_compra",
    comment="Itens de compra com o que falta chegar (qtd_pendente) e o saldo cancelado, medidos pelos movimentos de estoque. 1 linha por linha de produto do pedido.",
    table_properties=PROPRIEDADES,
)
@dp.expect_all_or_fail({
    "produto_presente": "produto_id IS NOT NULL",
    "pedido_presente": "pedido_compra_id IS NOT NULL",
})
def item_compra():
    pedido = spark.read.table(f"{CAT}.silver.pedido_compra").select(
        F.col("pedido_compra_id").alias("_pedido_id"), "fornecedor_id", "cd_id", "fuso", "eh_confirmado",
        "data_aprovacao_local",
    )
    movimentos = (
        spark.read.table(f"{CAT}.silver.movimento_estoque")
        .filter("tipo_movimento = 'compra_recebida' AND item_compra_id IS NOT NULL")
        .groupBy(F.col("item_compra_id").alias("_item_id"))
        .agg(
            F.sum(F.when(F.col("eh_pendente"), F.col("quantidade_demandada")).otherwise(F.lit(0))).alias("qtd_pendente"),
            F.sum(F.when(F.col("estado") == "cancel", F.col("quantidade_demandada")).otherwise(F.lit(0))).alias("qtd_saldo_cancelado"),
        )
    )
    fuso = F.col("fuso")
    zero = F.lit(0).cast("decimal(18,3)")
    return (
        preparar(spark.read.table(f"{CAT}.bronze.purchase_order_line"), controle())
        .filter(F.col("display_type").isNull())
        .join(pedido, F.col("order_id") == F.col("_pedido_id"), "left")
        .join(movimentos, F.col("id") == F.col("_item_id"), "left")
        .select(
            F.col("id").cast("bigint").alias("item_compra_id"),
            F.col("order_id").cast("bigint").alias("pedido_compra_id"),
            F.col("product_id").cast("bigint").alias("produto_id"),
            F.col("name").alias("descricao"),
            F.col("product_qty").cast("decimal(18,3)").alias("qtd_pedida"),
            F.col("qty_received").cast("decimal(18,3)").alias("qtd_recebida"),
            F.col("qty_invoiced").cast("decimal(18,3)").alias("qtd_faturada"),
            F.coalesce(F.col("qtd_pendente").cast("decimal(18,3)"), zero).alias("qtd_pendente"),
            F.coalesce(F.col("qtd_saldo_cancelado").cast("decimal(18,3)"), zero).alias("qtd_saldo_cancelado"),
            F.col("price_unit").cast("decimal(18,4)").alias("preco_unitario"),
            F.col("price_subtotal").cast("decimal(18,2)").alias("valor_subtotal"),
            F.col("price_tax").cast("decimal(18,2)").alias("valor_impostos"),
            F.col("price_total").cast("decimal(18,2)").alias("valor_total"),
            F.col("date_planned").alias("data_prevista_utc"),
            para_local("date_planned", fuso).alias("data_prevista_local"),
            dia_local("date_planned", fuso).alias("dia_previsto"),
            F.col("orderpoint_id").cast("bigint").alias("regra_reposicao_id"),
            F.col("state").alias("estado"),
            "fornecedor_id",
            "cd_id",
            "eh_confirmado",
            "data_aprovacao_local",
            *COLUNAS_RASTREIO,
        )
    )


@dp.materialized_view(
    name=f"{CAT}.silver.recebimento_compra",
    comment="Recebimentos de compra concluídos, com atraso em dias contra a data prevista da linha. 1 linha por movimento compra_recebida concluído.",
    table_properties=PROPRIEDADES,
)
@dp.expect("recebimento_com_item_de_compra", "item_compra_id IS NOT NULL AND pedido_compra_id IS NOT NULL")
def recebimento_compra():
    item = spark.read.table(f"{CAT}.silver.item_compra").select(
        F.col("item_compra_id").alias("_item_id"), "pedido_compra_id", "fornecedor_id", "dia_previsto",
        "data_aprovacao_local",
    )
    return (
        spark.read.table(f"{CAT}.silver.movimento_estoque")
        .filter("tipo_movimento = 'compra_recebida' AND afeta_estoque")
        .join(item, F.col("item_compra_id") == F.col("_item_id"), "left")
        .select(
            F.col("movimento_id").alias("recebimento_id"),
            "item_compra_id",
            "pedido_compra_id",
            "produto_id",
            "cd_id",
            "fornecedor_id",
            "quantidade",
            F.col("data_movimento_local").alias("data_recebimento_local"),
            F.col("dia_movimento").alias("dia_recebimento"),
            "dia_previsto",
            F.datediff(F.col("dia_movimento"), F.col("dia_previsto")).alias("dias_atraso"),
            "data_aprovacao_local",
            *COLUNAS_RASTREIO,
        )
    )
