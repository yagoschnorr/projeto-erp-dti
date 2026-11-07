from pyspark import pipelines as dp
from pyspark.sql import functions as F

from utilities.transformacoes import COLUNAS_RASTREIO, dia_local, para_local, preparar

CAT = spark.conf.get("projeto_erp.catalogo")
FUSO_PADRAO = spark.conf.get("projeto_erp.fuso_padrao")

PROPRIEDADES = {
    "camada": "silver", "dominio": "vendas", "contem_pii": "nao",
    "delta.feature.timestampNTZ": "supported",
}


def controle():
    return spark.read.table(f"{CAT}.silver.extracao")


@dp.materialized_view(
    name=f"{CAT}.silver.pedido_venda",
    comment="Pedidos de venda com cliente consolidado e datas no fuso do CD que atende. 1 linha por pedido.",
    table_properties=PROPRIEDADES,
)
@dp.expect_or_fail("cliente_mapeado", "cliente_id IS NOT NULL")
@dp.expect("confirmada_com_status_entrega", "NOT eh_venda_confirmada OR status_entrega IS NOT NULL")
@dp.expect("parceiro_com_papel_cliente", "parceiro_tem_papel_cliente")
def pedido_venda():
    mapa = spark.read.table(f"{CAT}.silver.mapa_cliente").select(
        F.col("parceiro_id").alias("_pid_mapa"), "cliente_id",
    )
    parceiro = spark.read.table(f"{CAT}.silver.parceiro").select(
        F.col("parceiro_id").alias("_pid"), F.col("eh_cliente_erp").alias("_eh_cliente_erp"),
    )
    cds = spark.read.table(f"{CAT}.silver.cd").select(F.col("cd_id").alias("_cd_id"), F.col("fuso").alias("_fuso_cd"))
    fuso = F.col("fuso")
    return (
        preparar(spark.read.table(f"{CAT}.bronze.sale_order"), controle())
        .join(mapa, F.col("partner_id") == F.col("_pid_mapa"), "left")
        .join(parceiro, F.col("partner_id") == F.col("_pid"), "left")
        .join(cds, F.col("warehouse_id") == F.col("_cd_id"), "left")
        .withColumn("fuso", F.coalesce(F.col("_fuso_cd"), F.lit(FUSO_PADRAO)))
        .select(
            F.col("id").cast("bigint").alias("pedido_venda_id"),
            F.col("name").alias("numero"),
            F.col("partner_id").cast("bigint").alias("parceiro_id"),
            "cliente_id",
            F.col("user_id").cast("bigint").alias("vendedor_id"),
            F.col("warehouse_id").cast("bigint").alias("cd_id"),
            "fuso",
            F.col("state").alias("estado"),
            (F.col("state") == "sale").alias("eh_venda_confirmada"),
            F.col("state").isin("draft", "sent").alias("eh_cotacao"),
            (F.col("state") == "cancel").alias("eh_cancelado"),
            F.col("date_order").alias("data_pedido_utc"),
            para_local("date_order", fuso).alias("data_pedido_local"),
            dia_local("date_order", fuso).alias("dia_pedido"),
            F.col("commitment_date").alias("data_compromisso_utc"),
            para_local("commitment_date", fuso).alias("data_compromisso_local"),
            F.col("x_studio_canal_venda").alias("canal_venda"),
            F.col("delivery_status").alias("status_entrega"),
            F.col("invoice_status").alias("status_faturamento"),
            F.col("amount_untaxed").cast("decimal(18,2)").alias("valor_sem_impostos"),
            F.col("amount_tax").cast("decimal(18,2)").alias("valor_impostos"),
            F.col("amount_total").cast("decimal(18,2)").alias("valor_total"),
            F.coalesce(F.col("_eh_cliente_erp"), F.lit(False)).alias("parceiro_tem_papel_cliente"),
            F.col("create_date").alias("criado_em_utc"),
            F.col("write_date").alias("atualizado_em_utc"),
            *COLUNAS_RASTREIO,
        )
    )


@dp.materialized_view(
    name=f"{CAT}.silver.item_venda",
    comment="Itens de venda (produto ou serviço), com dados do pedido copiados para a gold. 1 linha por linha de produto. Linhas de observação e seção (display_type preenchido) ficam fora.",
    table_properties=PROPRIEDADES,
)
@dp.expect_all_or_fail({
    "produto_presente": "produto_id IS NOT NULL",
    "pedido_presente": "pedido_venda_id IS NOT NULL",
})
@dp.expect("entregue_ate_o_pedido", "qtd_nao_entregue >= 0")
def item_venda():
    pedido = spark.read.table(f"{CAT}.silver.pedido_venda").select(
        F.col("pedido_venda_id").alias("_pedido_id"), "eh_venda_confirmada", "cliente_id", "cd_id", "dia_pedido",
    )
    produto = spark.read.table(f"{CAT}.silver.produto").select(
        F.col("produto_id").alias("_produto_id"), F.col("eh_servico").alias("_eh_servico"),
    )
    pedida = F.col("product_uom_qty").cast("decimal(18,3)")
    entregue = F.col("qty_delivered").cast("decimal(18,3)")
    eh_servico = F.coalesce(F.col("_eh_servico"), F.lit(False))
    return (
        preparar(spark.read.table(f"{CAT}.bronze.sale_order_line"), controle())
        .filter(F.col("display_type").isNull())
        .join(pedido, F.col("order_id") == F.col("_pedido_id"), "left")
        .join(produto, F.col("product_id") == F.col("_produto_id"), "left")
        .select(
            F.col("id").cast("bigint").alias("item_venda_id"),
            F.col("order_id").cast("bigint").alias("pedido_venda_id"),
            F.col("product_id").cast("bigint").alias("produto_id"),
            F.col("name").alias("descricao"),
            pedida.alias("qtd_pedida"),
            entregue.alias("qtd_entregue"),
            F.col("qty_invoiced").cast("decimal(18,3)").alias("qtd_faturada"),
            (pedida - entregue).alias("qtd_nao_entregue"),
            F.col("price_unit").cast("decimal(18,4)").alias("preco_unitario"),
            F.col("discount").cast("decimal(9,4)").alias("desconto_pct"),
            F.col("price_subtotal").cast("decimal(18,2)").alias("valor_subtotal"),
            F.col("price_tax").cast("decimal(18,2)").alias("valor_impostos"),
            F.col("price_total").cast("decimal(18,2)").alias("valor_total"),
            F.col("state").alias("estado"),
            eh_servico.alias("eh_servico"),
            ((F.col("price_unit") == 0) & ~eh_servico).alias("eh_bonificacao"),
            "eh_venda_confirmada",
            "cliente_id",
            "cd_id",
            "dia_pedido",
            *COLUNAS_RASTREIO,
        )
    )
