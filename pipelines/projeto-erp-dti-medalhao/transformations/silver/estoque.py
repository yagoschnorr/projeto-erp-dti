from pyspark import pipelines as dp
from pyspark.sql import functions as F

from utilities.transformacoes import COLUNAS_RASTREIO, dia_local, para_local, preparar

CAT = spark.conf.get("projeto_erp.catalogo")
FUSO_PADRAO = spark.conf.get("projeto_erp.fuso_padrao")
INICIO = spark.conf.get("projeto_erp.inicio_operacao")
ESTADOS_PENDENTES = ["assigned", "confirmed", "partially_available"]

PROPRIEDADES = {
    "camada": "silver", "dominio": "estoque", "contem_pii": "nao",
    "delta.feature.timestampNTZ": "supported",
}


def controle():
    return spark.read.table(f"{CAT}.silver.extracao")


@dp.temporary_view()
def movimento_estoque_base():
    return preparar(spark.read.table(f"{CAT}.bronze.stock_move"), controle())


@dp.materialized_view(
    name=f"{CAT}.silver.movimento_estoque",
    comment="Movimentações de estoque limpas, 1 linha por movimento. Só estado done altera o estoque. Datas impossíveis corrigidas pela write_date (data_corrigida).",
    table_properties=PROPRIEDADES,
)
@dp.expect_all_or_drop({
    "quantidade_nao_negativa": "quantidade >= 0",
    "quantidade_demandada_nao_negativa": "quantidade_demandada >= 0",
    "produto_presente": "produto_id IS NOT NULL",
})
@dp.expect_all_or_fail({
    "tipo_classificado": "tipo_movimento IS NOT NULL",
    "data_concluida_no_periodo": f"NOT afeta_estoque OR dia_movimento BETWEEN DATE'{INICIO}' AND data_corte",
})
def movimento_estoque():
    loc = spark.read.table(f"{CAT}.silver.local_estoque")
    lo = loc.select(
        F.col("local_id").alias("_lo_id"), F.col("uso").alias("uso_origem"), F.col("cd_id").alias("cd_origem_id"),
    )
    ld = loc.select(
        F.col("local_id").alias("_ld_id"), F.col("uso").alias("uso_destino"),
        F.col("cd_id").alias("cd_destino_id"), F.col("eh_sucata").alias("_destino_sucata"),
    )
    cds = spark.read.table(f"{CAT}.silver.cd").select(F.col("cd_id").alias("_cd_fuso"), F.col("fuso").alias("_fuso_cd"))
    corte = spark.read.table(f"{CAT}.silver.parametros_execucao").select(
        F.to_date("extracao_mais_recente").alias("data_corte")
    )
    m = (
        spark.read.table("movimento_estoque_base")
        .join(lo, F.col("location_id") == F.col("_lo_id"), "left")
        .join(ld, F.col("location_dest_id") == F.col("_ld_id"), "left")
        .withColumn("_cd", F.coalesce("cd_destino_id", "cd_origem_id"))
        .join(cds, F.col("_cd") == F.col("_cd_fuso"), "left")
        .withColumn("_fuso", F.coalesce(F.col("_fuso_cd"), F.lit(FUSO_PADRAO)))
        .crossJoin(corte)
    )

    o, d = F.col("uso_origem"), F.col("uso_destino")
    tipo = (
        F.when((o == "supplier") & (d == "internal"), "compra_recebida")
        .when((o == "internal") & (d == "customer"), "venda_entregue")
        .when((o == "customer") & (d == "internal"), "devolucao_cliente")
        .when((o == "inventory") & (d == "internal"), "ajuste_entrada")
        .when((o == "internal") & F.col("_destino_sucata"), "perda_sucata")
        .when((o == "internal") & (d == "inventory"), "ajuste_saida")
        .when((o == "internal") & (d == "supplier"), "devolucao_fornecedor")
        .when((o == "internal") & (d == "internal"), "transferencia")
    )

    concluido = F.col("state") == "done"
    fuso = F.col("_fuso")
    dia_original = dia_local("date", fuso)
    limite_superior = F.when(concluido, F.col("data_corte")).otherwise(F.date_add(F.col("data_corte"), 365))
    data_ruim = ~dia_original.between(F.to_date(F.lit(INICIO)), limite_superior)
    data_certa = F.when(data_ruim, F.col("write_date")).otherwise(F.col("date"))

    return (
        m.withColumn("_data", data_certa)
        .select(
            F.col("id").cast("bigint").alias("movimento_id"),
            F.col("product_id").cast("bigint").alias("produto_id"),
            F.col("quantity").cast("decimal(18,3)").alias("quantidade"),
            F.col("product_uom_qty").cast("decimal(18,3)").alias("quantidade_demandada"),
            F.col("state").alias("estado"),
            concluido.alias("afeta_estoque"),
            F.col("state").isin(ESTADOS_PENDENTES).alias("eh_pendente"),
            tipo.alias("tipo_movimento"),
            F.col("location_id").cast("bigint").alias("local_origem_id"),
            F.col("location_dest_id").cast("bigint").alias("local_destino_id"),
            "uso_origem",
            "uso_destino",
            F.col("cd_origem_id").cast("bigint").alias("cd_origem_id"),
            F.col("cd_destino_id").cast("bigint").alias("cd_destino_id"),
            F.col("_cd").cast("bigint").alias("cd_id"),
            F.col("_fuso").alias("fuso"),
            F.col("_data").alias("data_movimento_utc"),
            para_local("_data", fuso).alias("data_movimento_local"),
            dia_local("_data", fuso).alias("dia_movimento"),
            F.coalesce(data_ruim, F.lit(False)).alias("data_corrigida"),
            F.col("date_deadline").alias("data_prazo_utc"),
            F.col("reference").alias("referencia"),
            F.col("origin").alias("documento_origem"),
            F.col("picking_type_id").cast("bigint").alias("tipo_operacao_id"),
            F.col("sale_line_id").cast("bigint").alias("item_venda_id"),
            F.col("purchase_line_id").cast("bigint").alias("item_compra_id"),
            F.col("is_inventory").alias("eh_inventario"),
            F.col("price_unit").cast("decimal(18,4)").alias("preco_unitario"),
            "data_corte",
            *COLUNAS_RASTREIO,
        )
    )


@dp.materialized_view(
    name=f"{CAT}.ops.quarentena_movimento_estoque",
    comment="Movimentos de estoque barrados na silver, com o motivo. 1 linha por movimento barrado. Todos têm um gêmeo correto no mesmo documento.",
    table_properties={**PROPRIEDADES, "camada": "ops"},
)
def quarentena_movimento_estoque():
    negativa = F.col("quantity").cast("decimal(18,3)") < 0
    sem_produto = F.col("product_id").isNull()
    demanda_negativa = F.col("product_uom_qty").cast("decimal(18,3)") < 0
    return (
        spark.read.table("movimento_estoque_base")
        .filter(negativa | sem_produto | demanda_negativa)
        .withColumn(
            "motivo",
            F.when(negativa, "quantidade_negativa")
            .when(sem_produto, "produto_nulo")
            .otherwise("quantidade_demandada_negativa"),
        )
    )


@dp.materialized_view(
    name=f"{CAT}.silver.razao_estoque",
    comment="Razão de estoque: 1 linha por movimento concluído e CD afetado, com quantidade positiva na entrada e negativa na saída.",
    table_properties=PROPRIEDADES,
)
@dp.expect_or_fail("local_interno_presente", "local_id IS NOT NULL AND cd_id IS NOT NULL")
def razao_estoque():
    m = spark.read.table(f"{CAT}.silver.movimento_estoque").filter("afeta_estoque")
    comuns = [
        "movimento_id", "produto_id", "tipo_movimento", "dia_movimento", "data_movimento_local",
        "item_venda_id", "item_compra_id",
    ]
    entradas = m.filter("uso_destino = 'internal'").select(
        *comuns, F.col("local_destino_id").alias("local_id"), F.col("cd_destino_id").alias("cd_id"),
        F.col("quantidade").alias("quantidade_sinalizada"),
    )
    saidas = m.filter("uso_origem = 'internal'").select(
        *comuns, F.col("local_origem_id").alias("local_id"), F.col("cd_origem_id").alias("cd_id"),
        (-F.col("quantidade")).alias("quantidade_sinalizada"),
    )
    return entradas.unionByName(saidas)


@dp.materialized_view(
    name=f"{CAT}.silver.saldo_estoque",
    comment="Saldo atual do ERP (stock_quant da entrega mais recente). 1 linha por produto x local. Produto sem linha tem estoque zero.",
    table_properties=PROPRIEDADES,
)
@dp.expect_all_or_fail({
    "produto_presente": "produto_id IS NOT NULL",
    "local_conhecido": "uso IS NOT NULL",
})
@dp.expect("saldo_em_local_interno", "uso = 'internal' AND cd_id IS NOT NULL")
def saldo_estoque():
    loc = spark.read.table(f"{CAT}.silver.local_estoque").select(
        F.col("local_id").alias("_local_id"), "uso", "cd_id",
    )
    return (
        preparar(spark.read.table(f"{CAT}.bronze.stock_quant"), controle(), modo="snapshot")
        .join(loc, F.col("location_id") == F.col("_local_id"), "left")
        .select(
            F.col("product_id").cast("bigint").alias("produto_id"),
            F.col("location_id").cast("bigint").alias("local_id"),
            "uso",
            "cd_id",
            F.col("quantity").cast("decimal(18,3)").alias("estoque_fisico"),
            F.col("reserved_quantity").cast("decimal(18,3)").alias("estoque_reservado"),
            (F.col("quantity").cast("decimal(18,3)") - F.col("reserved_quantity").cast("decimal(18,3)"))
            .alias("estoque_disponivel"),
            F.col("in_date").alias("entrada_em_utc"),
            F.col("inventory_date").alias("data_inventario"),
            F.col("write_date").alias("atualizado_em_utc"),
            *COLUNAS_RASTREIO,
        )
    )


@dp.materialized_view(
    name=f"{CAT}.silver.regra_reposicao",
    comment="Regras de reposição (estoque mínimo e máximo) por produto e CD. 1 linha por regra.",
    table_properties=PROPRIEDADES,
)
@dp.expect_all_or_fail({
    "produto_presente": "produto_id IS NOT NULL",
    "cd_presente": "cd_id IS NOT NULL",
})
@dp.expect("minimo_ate_maximo", "estoque_minimo <= estoque_maximo")
def regra_reposicao():
    return preparar(spark.read.table(f"{CAT}.bronze.stock_warehouse_orderpoint"), controle()).select(
        F.col("id").cast("bigint").alias("regra_id"),
        F.col("product_id").cast("bigint").alias("produto_id"),
        F.col("warehouse_id").cast("bigint").alias("cd_id"),
        F.col("location_id").cast("bigint").alias("local_id"),
        F.col("product_min_qty").cast("decimal(18,3)").alias("estoque_minimo"),
        F.col("product_max_qty").cast("decimal(18,3)").alias("estoque_maximo"),
        F.col("qty_multiple").cast("decimal(18,3)").alias("multiplo_compra"),
        F.col("trigger").alias("gatilho"),
        F.col("active").alias("ativo"),
        F.col("create_date").alias("criado_em_utc"),
        F.col("write_date").alias("revisada_em_utc"),
        *COLUNAS_RASTREIO,
    )
