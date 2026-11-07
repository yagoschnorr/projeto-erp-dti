from pyspark import pipelines as dp
from pyspark.sql import Window
from pyspark.sql import functions as F

from utilities.referencias import CDS
from utilities.transformacoes import COLUNAS_RASTREIO, chave_cidade, preparar, texto_pt

CAT = spark.conf.get("projeto_erp.catalogo")
FUSO_PADRAO = spark.conf.get("projeto_erp.fuso_padrao")
PROPRIEDADES = {"camada": "silver", "dominio": "cadastros", "contem_pii": "nao"}


def controle():
    return spark.read.table(f"{CAT}.silver.extracao")


@dp.materialized_view(name=f"{CAT}.silver.municipio",
                      comment="Municípios brasileiros da lista oficial do IBGE (versão mais recente). 1 linha por município.",
                      table_properties={**PROPRIEDADES, "dominio": "referencia"})
@dp.expect_all_or_fail({
    "uf_presente": "uf IS NOT NULL",
    "codigo_ibge_com_7_digitos": "municipio_id BETWEEN 1000000 AND 9999999",
})
def municipio():
    b = spark.read.table(f"{CAT}.bronze.ibge_municipio")
    maxima = b.agg(F.max("_versao").alias("_vmax"))
    w = Window.partitionBy("id").orderBy(F.col("_arquivo_modificado_em").desc(), F.col("_arquivo_origem").desc())
    uf = F.coalesce(F.col("microrregiao.mesorregiao.UF"), F.col("`regiao-imediata`.`regiao-intermediaria`.UF"))
    return (
        b.crossJoin(maxima).filter(F.col("_versao") == F.col("_vmax"))
        .withColumn("_rn", F.row_number().over(w)).filter("_rn = 1")
        .withColumn("_uf", uf)
        .select(
            F.col("id").cast("bigint").alias("municipio_id"),
            F.col("nome"),
            F.col("_uf.sigla").alias("uf"),
            F.col("_uf.nome").alias("uf_nome"),
            F.col("_uf.regiao.nome").alias("regiao"),
            chave_cidade("nome").alias("chave"),
            F.col("_versao").alias("versao_ibge"),
        )
    )


@dp.materialized_view(name=f"{CAT}.silver.uf", comment="Estados brasileiros do ERP. 1 linha por UF.",
                      table_properties=PROPRIEDADES)
@dp.expect_or_fail("sigla_presente", "sigla IS NOT NULL")
def uf():
    return preparar(spark.read.table(f"{CAT}.bronze.res_country_state"), controle()).select(
        F.col("id").cast("bigint").alias("uf_id"),
        F.col("code").alias("sigla"),
        F.col("name").alias("nome"),
        *COLUNAS_RASTREIO,
    )


@dp.materialized_view(name=f"{CAT}.silver.unidade_medida", comment="Unidades de medida. 1 linha por unidade.",
                      table_properties=PROPRIEDADES)
@dp.expect_or_fail("nome_presente", "nome IS NOT NULL")
def unidade_medida():
    return preparar(spark.read.table(f"{CAT}.bronze.uom_uom"), controle()).select(
        F.col("id").cast("bigint").alias("unidade_id"),
        texto_pt("name").alias("nome"),
        F.col("relative_factor").cast("decimal(18,6)").alias("fator_relativo"),
        F.col("rounding").cast("decimal(18,6)").alias("arredondamento"),
        F.col("active").alias("ativo"),
        *COLUNAS_RASTREIO,
    )


@dp.materialized_view(name=f"{CAT}.silver.categoria",
                      comment="Categorias de produto, com a seção (2º nível do caminho). 1 linha por categoria.",
                      table_properties=PROPRIEDADES)
@dp.expect_all_or_fail({
    "nome_presente": "nome IS NOT NULL",
    "secao_presente": "secao IS NOT NULL",
})
def categoria():
    partes = F.split(F.col("complete_name"), " / ")
    return preparar(spark.read.table(f"{CAT}.bronze.product_category"), controle()).select(
        F.col("id").cast("bigint").alias("categoria_id"),
        F.col("name").alias("nome"),
        F.col("complete_name").alias("caminho"),
        F.col("parent_id").cast("bigint").alias("categoria_pai_id"),
        F.size(F.filter(F.split(F.col("parent_path"), "/"), lambda x: x != "")).alias("nivel"),
        F.when(F.size(partes) >= 2, partes.getItem(1)).otherwise(F.col("complete_name")).alias("secao"),
        *COLUNAS_RASTREIO,
    )


@dp.materialized_view(name=f"{CAT}.silver.cd",
                      comment="Centros de distribuição, com município e fuso de operação. 1 linha por CD.",
                      table_properties=PROPRIEDADES)
@dp.expect("cd_configurado", "cd_configurado")
def cd():
    config = spark.createDataFrame(
        [(sigla, municipio_id, fuso) for sigla, (municipio_id, fuso) in CDS.items()],
        "_sigla string, municipio_id bigint, _fuso string",
    )
    m = spark.read.table(f"{CAT}.silver.municipio").select("municipio_id", F.col("nome").alias("cidade"), "uf")
    return (
        preparar(spark.read.table(f"{CAT}.bronze.stock_warehouse"), controle())
        .join(config, F.col("code") == F.col("_sigla"), "left")
        .join(m, "municipio_id", "left")
        .select(
            F.col("id").cast("bigint").alias("cd_id"),
            F.col("code").alias("sigla"),
            F.col("name").alias("nome"),
            F.col("lot_stock_id").cast("bigint").alias("local_estoque_id"),
            "municipio_id", "cidade", "uf",
            F.coalesce(F.col("_fuso"), F.lit(FUSO_PADRAO)).alias("fuso"),
            F.col("_sigla").isNotNull().alias("cd_configurado"),
            F.col("active").alias("ativo"),
            *COLUNAS_RASTREIO,
        )
    )


@dp.materialized_view(name=f"{CAT}.silver.local_estoque",
                      comment="Locais de estoque. O uso define a natureza: internal é estoque físico de um CD. 1 linha por local.",
                      table_properties=PROPRIEDADES)
@dp.expect_or_fail("cd_do_local_interno", "uso <> 'internal' OR cd_id IS NOT NULL")
def local_estoque():
    return preparar(spark.read.table(f"{CAT}.bronze.stock_location"), controle()).select(
        F.col("id").cast("bigint").alias("local_id"),
        F.col("name").alias("nome"),
        F.col("complete_name").alias("nome_completo"),
        F.col("usage").alias("uso"),
        F.col("location_id").cast("bigint").alias("local_pai_id"),
        F.col("warehouse_id").cast("bigint").alias("cd_id"),
        ((F.col("usage") == "inventory") & (F.col("name") == "Sucata")).alias("eh_sucata"),
        F.col("active").alias("ativo"),
        *COLUNAS_RASTREIO,
    )


@dp.materialized_view(name=f"{CAT}.silver.tipo_operacao",
                      comment="Tipos de operação de estoque (recebimento, entrega, transferência) de cada CD. 1 linha por tipo.",
                      table_properties=PROPRIEDADES)
@dp.expect("codigo_conhecido", "codigo IN ('incoming', 'outgoing', 'internal')")
def tipo_operacao():
    return preparar(spark.read.table(f"{CAT}.bronze.stock_picking_type"), controle()).select(
        F.col("id").cast("bigint").alias("tipo_operacao_id"),
        texto_pt("name").alias("nome"),
        F.col("code").alias("codigo"),
        F.col("warehouse_id").cast("bigint").alias("cd_id"),
        F.col("default_location_src_id").cast("bigint").alias("local_origem_padrao_id"),
        F.col("default_location_dest_id").cast("bigint").alias("local_destino_padrao_id"),
        F.col("active").alias("ativo"),
        *COLUNAS_RASTREIO,
    )


@dp.materialized_view(name=f"{CAT}.silver.condicao_pagamento",
                      comment="Condições de pagamento a fornecedores. 1 linha por condição.",
                      table_properties=PROPRIEDADES)
@dp.expect_or_fail("nome_presente", "nome IS NOT NULL")
def condicao_pagamento():
    return preparar(spark.read.table(f"{CAT}.bronze.account_payment_term"), controle()).select(
        F.col("id").cast("bigint").alias("condicao_pagamento_id"),
        texto_pt("name").alias("nome"),
        F.coalesce(texto_pt("note"), F.col("note")).alias("descricao"),
        F.col("active").alias("ativo"),
        *COLUNAS_RASTREIO,
    )
