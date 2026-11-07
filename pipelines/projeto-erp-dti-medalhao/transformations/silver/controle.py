from pyspark import pipelines as dp
from pyspark.sql import Window
from pyspark.sql import functions as F

CAT = spark.conf.get("projeto_erp.catalogo")
DATA_REFERENCIA = spark.conf.get("projeto_erp.data_referencia")

PROPRIEDADES = {"camada": "silver", "dominio": "controle", "contem_pii": "nao"}


@dp.materialized_view(
    name=f"{CAT}.silver.extracao",
    comment="Entregas do ERP recebidas. 1 linha por pasta extracao=AAAA-MM-DD, lida do manifesto.json.",
    table_properties=PROPRIEDADES,
)
@dp.expect_all_or_fail({
    "tipo_valido": "tipo IN ('completa', 'incremental')",
    "data_corte_igual_a_pasta": "data_corte = to_date(_extracao)",
})
def extracao():
    w = Window.partitionBy("_extracao").orderBy(F.col("_arquivo_modificado_em").desc(), F.col("_arquivo_origem").desc())
    return (
        spark.read.table(f"{CAT}.bronze.manifesto_extracao")
        .withColumn("_rn", F.row_number().over(w))
        .filter("_rn = 1")
        .select(
            "_extracao",
            F.to_date("data_corte").alias("data_corte"),
            F.lower(F.trim("tipo")).alias("tipo"),
            "observacao",
            "_arquivo_origem",
        )
    )


@dp.materialized_view(
    name=f"{CAT}.silver.parametros_execucao",
    comment="Parâmetros desta execução, 1 linha: data de referência (o 'hoje' das métricas) e extrações em uso.",
    table_properties=PROPRIEDADES,
)
@dp.expect_or_fail("ha_entrega_completa", "extracao_base IS NOT NULL")
def parametros_execucao():
    e = spark.read.table(f"{CAT}.silver.extracao")
    resumo = e.agg(
        F.max("_extracao").alias("extracao_mais_recente"),
        F.max(F.when(F.col("tipo") == "completa", F.col("_extracao"))).alias("extracao_base"),
        F.max("data_corte").alias("_corte_mais_recente"),
    )
    referencia = (
        F.col("_corte_mais_recente") if DATA_REFERENCIA == "auto" else F.to_date(F.lit(DATA_REFERENCIA))
    )
    return resumo.select(
        referencia.alias("data_referencia"),
        F.lit(DATA_REFERENCIA == "auto").alias("referencia_automatica"),
        "extracao_mais_recente",
        "extracao_base",
    )
