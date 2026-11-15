from pyspark import pipelines as dp
from pyspark.sql import Window
from pyspark.sql import functions as F

CAT = spark.conf.get("projeto_erp.catalogo")
PROPRIEDADES = {"camada": "silver", "dominio": "referencia", "contem_pii": "nao"}


def versao_mais_recente(tabela, chave):
    b = spark.read.table(f"{CAT}.bronze.{tabela}")
    maxima = b.agg(F.max("_versao").alias("_vmax"))
    w = Window.partitionBy(*chave).orderBy(F.col("_arquivo_modificado_em").desc(), F.col("_arquivo_origem").desc())
    return (
        b.crossJoin(maxima).filter(F.col("_versao") == F.col("_vmax"))
        .withColumn("_rn", F.row_number().over(w)).filter("_rn = 1")
    )


@dp.materialized_view(
    name=f"{CAT}.silver.feriado",
    comment="Feriados da versão mais recente do calendário de referência. 1 linha por data e UF; uf nula é feriado nacional.",
    table_properties=PROPRIEDADES,
)
@dp.expect_or_fail("dia_presente", "dia IS NOT NULL")
def feriado():
    return (
        versao_mais_recente("feriado", [F.col("data"), F.coalesce(F.col("uf"), F.lit(""))])
        .select(
            F.to_date("data").alias("dia"),
            F.trim("nome").alias("nome"),
            F.upper(F.trim("uf")).alias("uf"),
            F.col("_versao").alias("versao_calendario"),
        )
    )


@dp.materialized_view(
    name=f"{CAT}.silver.evento_regional",
    comment="Eventos da versão mais recente do calendário de referência. 1 linha por evento e ano; a abrangência diz se vale para o país, uma UF ou um CD.",
    table_properties=PROPRIEDADES,
)
@dp.expect_all_or_fail({
    "data_central_presente": "data_central IS NOT NULL",
    "abrangencia_valida": "abrangencia IN ('nacional', 'uf', 'cd')",
    "confianca_data_valida": "confianca_data IN ('confirmada', 'aproximada', 'a_confirmar')",
    "uf_presente_em_evento_de_uf": "abrangencia <> 'uf' OR uf IS NOT NULL",
    "cd_presente_em_evento_de_cd": "abrangencia <> 'cd' OR cd_sigla IS NOT NULL",
    "ano_igual_ao_da_data": "ano = year(data_central)",
})
def evento_regional():
    return (
        versao_mais_recente("evento_regional", ["evento_codigo", "ano"])
        .select(
            F.trim("evento_codigo").alias("evento_codigo"),
            F.trim("nome").alias("nome"),
            F.trim("tipo").alias("tipo"),
            F.lower(F.trim("abrangencia")).alias("abrangencia"),
            F.upper(F.trim("uf")).alias("uf"),
            F.upper(F.trim("cd_sigla")).alias("cd_sigla"),
            "ano",
            F.to_date("data_central").alias("data_central"),
            F.lower(F.trim("confianca_data")).alias("confianca_data"),
            F.trim("fonte").alias("fonte"),
            F.col("_versao").alias("versao_calendario"),
        )
    )
