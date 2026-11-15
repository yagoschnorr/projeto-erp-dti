from pyspark.sql import DataFrame, Window
from pyspark.sql import functions as F

from utilities.parametros_gold import (
    EVENTO_INDICE_MEDIO,
    EVENTO_INDICE_MINIMO,
    EVENTO_MIN_CATEGORIAS,
    EVENTO_MIN_OCORRENCIAS,
    SEMANAS_RELATIVAS,
)

SEMANA_INICIO = min(SEMANAS_RELATIVAS) * 7 - 7
SEMANA_FIM = max(SEMANAS_RELATIVAS) * 7 - 1
BASE_FATOR_INICIO = -77
BASE_FATOR_FIM = -22


def _um_valor(spark, valor, nome):
    if isinstance(valor, DataFrame):
        return valor.select(F.col(valor.columns[0]).cast("date").alias(nome))
    return spark.range(1).select(F.to_date(F.lit(valor)).alias(nome))


def _chaves_em_comum(chaves, ocorrencias):
    return [c for c in chaves if c in ocorrencias.columns]


def serie_densa(df, chaves, medidas, inicio, fim):
    spark = df.sparkSession
    limites = _um_valor(spark, inicio, "_inicio").crossJoin(_um_valor(spark, fim, "_fim"))
    dias = limites.select(F.explode(F.sequence("_inicio", "_fim")).alias("dia"))
    combinacoes = df.select(*chaves).distinct()
    reais = df.groupBy(*chaves, "dia").agg(*[F.sum(m).alias(m) for m in medidas])
    return (
        combinacoes.crossJoin(dias)
        .join(reais, [*chaves, "dia"], "left")
        .select(*chaves, "dia", *[F.coalesce(F.col(m), F.lit(0)).alias(m) for m in medidas])
    )


def janelas_ocorrencia(ocorrencias):
    e = F.col("data_central")
    return (
        ocorrencias
        .withColumn("janela_ini", F.date_sub(e, 14))
        .withColumn("janela_fim", F.date_sub(e, 1))
        .withColumn("base_ini", F.date_sub(e, 70))
        .withColumn("base_fim", F.date_sub(e, 15))
        .withColumn("base_fator_ini", F.date_sub(e, -BASE_FATOR_INICIO))
        .withColumn("base_fator_fim", F.date_sub(e, -BASE_FATOR_FIM))
        .withColumn("disponivel_em", F.date_add(e, 7))
    )


def ocorrencias_elegiveis(ocorrencias, referencia, primeiro_dia):
    spark = ocorrencias.sparkSession
    return (
        ocorrencias
        .crossJoin(_um_valor(spark, referencia, "_referencia"))
        .crossJoin(_um_valor(spark, primeiro_dia, "_primeiro_dia"))
        .filter(
            (F.date_add("data_central", 7) <= F.col("_referencia"))
            & (F.date_sub("data_central", -BASE_FATOR_INICIO) >= F.col("_primeiro_dia"))
        )
        .drop("_referencia", "_primeiro_dia")
    )


def indice_14d(serie, ocorrencias, chaves, medida="qtd_pedida"):
    juntas = _chaves_em_comum(chaves, ocorrencias)
    janelas = janelas_ocorrencia(ocorrencias).select(
        *juntas, "evento_codigo", "data_central", "janela_ini", "janela_fim", "base_ini", "base_fim"
    )
    na_janela = F.col("dia").between(F.col("janela_ini"), F.col("janela_fim"))
    na_base = F.col("dia").between(F.col("base_ini"), F.col("base_fim"))
    return (
        serie.join(janelas, juntas)
        .filter(na_janela | na_base)
        .groupBy(*chaves, "evento_codigo", "data_central")
        .agg(
            F.avg(F.when(na_janela, F.col(medida))).alias("media_janela"),
            F.avg(F.when(na_base, F.col(medida))).alias("media_base"),
        )
        .withColumn(
            "indice_14d",
            F.when(F.col("media_base") > 0, F.col("media_janela") / F.col("media_base")),
        )
    )


def efeito_confirmado(
    indices,
    chaves,
    minimo=EVENTO_INDICE_MINIMO,
    media=EVENTO_INDICE_MEDIO,
    min_ocorrencias=EVENTO_MIN_OCORRENCIAS,
):
    return (
        indices.groupBy(*chaves)
        .agg(
            F.count("*").alias("ocorrencias"),
            F.avg("indice_14d").alias("indice_14d_medio"),
            F.min("indice_14d").alias("indice_14d_minimo"),
            F.count_if(F.col("indice_14d") >= minimo).alias("_acima_do_minimo"),
        )
        .withColumn(
            "efeito_confirmado",
            F.coalesce(
                (F.col("ocorrencias") >= min_ocorrencias)
                & (F.col("_acima_do_minimo") == F.col("ocorrencias"))
                & (F.col("indice_14d_medio") >= media),
                F.lit(False),
            ),
        )
        .drop("_acima_do_minimo")
    )


def perfil_semanal(serie, ocorrencias, chaves, medida="qtd_pedida"):
    juntas = _chaves_em_comum(chaves, ocorrencias)
    base_do_evento = [*chaves, "evento_codigo", "data_central"]
    dias = (
        serie.join(ocorrencias.select(*juntas, "evento_codigo", "data_central"), juntas)
        .withColumn("_deslocamento", F.datediff("dia", "data_central"))
    )
    base = (
        dias.filter(F.col("_deslocamento").between(BASE_FATOR_INICIO, BASE_FATOR_FIM))
        .groupBy(*base_do_evento)
        .agg(F.avg(medida).alias("media_base"))
    )
    semanas = (
        dias.filter(F.col("_deslocamento").between(SEMANA_INICIO, SEMANA_FIM))
        .withColumn("semana_relativa", (F.floor(F.col("_deslocamento") / 7) + 1).cast("int"))
        .groupBy(*base_do_evento, "semana_relativa")
        .agg(F.avg(medida).alias("media_semana"))
    )
    return semanas.join(base, base_do_evento).withColumn(
        "razao",
        F.when(F.col("media_base") > 0, F.col("media_semana") / F.col("media_base")).otherwise(F.lit(1)),
    )


def versoes_fator(perfis, indices, chaves, alvo):
    grupo = [*chaves, "evento_codigo"]
    versoes = indices.select(*grupo, F.col("data_central").alias("_versao")).distinct()

    fatores = (
        perfis.join(versoes, grupo)
        .filter(F.col("data_central") <= F.col("_versao"))
        .groupBy(*grupo, "_versao", "semana_relativa")
        .agg(F.avg("razao").alias("fator"), F.count_distinct("data_central").alias("ocorrencias"))
    )

    confirmados = efeito_confirmado(
        indices.join(versoes, grupo).filter(F.col("data_central") <= F.col("_versao")),
        [*grupo, "_versao"],
    ).select(*grupo, "_versao", "indice_14d_medio", "indice_14d_minimo", "efeito_confirmado")

    ativos = (
        confirmados.groupBy(*alvo, "evento_codigo", "_versao")
        .agg(F.count_if("efeito_confirmado").alias("_categorias_confirmadas"))
        .withColumn("evento_ativo", F.col("_categorias_confirmadas") >= EVENTO_MIN_CATEGORIAS)
        .select(*alvo, "evento_codigo", "_versao", "evento_ativo")
    )

    ordem = Window.partitionBy(*grupo, "semana_relativa").orderBy("_versao")
    return (
        fatores.join(confirmados, [*grupo, "_versao"])
        .join(ativos, [*alvo, "evento_codigo", "_versao"])
        .withColumn("valido_desde", F.date_add("_versao", 7))
        .withColumn("valido_ate", F.date_sub(F.lead("valido_desde", 1).over(ordem), 1))
        .drop("_versao")
    )


def fator_diario(datas_foto, versoes, ocorrencias):
    fotos = datas_foto.select("uf", "categoria_id", "data_foto").distinct()
    dias = fotos.withColumn(
        "dia", F.explode(F.sequence(F.date_sub("data_foto", 27), F.date_add("data_foto", 28)))
    )
    vigentes = versoes.filter("evento_ativo").select(
        "uf",
        "categoria_id",
        "evento_codigo",
        "semana_relativa",
        "valido_desde",
        "valido_ate",
        F.col("fator").alias("f"),
    )
    candidatos = (
        dias.join(ocorrencias.select("uf", "evento_codigo", "data_central"), "uf")
        .withColumn("_deslocamento", F.datediff("dia", "data_central"))
        .filter(F.col("_deslocamento").between(SEMANA_INICIO, SEMANA_FIM))
        .withColumn("semana_relativa", (F.floor(F.col("_deslocamento") / 7) + 1).cast("int"))
        .join(vigentes, ["uf", "categoria_id", "evento_codigo", "semana_relativa"])
        .filter(
            (F.col("data_foto") >= F.col("valido_desde"))
            & (F.col("valido_ate").isNull() | (F.col("data_foto") <= F.col("valido_ate")))
        )
    )
    ordem = Window.partitionBy("uf", "categoria_id", "data_foto", "dia").orderBy(
        F.abs(F.col("f") - 1).desc(), F.col("evento_codigo").asc()
    )
    escolhidos = (
        candidatos.withColumn("_posicao", F.row_number().over(ordem))
        .filter("_posicao = 1")
        .select("uf", "categoria_id", "data_foto", "dia", "f", "evento_codigo")
    )
    return (
        dias.select("uf", "categoria_id", "data_foto", "dia")
        .join(escolhidos, ["uf", "categoria_id", "data_foto", "dia"], "left")
        .withColumn("f", F.coalesce(F.col("f"), F.lit(1)))
    )
