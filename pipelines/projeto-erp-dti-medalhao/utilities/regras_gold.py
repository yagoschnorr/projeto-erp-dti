from pyspark.sql import DataFrame, Window
from pyspark.sql import functions as F

from utilities.parametros_gold import (
    FATOR_MINIMO_NO_MOTIVO,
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
        .select("uf", "categoria_id", "data_foto", "dia", "f", "evento_codigo", "data_central")
    )
    return (
        dias.select("uf", "categoria_id", "data_foto", "dia")
        .join(escolhidos, ["uf", "categoria_id", "data_foto", "dia"], "left")
        .withColumn("f", F.coalesce(F.col("f"), F.lit(1)))
    )


def demanda_base(fotos, serie, fatores, medida="qtd_pedida"):
    chaves = ["produto_id", "cd_id", "data_foto"]
    janela = (
        serie.join(fotos.select(*chaves), ["produto_id", "cd_id"])
        .filter(F.col("dia").between(F.date_sub("data_foto", 90), F.col("data_foto")))
    )
    somas = janela.groupBy(*chaves).agg(
        F.sum(F.when(F.col("dia") >= F.date_sub("data_foto", 27), F.col(medida))).alias("_demanda_28d"),
        F.sum(F.col(medida)).alias("_demanda_91d"),
        F.sum(F.col(medida) * F.col(medida)).alias("_soma_quadrados"),
    )
    soma_f = (
        fatores.filter(F.col("dia") <= F.col("data_foto"))
        .groupBy("uf", "categoria_id", "data_foto")
        .agg(F.sum("f").alias("soma_f_28d"))
    )
    base = (
        fotos.select(*chaves, "uf", "categoria_id")
        .join(somas, chaves, "left")
        .join(soma_f, ["uf", "categoria_id", "data_foto"], "left")
        .withColumn("demanda_28d", F.coalesce(F.col("_demanda_28d"), F.lit(0)))
        .withColumn("demanda_91d", F.coalesce(F.col("_demanda_91d"), F.lit(0)))
        .withColumn("_soma_quadrados", F.coalesce(F.col("_soma_quadrados"), F.lit(0)))
    )
    return base.select(
        *chaves,
        "demanda_28d",
        "demanda_91d",
        (F.col("demanda_28d") / 28).alias("demanda_media_dia_28d"),
        (F.col("demanda_91d") / 91).alias("demanda_media_dia_91d"),
        F.sqrt(
            F.greatest(
                (F.col("_soma_quadrados") - F.col("demanda_91d") * F.col("demanda_91d") / 91) / 90,
                F.lit(0),
            )
        ).alias("desvio_dia_91d"),
        "soma_f_28d",
        F.when(F.col("soma_f_28d") > 0, F.col("demanda_28d") / F.col("soma_f_28d"))
        .otherwise(F.col("demanda_28d") / 28)
        .alias("demanda_base_dia"),
    )


def projetar_estoque(fotos, demanda, chegadas, fatores):
    chaves = ["produto_id", "cd_id", "data_foto"]
    chegadas_do_dia = chegadas.groupBy(*chaves, F.col("chegada").alias("dia")).agg(F.sum("qtd").alias("_chegada"))
    dias = (
        fotos.select(*chaves, "uf", "categoria_id", "estoque_disponivel")
        .join(demanda.select(*chaves, "demanda_base_dia"), chaves)
        .withColumn("dia", F.explode(F.sequence(F.date_add("data_foto", 1), F.date_add("data_foto", 28))))
        .join(
            fatores.select("uf", "categoria_id", "data_foto", "dia", "f", "evento_codigo", "data_central"),
            ["uf", "categoria_id", "data_foto", "dia"],
            "left",
        )
        .join(chegadas_do_dia, [*chaves, "dia"], "left")
        .withColumn("_deslocamento", F.datediff("dia", "data_foto"))
        .withColumn("_semana", F.floor((F.col("_deslocamento") - 1) / 7) + 1)
        .withColumn("demanda_dia", F.col("demanda_base_dia") * F.col("f"))
        .withColumn("_variacao", F.coalesce(F.col("_chegada"), F.lit(0)) - F.col("demanda_dia"))
    )
    acumulado = (
        Window.partitionBy(*chaves)
        .orderBy("dia")
        .rowsBetween(Window.unboundedPreceding, Window.currentRow)
    )
    dias = dias.withColumn(
        "estoque_projetado", F.col("estoque_disponivel") + F.sum("_variacao").over(acumulado)
    )
    semanas = (1, 2, 3, 4)
    resumo = dias.groupBy(*chaves).agg(
        F.min("estoque_projetado").alias("min_estoque_projetado"),
        F.min(F.when(F.col("estoque_projetado") < 0, F.col("dia"))).alias("data_prevista_ruptura"),
        F.avg("demanda_dia").alias("demanda_media_dia_horizonte"),
        *[
            F.max(F.when(F.col("_deslocamento") == 7 * s, F.col("estoque_projetado"))).alias(
                f"estoque_projetado_semana_{s}"
            )
            for s in semanas
        ],
        *[F.avg(F.when(F.col("_semana") == s, F.col("f"))).alias(f"fator_semana_{s}") for s in semanas],
        *[
            F.sum(F.when(F.col("_semana") == s, F.col("demanda_dia"))).alias(f"demanda_projetada_semana_{s}")
            for s in semanas
        ],
    )
    ordem_pico = Window.partitionBy(*chaves).orderBy(
        F.abs(F.col("f") - 1).desc(), F.col("evento_codigo").asc(), F.col("dia").asc()
    )
    pico = (
        dias.filter(F.col("evento_codigo").isNotNull())
        .withColumn("_posicao", F.row_number().over(ordem_pico))
        .filter("_posicao = 1")
        .select(
            *chaves,
            F.col("evento_codigo"),
            F.col("data_central").alias("data_evento"),
            F.col("f").alias("fator_pico"),
        )
    )
    return resumo.join(pico, chaves, "left").withColumn(
        "dias_ate_ruptura", F.datediff("data_prevista_ruptura", "data_foto")
    )


def classificar(projecao):
    sem_giro = F.col("demanda_91d") <= 0
    critico = (
        ((F.col("estoque_disponivel") <= 0) & (F.col("demanda_28d") > 0))
        | (F.col("dias_ate_ruptura") <= 7)
    )
    alto = F.col("dias_ate_ruptura").between(8, 21)
    abaixo_do_ponto_de_pedido = (
        F.col("tem_regra_reposicao")
        & (F.col("estoque_disponivel") < F.col("ponto_pedido_erp"))
        & (F.col("qtd_a_receber") <= 0)
    )
    medio = F.col("dias_ate_ruptura").between(22, 28) | abaixo_do_ponto_de_pedido
    return projecao.withColumn(
        "classe_risco",
        F.when(sem_giro, F.lit("SEM GIRO"))
        .when(critico, F.lit("CRÍTICO"))
        .when(alto, F.lit("ALTO"))
        .when(medio, F.lit("MÉDIO"))
        .otherwise(F.lit("BAIXO")),
    )


def _unidades(coluna):
    return F.concat(F.regexp_replace(F.format_number(coluna, 0), ",", "."), F.lit(" un."))


def _dias(coluna):
    return F.concat(
        coluna.cast("string"),
        F.when(coluna == 1, F.lit(" dia")).otherwise(F.lit(" dias")),
    )


def montar_motivo(linha):
    estoque = F.col("estoque_disponivel")
    cobertura = F.col("cobertura_dias")
    dias_cobertos = F.floor(cobertura)
    cobertura_frase = (
        F.when(estoque <= 0, F.lit("Sem estoque disponível"))
        .when(
            cobertura.isNull(),
            F.concat(F.lit("Disponível de "), _unidades(estoque), F.lit(", sem venda nos últimos 28 dias")),
        )
        .when(cobertura < 1, F.lit("Disponível cobre menos de 1 dia"))
        .otherwise(F.concat(F.lit("Disponível cobre "), _dias(dias_cobertos)))
    )
    compra_frase = F.when(
        F.col("qtd_a_receber") > 0,
        F.concat(
            F.lit("próxima compra de "),
            _unidades(F.col("proxima_chegada_qtd")),
            F.lit(" prevista para "),
            F.date_format("proxima_chegada_data", "dd/MM"),
        ),
    ).otherwise(F.lit("sem compra aberta"))
    atrasada_frase = F.when(
        F.col("qtd_compra_atrasada") > 0,
        F.concat(_unidades(F.col("qtd_compra_atrasada")), F.lit(" em compra atrasada")),
    )
    fornecedor_frase = F.when(
        (F.col("qtd_a_receber") > 0) & (F.col("atraso_mediano_fornecedor_dias") >= 1),
        F.concat(
            F.lit("o fornecedor atrasa "),
            _dias(F.round(F.col("atraso_mediano_fornecedor_dias")).cast("int")),
            F.lit(" em mediana"),
        ),
    )
    evento_frase = F.when(
        F.col("evento_no_horizonte").isNotNull() & (F.col("fator_pico_horizonte") >= FATOR_MINIMO_NO_MOTIVO),
        F.concat(
            F.col("evento_no_horizonte"),
            F.lit(" em "),
            F.date_format("data_evento_horizonte", "dd/MM"),
            F.lit(" com fator de "),
            F.regexp_replace(F.format_number(F.col("fator_pico_horizonte"), 1), r"\.", ","),
            F.lit("×"),
        ),
    )
    subestimada_frase = F.when(
        F.col("demanda_possivelmente_subestimada"),
        F.concat(
            F.lit("demanda possivelmente subestimada: "),
            _dias(F.col("dias_sem_estoque_28d")),
            F.lit(" sem estoque em 28"),
        ),
    )
    return linha.withColumn(
        "motivo_risco",
        F.when(F.col("classe_risco") == "SEM GIRO", F.lit("Sem venda nos últimos 91 dias")).otherwise(
            F.concat_ws(
                "; ",
                cobertura_frase,
                compra_frase,
                atrasada_frase,
                fornecedor_frase,
                evento_frase,
                subestimada_frase,
            )
        ),
    )
