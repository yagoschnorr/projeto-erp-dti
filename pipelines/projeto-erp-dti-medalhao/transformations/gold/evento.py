from pyspark import pipelines as dp
from pyspark.sql import functions as F

from utilities.parametros_gold import EVENTO_BASE_MINIMA, EVENTO_MIN_OCORRENCIAS
from utilities.regras_gold import (
    serie_densa,
    ocorrencias_elegiveis,
    janelas_ocorrencia,
    indice_14d,
    efeito_confirmado,
    perfil_semanal,
)

CAT = spark.conf.get("projeto_erp.catalogo")

CHAVES = ["cd_id", "categoria_id"]
STATUS_VALIDOS = "('efeito_confirmado', 'sem_efeito', 'historico_insuficiente')"


def _referencia():
    return spark.read.table(f"{CAT}.silver.parametros_execucao").select("data_referencia")


def _primeiro_dia():
    return spark.read.table(f"{CAT}.gold.fato_vendas_diarias").agg(F.min("dia").alias("primeiro_dia"))


def _categorias():
    return (
        spark.read.table(f"{CAT}.gold.dim_produto")
        .filter("ativo AND controla_estoque AND NOT eh_servico")
        .select("categoria_id", "categoria")
        .distinct()
    )


def _cds_ativos():
    return (
        spark.read.table(f"{CAT}.gold.dim_cd")
        .filter("ativo")
        .select("cd_id", F.col("sigla").alias("cd_sigla"), "uf")
    )


def _ocorrencias_por_cd():
    """Abre dim_evento_regional em CDs: nacional/uf para todo CD da UF (ou do país); cd só para ele."""
    eventos = spark.read.table(f"{CAT}.gold.dim_evento_regional")
    cds = _cds_ativos()

    base_sem_cd = eventos.drop("cd_id", "cd_sigla", "uf")

    nacional = (
        eventos.filter("abrangencia = 'nacional'")
        .drop("cd_id", "cd_sigla", "uf")
        .crossJoin(cds)
    )
    por_uf = (
        eventos.filter("abrangencia = 'uf'")
        .drop("cd_id", "cd_sigla")
        .join(cds, "uf")
    )
    por_cd = (
        eventos.filter("abrangencia = 'cd'")
        .join(cds.select("cd_id"), "cd_id")
    )

    colunas = [
        "evento_codigo", "nome", "tipo", "abrangencia", "alvo_tipo",
        "ano", "data_central", "inicio_janela", "fim_janela",
        "confianca_data", "fonte", "cd_id", "cd_sigla", "uf",
    ]
    return (
        nacional.select(*colunas)
        .unionByName(por_uf.select(*colunas))
        .unionByName(por_cd.select(*colunas))
    )


def _serie_vendas(primeiro_dia, referencia):
    produtos = (
        spark.read.table(f"{CAT}.gold.dim_produto")
        .filter("ativo AND controla_estoque AND NOT eh_servico")
        .select("produto_id", "categoria_id")
    )
    vendas = spark.read.table(f"{CAT}.gold.fato_vendas_diarias").join(produtos, "produto_id")
    return serie_densa(vendas, CHAVES, ["qtd_pedida", "valor_pedido"], primeiro_dia, referencia)


def _serie_outros_cds(serie, cds):
    com_uf = serie.join(cds.select("cd_id", "uf"), "cd_id")
    total_uf = com_uf.groupBy("uf", "categoria_id", "dia").agg(F.sum("qtd_pedida").alias("_total_qtd"))
    n_cds_uf = cds.groupBy("uf").agg(F.count("cd_id").alias("_n_cds"))
    return (
        com_uf.join(total_uf, ["uf", "categoria_id", "dia"])
        .join(n_cds_uf, "uf")
        .withColumn(
            "qtd_pedida",
            F.when(F.col("_n_cds") > 1, F.col("_total_qtd") - F.col("qtd_pedida")),
        )
        .select("cd_id", "categoria_id", "dia", "qtd_pedida")
    )


def _receita_janela(serie, ocorrencias):
    janelas = janelas_ocorrencia(ocorrencias).select(
        *CHAVES, "evento_codigo", "data_central", "janela_ini", "janela_fim"
    )
    return (
        serie.join(janelas, CHAVES)
        .filter(F.col("dia").between(F.col("janela_ini"), F.col("janela_fim")))
        .groupBy(*CHAVES, "evento_codigo", "data_central")
        .agg(F.sum("valor_pedido").alias("receita_janela"))
    )


def _dias_estoque(ocorrencias, referencia):
    estoque = spark.read.table(f"{CAT}.gold.fato_estoque_diario").select(
        "cd_id", "categoria_id", "dia", "dia_em_ruptura"
    )
    janelas = (
        janelas_ocorrencia(ocorrencias)
        .select(*CHAVES, "evento_codigo", "data_central", "janela_ini", "janela_fim", "base_ini", "base_fim")
        .withColumn("depois_ini", F.col("data_central"))
        .withColumn("depois_fim", F.date_add("data_central", 13))
    )
    na_base = F.col("dia").between(F.col("base_ini"), F.col("base_fim"))
    na_janela = F.col("dia").between(F.col("janela_ini"), F.col("janela_fim"))
    na_depois = F.col("dia").between(F.col("depois_ini"), F.col("depois_fim"))

    agregado = (
        estoque.join(janelas, CHAVES)
        .filter(na_base | na_janela | na_depois)
        .groupBy(*CHAVES, "evento_codigo", "data_central", "depois_fim")
        .agg(
            F.count_if(na_base).alias("dias_par_base"),
            F.count_if(na_base & F.col("dia_em_ruptura")).alias("dias_ruptura_base"),
            F.count_if(na_janela).alias("dias_par_janela"),
            F.count_if(na_janela & F.col("dia_em_ruptura")).alias("dias_ruptura_janela"),
            F.count_if(na_depois).alias("_dias_par_depois_bruto"),
            F.count_if(na_depois & F.col("dia_em_ruptura")).alias("_dias_ruptura_depois_bruto"),
        )
    )
    return (
        agregado.crossJoin(referencia)
        .withColumn(
            "dias_par_depois",
            F.when(F.col("depois_fim") <= F.col("data_referencia"), F.col("_dias_par_depois_bruto")),
        )
        .withColumn(
            "dias_ruptura_depois",
            F.when(F.col("depois_fim") <= F.col("data_referencia"), F.col("_dias_ruptura_depois_bruto")),
        )
        .drop("_dias_par_depois_bruto", "_dias_ruptura_depois_bruto", "depois_fim", "data_referencia")
    )


def _pct(ruptura, par):
    return F.when(F.col(par) > 0, F.col(ruptura) * F.lit(100.0) / F.col(par))


@dp.materialized_view(
    name=f"{CAT}.gold.analise_evento_regional",
    comment="Índice e ruptura por ocorrência de evento, categoria e CD. Grain: ocorrência x categoria x CD. Não usada pelo risco, que trabalha em categoria x UF.",
    table_properties={"camada": "gold", "dominio": "eventos", "contem_pii": "nao"},
    schema="""
        data_referencia DATE COMMENT 'Data de corte da entrega',
        evento_codigo STRING COMMENT 'Código do evento em dim_evento_regional',
        data_central DATE COMMENT 'Data central da ocorrência',
        categoria_id BIGINT COMMENT 'Categoria do produto',
        categoria STRING,
        cd_id BIGINT,
        cd_sigla STRING,
        uf STRING,
        confianca_data STRING COMMENT 'Vinda de dim_evento_regional',
        qtd_media_dia_janela DOUBLE COMMENT 'Média diária em [E-14, E-1]',
        qtd_media_dia_base DOUBLE COMMENT 'Média diária em [E-70, E-15]',
        indice_14d DOUBLE COMMENT 'janela / base, nulo com base zero',
        indice_vs_outros_cds DOUBLE COMMENT 'indice_14d deste CD / indice_14d da soma dos outros CDs da mesma UF; nulo sem outro CD',
        receita_janela DOUBLE COMMENT 'Soma de valor_pedido em [E-14, E-1]',
        dias_par_base BIGINT,
        dias_ruptura_base BIGINT,
        dias_par_janela BIGINT,
        dias_ruptura_janela BIGINT,
        dias_par_depois BIGINT COMMENT 'Nulo se E+13 > data_referencia',
        dias_ruptura_depois BIGINT COMMENT 'Nulo se E+13 > data_referencia',
        pct_ruptura_base DOUBLE,
        pct_ruptura_janela DOUBLE,
        pct_ruptura_depois DOUBLE,
        status STRING COMMENT 'historico_insuficiente, efeito_confirmado ou sem_efeito'
    """,
)
@dp.expect_or_fail("grain_unico", "1 = 1")
@dp.expect_or_fail("status_valido", f"status IN {STATUS_VALIDOS}")
def analise_evento_regional():
    referencia = _referencia()
    primeiro_dia = _primeiro_dia()
    categorias = _categorias()
    cds = _cds_ativos()

    ocorrencias = (
        _ocorrencias_por_cd()
        .join(categorias, how="cross")
    )
    elegiveis = ocorrencias_elegiveis(ocorrencias, referencia, primeiro_dia)

    serie = _serie_vendas(primeiro_dia, referencia)
    serie_outros = _serie_outros_cds(serie, cds)

    indices = indice_14d(serie, elegiveis, CHAVES).withColumnRenamed(
        "media_janela", "qtd_media_dia_janela"
    ).withColumnRenamed("media_base", "qtd_media_dia_base")

    indices_outros = indice_14d(serie_outros, elegiveis, CHAVES).select(
        *CHAVES, "evento_codigo", "data_central",
        F.col("indice_14d").alias("indice_14d_outros"),
    )

    receita = _receita_janela(serie, elegiveis)
    dias_estoque = _dias_estoque(elegiveis, referencia)

    confirmado = efeito_confirmado(indices, [*CHAVES, "evento_codigo"], min_ocorrencias=EVENTO_MIN_OCORRENCIAS)
    historico_insuficiente = (
        indices.groupBy(*CHAVES, "evento_codigo")
        .agg(F.min("qtd_media_dia_base").alias("_base_minima"))
        .join(confirmado, [*CHAVES, "evento_codigo"])
        .withColumn(
            "historico_insuficiente",
            (F.col("ocorrencias") < EVENTO_MIN_OCORRENCIAS) | (F.col("_base_minima") < EVENTO_BASE_MINIMA),
        )
        .select(*CHAVES, "evento_codigo", "historico_insuficiente", "efeito_confirmado")
    )

    linha = (
        elegiveis
        .join(indices, [*CHAVES, "evento_codigo", "data_central"])
        .join(indices_outros, [*CHAVES, "evento_codigo", "data_central"], "left")
        .join(receita, [*CHAVES, "evento_codigo", "data_central"], "left")
        .join(dias_estoque, [*CHAVES, "evento_codigo", "data_central"], "left")
        .join(historico_insuficiente, [*CHAVES, "evento_codigo"])
        .withColumn(
            "indice_vs_outros_cds",
            F.when(
                F.col("indice_14d_outros").isNotNull() & (F.col("indice_14d_outros") != 0),
                F.col("indice_14d") / F.col("indice_14d_outros"),
            ),
        )
        .withColumn(
            "status",
            F.when(F.col("historico_insuficiente"), F.lit("historico_insuficiente"))
            .when(F.col("efeito_confirmado"), F.lit("efeito_confirmado"))
            .otherwise(F.lit("sem_efeito")),
        )
        .withColumn("pct_ruptura_base", _pct("dias_ruptura_base", "dias_par_base"))
        .withColumn("pct_ruptura_janela", _pct("dias_ruptura_janela", "dias_par_janela"))
        .withColumn("pct_ruptura_depois", _pct("dias_ruptura_depois", "dias_par_depois"))
        .crossJoin(referencia)
    )

    return linha.select(
        "data_referencia",
        "evento_codigo",
        "data_central",
        "categoria_id",
        "categoria",
        "cd_id",
        "cd_sigla",
        "uf",
        "confianca_data",
        F.col("qtd_media_dia_janela").cast("double").alias("qtd_media_dia_janela"),
        F.col("qtd_media_dia_base").cast("double").alias("qtd_media_dia_base"),
        F.col("indice_14d").cast("double").alias("indice_14d"),
        F.col("indice_vs_outros_cds").cast("double").alias("indice_vs_outros_cds"),
        F.col("receita_janela").cast("double").alias("receita_janela"),
        "dias_par_base",
        "dias_ruptura_base",
        "dias_par_janela",
        "dias_ruptura_janela",
        "dias_par_depois",
        "dias_ruptura_depois",
        F.col("pct_ruptura_base").cast("double").alias("pct_ruptura_base"),
        F.col("pct_ruptura_janela").cast("double").alias("pct_ruptura_janela"),
        F.col("pct_ruptura_depois").cast("double").alias("pct_ruptura_depois"),
        "status",
    )


@dp.materialized_view(
    name=f"{CAT}.gold.perfil_evento_regional",
    comment="Curva do pico por evento, categoria, CD e semana relativa (-3 a +1). Não alimenta o risco, que usa categoria x UF.",
    table_properties={"camada": "gold", "dominio": "eventos", "contem_pii": "nao"},
    schema="""
        data_referencia DATE,
        evento_codigo STRING,
        categoria_id BIGINT,
        categoria STRING,
        cd_id BIGINT,
        cd_sigla STRING,
        uf STRING,
        semana_relativa INT,
        qtd_media_dia DOUBLE COMMENT 'Média das médias semanais entre as ocorrências elegíveis',
        fator DOUBLE COMMENT 'Média das razões (semana / base) entre as ocorrências elegíveis',
        ocorrencias INT COMMENT 'Quantidade de ocorrências elegíveis usadas na média'
    """,
)
@dp.expect_or_fail("grain_unico", "1 = 1")
def perfil_evento_regional():
    referencia = _referencia()
    primeiro_dia = _primeiro_dia()
    categorias = _categorias()

    ocorrencias = _ocorrencias_por_cd().join(categorias, how="cross")
    elegiveis = ocorrencias_elegiveis(ocorrencias, referencia, primeiro_dia)
    serie = _serie_vendas(primeiro_dia, referencia)

    perfil = perfil_semanal(serie, elegiveis, CHAVES)

    identificacao = elegiveis.select(*CHAVES, "evento_codigo", "cd_sigla", "uf", "categoria").distinct()

    return (
        perfil.groupBy(*CHAVES, "evento_codigo", "semana_relativa")
        .agg(
            F.avg("media_semana").cast("double").alias("qtd_media_dia"),
            F.avg("razao").cast("double").alias("fator"),
            F.count("*").cast("int").alias("ocorrencias"),
        )
        .join(identificacao, [*CHAVES, "evento_codigo"])
        .crossJoin(referencia)
        .select(
            "data_referencia",
            "evento_codigo",
            "categoria_id",
            "categoria",
            "cd_id",
            "cd_sigla",
            "uf",
            "semana_relativa",
            "qtd_media_dia",
            "fator",
            "ocorrencias",
        )
    )
