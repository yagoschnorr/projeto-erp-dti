from pyspark import pipelines as dp
from pyspark.sql import Window
from pyspark.sql import functions as F

from utilities.parametros_gold import HORIZONTE_DIAS

CAT = spark.conf.get("projeto_erp.catalogo")
INICIO_OPERACAO = spark.conf.get("projeto_erp.inicio_operacao")

PROPRIEDADES = {"camada": "gold", "dominio": "dimensao", "contem_pii": "nao"}
PROPRIEDADES_PII = {**PROPRIEDADES, "contem_pii": "pseudonimizada"}


def silver(tabela):
    return spark.read.table(f"{CAT}.silver.{tabela}")


def referencia():
    return silver("parametros_execucao").select("data_referencia")


@dp.materialized_view(
    name=f"{CAT}.gold.dim_produto",
    comment="Produtos (variantes) com categoria, unidade, preço, custo e fornecedor principal. 1 linha por variante (produto_id).",
    table_properties=PROPRIEDADES,
    schema="""
        produto_id BIGINT COMMENT 'Variante do produto. Chave.',
        modelo_id BIGINT COMMENT 'Modelo do produto. Fornecedor e preço de compra se ligam por ele, nunca pelo produto_id.',
        codigo STRING COMMENT 'Código interno. Não é chave: veja codigo_ambiguo.',
        codigo_barras STRING COMMENT 'Código de barras.',
        produto STRING COMMENT 'Nome do produto.',
        categoria_id BIGINT COMMENT 'Categoria do produto.',
        categoria STRING COMMENT 'Nome da categoria.',
        secao STRING COMMENT 'Seção da categoria.',
        tipo STRING COMMENT 'mercadoria ou servico.',
        eh_servico BOOLEAN COMMENT 'Produto do tipo serviço: não gera movimento de estoque e fica fora das medidas de estoque e demanda.',
        controla_estoque BOOLEAN COMMENT 'Produto estocável.',
        unidade_id BIGINT COMMENT 'Unidade de medida.',
        unidade STRING COMMENT 'Nome da unidade de medida.',
        marca STRING COMMENT 'Marca.',
        validade_dias INT COMMENT 'Validade em dias.',
        preco_venda DECIMAL(18,2) COMMENT 'Preço de tabela, em R$.',
        custo DECIMAL(18,4) COMMENT 'Custo padrão, em R$ por unidade.',
        ativo BOOLEAN COMMENT 'Variante e modelo ativos.',
        codigo_ambiguo BOOLEAN COMMENT 'O mesmo código está em mais de um modelo ativo. Não use o código como chave.',
        fornecedor_principal_id BIGINT COMMENT 'Fornecedor principal do modelo: menor sequência no ERP. Nulo se o modelo não tem fornecedor.',
        fornecedor_principal STRING COMMENT 'Nome do fornecedor principal.',
        prazo_prometido_dias INT COMMENT 'Prazo de entrega prometido pelo fornecedor principal, em dias.',
        lote_minimo DECIMAL(18,3) COMMENT 'Quantidade mínima de compra junto ao fornecedor principal.',
        preco_compra DECIMAL(18,4) COMMENT 'Preço de compra combinado com o fornecedor principal, em R$ por unidade.',
        data_referencia DATE COMMENT 'Data de referência da execução (o hoje das métricas).'
    """,
)
@dp.expect_or_fail("produto_id_presente", "produto_id IS NOT NULL")
def dim_produto():
    principal = (
        silver("fornecedor_produto").filter("eh_principal")
        .join(
            silver("fornecedor").select("fornecedor_id", F.col("nome").alias("fornecedor_principal")),
            "fornecedor_id",
            "left",
        )
        .select(
            "modelo_id",
            F.col("fornecedor_id").alias("fornecedor_principal_id"),
            "fornecedor_principal",
            F.col("prazo_entrega_dias").alias("prazo_prometido_dias"),
            "lote_minimo",
            "preco_compra",
        )
    )
    return (
        silver("produto")
        .join(principal, "modelo_id", "left")
        .crossJoin(referencia())
        .select(
            F.col("produto_id").cast("bigint"),
            F.col("modelo_id").cast("bigint"),
            "codigo",
            "codigo_barras",
            F.col("nome").alias("produto"),
            F.col("categoria_id").cast("bigint"),
            "categoria",
            "secao",
            "tipo",
            "eh_servico",
            "controla_estoque",
            F.col("unidade_id").cast("bigint"),
            "unidade",
            "marca",
            F.col("validade_dias").cast("int"),
            F.col("preco_venda").cast("decimal(18,2)"),
            F.col("custo").cast("decimal(18,4)"),
            "ativo",
            "codigo_ambiguo",
            F.col("fornecedor_principal_id").cast("bigint"),
            "fornecedor_principal",
            F.col("prazo_prometido_dias").cast("int"),
            F.col("lote_minimo").cast("decimal(18,3)"),
            F.col("preco_compra").cast("decimal(18,4)"),
            "data_referencia",
        )
    )


@dp.materialized_view(
    name=f"{CAT}.gold.dim_cd",
    comment="Centros de distribuição com cidade, UF e fuso. 1 linha por CD (cd_id).",
    table_properties=PROPRIEDADES,
    schema="""
        cd_id BIGINT COMMENT 'Centro de distribuição. Chave.',
        sigla STRING COMMENT 'Sigla do CD: BEL, CAS, MAB ou STM.',
        nome STRING COMMENT 'Nome do CD.',
        municipio_id BIGINT COMMENT 'Código IBGE do município do CD.',
        cidade STRING COMMENT 'Cidade do CD.',
        uf STRING COMMENT 'UF do CD.',
        fuso STRING COMMENT 'Fuso em que o CD opera. Os dias da gold já estão nesse fuso.',
        ativo BOOLEAN COMMENT 'CD ativo.',
        data_referencia DATE COMMENT 'Data de referência da execução (o hoje das métricas).'
    """,
)
@dp.expect_or_fail("cd_id_presente", "cd_id IS NOT NULL")
def dim_cd():
    return (
        silver("cd")
        .crossJoin(referencia())
        .select(
            F.col("cd_id").cast("bigint"),
            "sigla",
            "nome",
            F.col("municipio_id").cast("bigint"),
            "cidade",
            "uf",
            "fuso",
            "ativo",
            "data_referencia",
        )
    )


@dp.materialized_view(
    name=f"{CAT}.gold.dim_municipio",
    comment="Municípios brasileiros da lista oficial do IBGE. 1 linha por município (código IBGE).",
    table_properties=PROPRIEDADES,
    schema="""
        municipio_id BIGINT COMMENT 'Código IBGE do município, com 7 dígitos. Chave.',
        nome STRING COMMENT 'Nome oficial do município.',
        uf STRING COMMENT 'Sigla da UF.',
        uf_nome STRING COMMENT 'Nome da UF.',
        regiao STRING COMMENT 'Região do IBGE: Norte, Nordeste, Centro-Oeste, Sudeste ou Sul.',
        data_referencia DATE COMMENT 'Data de referência da execução (o hoje das métricas).'
    """,
)
@dp.expect_or_fail("municipio_id_presente", "municipio_id IS NOT NULL")
def dim_municipio():
    return (
        silver("municipio")
        .crossJoin(referencia())
        .select(
            F.col("municipio_id").cast("bigint"),
            "nome",
            "uf",
            "uf_nome",
            "regiao",
            "data_referencia",
        )
    )


@dp.materialized_view(
    name=f"{CAT}.gold.dim_fornecedor",
    comment="Fornecedores com documento mascarado e prazo prometido médio. 1 linha por fornecedor (fornecedor_id).",
    table_properties=PROPRIEDADES_PII,
    schema="""
        fornecedor_id BIGINT COMMENT 'Fornecedor. Chave.',
        nome STRING COMMENT 'Razão social do fornecedor.',
        documento_mascarado STRING COMMENT 'CNPJ com os dígitos trocados por asterisco, menos os 2 últimos.',
        municipio_id BIGINT COMMENT 'Código IBGE do município do fornecedor.',
        cidade STRING COMMENT 'Cidade do fornecedor.',
        uf STRING COMMENT 'UF do fornecedor.',
        regiao STRING COMMENT 'Região do IBGE do fornecedor.',
        tem_compra BOOLEAN COMMENT 'Tem papel de fornecedor nas compras. Falso quando aparece só no catálogo de fornecedores do produto.',
        ativo BOOLEAN COMMENT 'Fornecedor ativo.',
        prazo_prometido_medio_dias DECIMAL(9,2) COMMENT 'Média do prazo de entrega prometido, em dias, entre os modelos que o fornecedor atende.',
        data_referencia DATE COMMENT 'Data de referência da execução (o hoje das métricas).'
    """,
)
@dp.expect_or_fail("fornecedor_id_presente", "fornecedor_id IS NOT NULL")
def dim_fornecedor():
    prazo = silver("fornecedor_produto").groupBy("fornecedor_id").agg(
        F.avg("prazo_entrega_dias").alias("prazo_prometido_medio_dias")
    )
    return (
        silver("fornecedor")
        .join(prazo, "fornecedor_id", "left")
        .crossJoin(referencia())
        .select(
            F.col("fornecedor_id").cast("bigint"),
            "nome",
            "documento_mascarado",
            F.col("municipio_id").cast("bigint"),
            "cidade",
            "uf",
            "regiao",
            "tem_compra",
            "ativo",
            F.col("prazo_prometido_medio_dias").cast("decimal(9,2)"),
            "data_referencia",
        )
    )


@dp.materialized_view(
    name=f"{CAT}.gold.dim_cliente",
    comment="Clientes consolidados por documento, sem documento nem contato. 1 linha por cliente (cliente_id).",
    table_properties=PROPRIEDADES_PII,
    schema="""
        cliente_id BIGINT COMMENT 'Cliente consolidado: cadastro mais antigo do documento. Chave.',
        nome_exibicao STRING COMMENT 'Razão social (empresa) ou pseudônimo Cliente PF seguido do id (pessoa física).',
        tipo_pessoa STRING COMMENT 'PF ou PJ. Nulo quando o documento está ausente ou com tamanho inválido.',
        segmento STRING COMMENT 'Segmento do cliente.',
        municipio_id BIGINT COMMENT 'Código IBGE do município do cliente. Nulo se a cidade não foi reconhecida.',
        cidade STRING COMMENT 'Cidade do cliente.',
        uf STRING COMMENT 'UF do cliente.',
        regiao STRING COMMENT 'Região do IBGE do cliente. Nula se a cidade não foi reconhecida.',
        vendedor STRING COMMENT 'Vendedor do cliente, pelo pseudônimo Usuário seguido do id.',
        ativo BOOLEAN COMMENT 'Algum cadastro consolidado está ativo.',
        data_referencia DATE COMMENT 'Data de referência da execução (o hoje das métricas).'
    """,
)
@dp.expect_or_fail("cliente_id_presente", "cliente_id IS NOT NULL")
def dim_cliente():
    vendedor = silver("usuario").select(
        F.col("usuario_id").alias("vendedor_id"), F.col("apelido").alias("vendedor")
    )
    return (
        silver("cliente")
        .join(vendedor, "vendedor_id", "left")
        .crossJoin(referencia())
        .select(
            F.col("cliente_id").cast("bigint"),
            "nome_exibicao",
            "tipo_pessoa",
            "segmento",
            F.col("municipio_id").cast("bigint"),
            "cidade",
            "uf",
            "regiao",
            "vendedor",
            "ativo",
            "data_referencia",
        )
    )


@dp.materialized_view(
    name=f"{CAT}.gold.dim_calendario",
    comment="Calendário por UF de CD, do início da operação ao fim do ano do último feriado publicado, com feriado e próximo evento. 1 linha por dia e UF.",
    table_properties=PROPRIEDADES,
    schema="""
        dia DATE COMMENT 'Dia do calendário. Chave com a uf.',
        uf STRING COMMENT 'UF de pelo menos um CD. Chave com o dia.',
        ano INT COMMENT 'Ano do dia.',
        mes INT COMMENT 'Mês do dia, de 1 a 12.',
        semana_iso INT COMMENT 'Semana do ano pela norma ISO 8601.',
        semana_inicio DATE COMMENT 'Segunda-feira da semana do dia.',
        dia_semana INT COMMENT 'Dia da semana ISO: 1 é segunda-feira e 7 é domingo.',
        eh_feriado BOOLEAN COMMENT 'Feriado nacional ou da uf.',
        nome_feriado STRING COMMENT 'Nome do feriado. Mais de um no mesmo dia aparecem separados por barra.',
        evento_proximo STRING COMMENT 'Código do próximo evento nacional ou da uf, com data central a partir do dia. Eventos de um CD ficam só em dim_evento_regional.',
        dias_ate_evento INT COMMENT 'Dias entre o dia e a data central do evento_proximo. Zero no próprio dia do evento.',
        ultimo_dia_do_calendario DATE COMMENT 'Último dia coberto pelo calendário desta uf. Usado para checar se o calendário cobre o horizonte.',
        uf_tem_feriado_estadual BOOLEAN COMMENT 'A uf tem ao menos um feriado estadual publicado. Falso indica que falta atualizar o arquivo de feriados.',
        data_referencia DATE COMMENT 'Data de referência da execução (o hoje das métricas).'
    """,
)
@dp.expect_all_or_fail({
    "dia_presente": "dia IS NOT NULL",
    "calendario_cobre_horizonte": f"ultimo_dia_do_calendario >= date_add(data_referencia, {HORIZONTE_DIAS})",
})
@dp.expect("uf_com_feriados_estaduais", "uf_tem_feriado_estadual")
def dim_calendario():
    ufs = silver("cd").select("uf").distinct()
    feriado = silver("feriado")
    limites = feriado.agg(F.max("dia").alias("_ultimo_feriado")).select(
        F.expr("make_date(year(_ultimo_feriado), 12, 31)").alias("_fim")
    )
    dias = limites.select(
        F.explode(F.sequence(F.to_date(F.lit(INICIO_OPERACAO)), F.col("_fim"))).alias("dia")
    )
    base = dias.crossJoin(ufs)

    feriados_da_uf = (
        feriado.crossJoin(ufs.withColumnRenamed("uf", "_uf"))
        .filter(F.col("uf").isNull() | (F.col("uf") == F.col("_uf")))
        .groupBy("dia", F.col("_uf").alias("uf"))
        .agg(F.array_join(F.sort_array(F.collect_set("nome")), " / ").alias("nome_feriado"))
    )
    ufs_com_feriado_estadual = (
        feriado.filter("uf IS NOT NULL").select("uf").distinct().withColumn("_tem", F.lit(True))
    )

    eventos = silver("evento_regional").filter("abrangencia IN ('nacional', 'uf')").select(
        "evento_codigo",
        "data_central",
        F.col("abrangencia").alias("_abrangencia"),
        F.col("uf").alias("_uf_evento"),
    )
    candidatos = base.join(
        eventos,
        (F.col("data_central") >= F.col("dia"))
        & ((F.col("_abrangencia") == "nacional") | (F.col("_uf_evento") == F.col("uf"))),
        "inner",
    )
    ordem = Window.partitionBy("dia", "uf").orderBy(F.col("data_central").asc(), F.col("evento_codigo").asc())
    proximo = (
        candidatos.withColumn("_rn", F.row_number().over(ordem))
        .filter("_rn = 1")
        .select(
            "dia",
            "uf",
            F.col("evento_codigo").alias("evento_proximo"),
            F.datediff("data_central", "dia").alias("dias_ate_evento"),
        )
    )

    return (
        base.join(feriados_da_uf, ["dia", "uf"], "left")
        .join(proximo, ["dia", "uf"], "left")
        .join(ufs_com_feriado_estadual, "uf", "left")
        .crossJoin(referencia())
        .select(
            "dia",
            "uf",
            F.year("dia").alias("ano"),
            F.month("dia").alias("mes"),
            F.weekofyear("dia").alias("semana_iso"),
            F.trunc("dia", "week").alias("semana_inicio"),
            ((F.dayofweek("dia") + 5) % 7 + 1).alias("dia_semana"),
            F.col("nome_feriado").isNotNull().alias("eh_feriado"),
            "nome_feriado",
            "evento_proximo",
            F.col("dias_ate_evento").cast("int"),
            F.max("dia").over(Window.partitionBy("uf")).alias("ultimo_dia_do_calendario"),
            F.coalesce(F.col("_tem"), F.lit(False)).alias("uf_tem_feriado_estadual"),
            "data_referencia",
        )
    )


@dp.materialized_view(
    name=f"{CAT}.gold.dim_evento_regional",
    comment="Ocorrências de eventos por alvo, com janela de análise. Evento nacional ou de UF abre uma linha por UF de CD; evento de CD, uma linha. 1 linha por evento, ano e alvo.",
    table_properties=PROPRIEDADES,
    schema="""
        evento_codigo STRING COMMENT 'Código do evento, em minúsculas e sem acento.',
        nome STRING COMMENT 'Nome do evento.',
        tipo STRING COMMENT 'Tipo do evento: religioso, comercial, sazonal, cultural, civico ou agropecuario.',
        abrangencia STRING COMMENT 'Abrangência original do evento: nacional, uf ou cd.',
        alvo_tipo STRING COMMENT 'Alvo da linha: uf, quando vale para a UF inteira, ou cd, quando vale para um CD.',
        uf STRING COMMENT 'UF do alvo. Nos eventos de CD, a UF do CD.',
        cd_id BIGINT COMMENT 'CD do alvo. Nulo quando o alvo é uma UF.',
        cd_sigla STRING COMMENT 'Sigla do CD do alvo. Nula quando o alvo é uma UF.',
        ano INT COMMENT 'Ano da ocorrência.',
        data_central DATE COMMENT 'Dia do evento. Em eventos de vários dias, o dia de abertura ou o dia principal. Em marcos analíticos, o dia de referência.',
        inicio_janela DATE COMMENT 'Início da janela de análise: 28 dias antes da data central.',
        fim_janela DATE COMMENT 'Fim da janela de análise: 6 dias depois da data central.',
        confianca_data STRING COMMENT 'confirmada: data verificada em fonte. aproximada: marco analítico sem dia oficial. a_confirmar: data ainda não verificada.',
        fonte STRING COMMENT 'Fonte ou regra usada para a data.',
        data_referencia DATE COMMENT 'Data de referência da execução (o hoje das métricas).'
    """,
)
@dp.expect_or_fail("evento_codigo_presente", "evento_codigo IS NOT NULL")
def dim_evento_regional():
    cds = silver("cd").select("cd_id", F.col("sigla").alias("_sigla_cd"), F.col("uf").alias("_uf_cd"))
    ufs = cds.select(F.col("_uf_cd").alias("_uf")).distinct()
    eventos = silver("evento_regional").select(
        "evento_codigo",
        "nome",
        "tipo",
        "abrangencia",
        F.col("uf").alias("_uf_evento"),
        F.col("cd_sigla").alias("_cd_sigla_evento"),
        "ano",
        "data_central",
        "confianca_data",
        "fonte",
    )
    colunas = [
        "evento_codigo", "nome", "tipo", "abrangencia", "alvo_tipo", "uf", "cd_id", "cd_sigla",
        "ano", "data_central", "confianca_data", "fonte",
    ]
    por_uf = (
        eventos.filter("abrangencia IN ('nacional', 'uf')")
        .join(
            ufs,
            (F.col("abrangencia") == "nacional") | (F.col("_uf_evento") == F.col("_uf")),
            "inner",
        )
        .select(
            "evento_codigo", "nome", "tipo", "abrangencia",
            F.lit("uf").alias("alvo_tipo"),
            F.col("_uf").alias("uf"),
            F.lit(None).cast("bigint").alias("cd_id"),
            F.lit(None).cast("string").alias("cd_sigla"),
            "ano", "data_central", "confianca_data", "fonte",
        )
    )
    por_cd = (
        eventos.filter("abrangencia = 'cd'")
        .join(cds, F.col("_cd_sigla_evento") == F.col("_sigla_cd"), "inner")
        .select(
            "evento_codigo", "nome", "tipo", "abrangencia",
            F.lit("cd").alias("alvo_tipo"),
            F.col("_uf_cd").alias("uf"),
            F.col("cd_id").cast("bigint").alias("cd_id"),
            F.col("_sigla_cd").alias("cd_sigla"),
            "ano", "data_central", "confianca_data", "fonte",
        )
    )
    return (
        por_uf.select(*colunas)
        .unionByName(por_cd.select(*colunas))
        .crossJoin(referencia())
        .select(
            "evento_codigo",
            "nome",
            "tipo",
            "abrangencia",
            "alvo_tipo",
            "uf",
            "cd_id",
            "cd_sigla",
            F.col("ano").cast("int"),
            "data_central",
            F.date_sub("data_central", 28).alias("inicio_janela"),
            F.date_add("data_central", 6).alias("fim_janela"),
            "confianca_data",
            "fonte",
            "data_referencia",
        )
    )
