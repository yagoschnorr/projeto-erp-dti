from pyspark import pipelines as dp
from pyspark.sql import functions as F

from utilities.parametros_gold import DIAS_RUPTURA_SUBESTIMA
from utilities.regras_gold import (
    classificar,
    demanda_base,
    fator_diario,
    indice_14d,
    montar_motivo,
    ocorrencias_elegiveis,
    perfil_semanal,
    projetar_estoque,
    serie_densa,
    versoes_fator,
)

CAT = spark.conf.get("projeto_erp.catalogo")

PROPRIEDADES = {"camada": "gold", "dominio": "risco", "contem_pii": "nao"}

PAR = ["produto_id", "cd_id"]
CHAVE = [*PAR, "data_foto"]
CHAVES_FATOR = ["uf", "categoria_id"]


def silver(tabela):
    return spark.read.table(f"{CAT}.silver.{tabela}")


def gold(tabela):
    return spark.read.table(f"{CAT}.gold.{tabela}")


def zero_se_nulo(coluna, tipo):
    return F.coalesce(F.col(coluna), F.lit(0)).cast(tipo).alias(coluna)


@dp.materialized_view(
    name=f"{CAT}.gold.risco_ruptura",
    comment="Risco de ruptura de cada produto ativo e estocável em cada CD ativo, nos próximos 28 dias, com estoque, demanda, compras abertas, projeção semanal, classe de risco e motivo. 1 linha por produto e CD. O saldo de estoque é o da entrega mais recente, então vale só para a data de corte.",
    table_properties=PROPRIEDADES,
    schema="""
        data_referencia DATE COMMENT 'Data de referência da execução (o hoje das métricas).',
        produto_id BIGINT COMMENT 'Variante do produto. Chave com cd_id.',
        codigo STRING COMMENT 'Código interno do produto. Não é chave: veja codigo_ambiguo.',
        produto STRING COMMENT 'Nome do produto.',
        categoria_id BIGINT COMMENT 'Categoria do produto.',
        categoria STRING COMMENT 'Nome da categoria.',
        cd_id BIGINT COMMENT 'Centro de distribuição. Chave com produto_id.',
        cd_sigla STRING COMMENT 'Sigla do CD: BEL, CAS, MAB ou STM.',
        uf STRING COMMENT 'UF do CD.',
        fornecedor_principal_id BIGINT COMMENT 'Fornecedor principal do produto.',
        fornecedor_principal STRING COMMENT 'Nome do fornecedor principal.',
        codigo_ambiguo BOOLEAN COMMENT 'O mesmo código está em mais de um modelo ativo: mostre o nome ao lado do código.',
        estoque_fisico DECIMAL(18,3) COMMENT 'Estoque físico no CD, somado dos locais internos. Zero se o par não tem saldo.',
        estoque_reservado DECIMAL(18,3) COMMENT 'Parte do estoque reservada para saídas pendentes.',
        estoque_disponivel DECIMAL(18,3) COMMENT 'Estoque físico menos reservado. É o ponto de partida da projeção.',
        demanda_28d DECIMAL(18,3) COMMENT 'Quantidade pedida nos 28 dias até a data de referência, com a data inclusa. Vendas confirmadas de mercadoria, bonificação incluída.',
        demanda_91d DECIMAL(18,3) COMMENT 'Quantidade pedida nos 91 dias até a data de referência.',
        demanda_media_dia_28d DECIMAL(18,3) COMMENT 'demanda_28d dividida por 28, com dias sem venda valendo zero.',
        demanda_media_dia_91d DECIMAL(18,3) COMMENT 'demanda_91d dividida por 91, com dias sem venda valendo zero.',
        desvio_dia_91d DECIMAL(18,3) COMMENT 'Desvio padrão amostral da demanda diária em 91 dias, com dias sem venda valendo zero.',
        demanda_base_dia DECIMAL(18,3) COMMENT 'Demanda diária sem sazonalidade: demanda_28d dividida pela soma do fator diário nos mesmos 28 dias. Com fator ausente ou zero, a média simples de 28 dias.',
        fator_semana_1 DECIMAL(9,4) COMMENT 'Média do fator sazonal nos dias 1 a 7 depois da data de referência. 1 quando não há evento ativo.',
        fator_semana_2 DECIMAL(9,4) COMMENT 'Média do fator sazonal nos dias 8 a 14.',
        fator_semana_3 DECIMAL(9,4) COMMENT 'Média do fator sazonal nos dias 15 a 21.',
        fator_semana_4 DECIMAL(9,4) COMMENT 'Média do fator sazonal nos dias 22 a 28.',
        demanda_projetada_semana_1 DECIMAL(18,3) COMMENT 'Demanda projetada nos dias 1 a 7: demanda_base_dia vezes o fator de cada dia.',
        demanda_projetada_semana_2 DECIMAL(18,3) COMMENT 'Demanda projetada nos dias 8 a 14.',
        demanda_projetada_semana_3 DECIMAL(18,3) COMMENT 'Demanda projetada nos dias 15 a 21.',
        demanda_projetada_semana_4 DECIMAL(18,3) COMMENT 'Demanda projetada nos dias 22 a 28.',
        evento_no_horizonte STRING COMMENT 'Nome do evento ativo de maior efeito nos próximos 28 dias: o de maior distância do fator a 1, e em empate o de menor código. Nulo sem evento ativo.',
        data_evento_horizonte DATE COMMENT 'Dia central do evento_no_horizonte.',
        fator_pico_horizonte DECIMAL(9,4) COMMENT 'Fator do dia de maior efeito do evento_no_horizonte.',
        dias_sem_estoque_28d INT COMMENT 'Dias em ruptura, com estoque final menor ou igual a zero, nos 28 dias até a data de referência.',
        demanda_possivelmente_subestimada BOOLEAN COMMENT 'Verdadeiro com 7 ou mais dias sem estoque em 28: a venda observada pode ser menor que a demanda real.',
        giro_91d DECIMAL(18,4) COMMENT 'Saídas por venda em 91 dias divididas pelo estoque médio diário em 91 dias. Nulo sem estoque médio positivo.',
        cobertura_dias DECIMAL(18,2) COMMENT 'Estoque disponível dividido pela demanda média diária projetada nos 28 dias. Nulo sem demanda projetada.',
        qtd_a_receber DECIMAL(18,3) COMMENT 'Soma das quantidades pendentes de todas as compras abertas do par, dentro ou fora dos 28 dias.',
        proxima_chegada_data DATE COMMENT 'Dia esperado da primeira chegada de compra, ajustado pelo atraso do fornecedor.',
        proxima_chegada_qtd DECIMAL(18,3) COMMENT 'Quantidade que chega no dia da proxima_chegada_data.',
        qtd_compra_atrasada DECIMAL(18,3) COMMENT 'Quantidade pendente nas linhas de compra com dia previsto anterior à data de referência.',
        prazo_prometido_dias INT COMMENT 'Prazo de entrega prometido pelo fornecedor principal, em dias.',
        atraso_mediano_fornecedor_dias DECIMAL(9,2) COMMENT 'Mediana do atraso, em dias, dos recebimentos do fornecedor principal. Sem histórico, a mediana de todos os fornecedores.',
        ponto_pedido_erp DECIMAL(18,3) COMMENT 'Estoque mínimo da regra de reposição ativa do ERP. Nulo sem regra.',
        estoque_maximo_erp DECIMAL(18,3) COMMENT 'Estoque máximo da regra de reposição ativa do ERP. Nulo sem regra.',
        tem_regra_reposicao BOOLEAN COMMENT 'O par tem regra de reposição ativa no ERP. Sem regra, o critério de ponto de pedido não vale.',
        estoque_projetado_semana_1 DECIMAL(18,3) COMMENT 'Estoque projetado no dia 7: estoque disponível mais chegadas menos demanda projetada, dia a dia.',
        estoque_projetado_semana_2 DECIMAL(18,3) COMMENT 'Estoque projetado no dia 14.',
        estoque_projetado_semana_3 DECIMAL(18,3) COMMENT 'Estoque projetado no dia 21.',
        estoque_projetado_semana_4 DECIMAL(18,3) COMMENT 'Estoque projetado no dia 28.',
        data_prevista_ruptura DATE COMMENT 'Primeiro dia dos próximos 28 em que o estoque projetado fica negativo. Nulo sem ruptura prevista.',
        dias_ate_ruptura INT COMMENT 'Dias entre a data de referência e a data_prevista_ruptura.',
        min_estoque_projetado DECIMAL(18,3) COMMENT 'Menor estoque projetado nos próximos 28 dias.',
        qtd_faltante_28d DECIMAL(18,3) COMMENT 'Quanto falta para não romper: o oposto do menor estoque projetado, no mínimo zero.',
        valor_em_risco DECIMAL(18,2) COMMENT 'qtd_faltante_28d vezes o preço de venda, em R$.',
        classe_risco STRING COMMENT 'SEM GIRO: sem demanda em 91 dias. CRÍTICO: disponível zerado com demanda em 28 dias, ou ruptura em até 7 dias. ALTO: ruptura entre 8 e 21 dias. MÉDIO: ruptura entre 22 e 28 dias, ou abaixo do ponto de pedido sem compra aberta. BAIXO: os demais. Avaliadas nessa ordem.',
        motivo_risco STRING COMMENT 'Texto com os números que levaram à classe: cobertura, próxima compra, compra atrasada, atraso do fornecedor, evento e aviso de demanda subestimada.',
        data_corte_saldo DATE COMMENT 'Data de corte da entrega de onde vem o saldo de estoque. O saldo só vale quando é igual à data de referência.'
    """,
)
@dp.expect_all_or_fail({
    "produto_id_presente": "produto_id IS NOT NULL",
    "cd_id_presente": "cd_id IS NOT NULL",
    "classe_valida": "classe_risco IN ('SEM GIRO', 'CRÍTICO', 'ALTO', 'MÉDIO', 'BAIXO')",
    "zerado_com_demanda_e_critico": "NOT (estoque_disponivel <= 0 AND demanda_28d > 0) OR classe_risco = 'CRÍTICO'",
    "motivo_presente": "classe_risco = 'SEM GIRO' OR motivo_risco IS NOT NULL",
})
@dp.expect("referencia_igual_ao_corte", "data_referencia = data_corte_saldo")
def risco_ruptura():
    ref = silver("parametros_execucao").select("data_referencia").crossJoin(
        silver("saldo_estoque").agg(F.to_date(F.max("_extracao")).alias("data_corte_saldo"))
    )
    produtos = (
        gold("dim_produto")
        .filter("ativo AND controla_estoque AND NOT eh_servico")
        .select(
            "produto_id", "codigo", "produto", "categoria_id", "categoria",
            "fornecedor_principal_id", "fornecedor_principal", "codigo_ambiguo",
            "preco_venda", "prazo_prometido_dias",
        )
    )
    cds = gold("dim_cd").filter("ativo").select("cd_id", F.col("sigla").alias("cd_sigla"), "uf")
    saldo = (
        silver("saldo_estoque")
        .filter("uso = 'internal' AND cd_id IS NOT NULL")
        .groupBy(*PAR)
        .agg(
            F.sum("estoque_fisico").alias("estoque_fisico"),
            F.sum("estoque_reservado").alias("estoque_reservado"),
            F.sum("estoque_disponivel").alias("estoque_disponivel"),
        )
    )
    pares = (
        produtos.crossJoin(cds)
        .crossJoin(ref)
        .withColumn("data_foto", F.col("data_referencia"))
        .join(saldo, PAR, "left")
        .withColumn("estoque_fisico", F.coalesce(F.col("estoque_fisico"), F.lit(0)))
        .withColumn("estoque_reservado", F.coalesce(F.col("estoque_reservado"), F.lit(0)))
        .withColumn("estoque_disponivel", F.coalesce(F.col("estoque_disponivel"), F.lit(0)))
    )

    produto_categoria = gold("dim_produto").select("produto_id", "categoria_id")
    cd_uf = gold("dim_cd").select("cd_id", "uf")
    vendas = gold("fato_vendas_diarias")
    diaria = (
        vendas.join(produto_categoria, "produto_id")
        .join(cd_uf, "cd_id")
        .groupBy("uf", "categoria_id", "dia")
        .agg(F.sum("qtd_pedida").alias("qtd_pedida"))
    )
    primeiro_dia = diaria.agg(F.min("dia"))
    serie = serie_densa(diaria, CHAVES_FATOR, ["qtd_pedida"], primeiro_dia, ref.select("data_referencia"))
    ocorrencias = (
        gold("dim_evento_regional")
        .filter("alvo_tipo = 'uf'")
        .select("uf", "evento_codigo", "data_central")
    )
    elegiveis = ocorrencias_elegiveis(ocorrencias, ref.select("data_referencia"), primeiro_dia)
    versoes = versoes_fator(
        perfil_semanal(serie, elegiveis, CHAVES_FATOR),
        indice_14d(serie, elegiveis, CHAVES_FATOR),
        CHAVES_FATOR,
        ["uf"],
    )
    fatores = fator_diario(pares.select("uf", "categoria_id", "data_foto"), versoes, ocorrencias)

    fotos = pares.select(*CHAVE, "uf", "categoria_id", "estoque_disponivel")
    demanda = demanda_base(fotos, vendas.select(*PAR, "dia", "qtd_pedida"), fatores)

    abertas = gold("fato_compras_abertas")
    chegadas = (
        abertas.crossJoin(ref.select(F.col("data_referencia").alias("data_foto")))
        .select(*CHAVE, F.col("chegada_esperada").alias("chegada"), F.col("qtd_pendente").alias("qtd"))
    )
    projecao = projetar_estoque(fotos, demanda, chegadas, fatores)

    por_par = abertas.groupBy(*PAR).agg(
        F.sum("qtd_pendente").alias("qtd_a_receber"),
        F.min("chegada_esperada").alias("proxima_chegada_data"),
        F.sum(F.when(F.col("esta_atrasada"), F.col("qtd_pendente")).otherwise(F.lit(0))).alias("qtd_compra_atrasada"),
    )
    proxima = (
        abertas.join(por_par.select(*PAR, "proxima_chegada_data"), PAR)
        .filter(F.col("chegada_esperada") == F.col("proxima_chegada_data"))
        .groupBy(*PAR)
        .agg(F.sum("qtd_pendente").alias("proxima_chegada_qtd"))
    )

    estoque_diario = (
        gold("fato_estoque_diario")
        .crossJoin(ref.select(F.col("data_referencia").alias("_referencia")))
        .filter(F.col("dia").between(F.date_sub("_referencia", 90), F.col("_referencia")))
        .groupBy(*PAR)
        .agg(
            F.count_if(
                (F.col("dia") >= F.date_sub("_referencia", 27)) & F.col("dia_em_ruptura")
            ).alias("dias_sem_estoque_28d"),
            F.sum("qtd_saida_venda").alias("_saidas_91d"),
            F.avg("estoque_final").alias("_estoque_medio_91d"),
        )
    )

    recebimentos = (
        silver("recebimento_compra")
        .crossJoin(ref.select("data_referencia"))
        .filter(F.col("dia_recebimento") <= F.col("data_referencia"))
    )
    mediana_fornecedor = recebimentos.groupBy(
        F.col("fornecedor_id").alias("fornecedor_principal_id")
    ).agg(F.expr("percentile(dias_atraso, 0.5)").alias("_mediana_fornecedor"))
    mediana_geral = recebimentos.agg(F.expr("percentile(dias_atraso, 0.5)").alias("_mediana_geral"))

    regra = (
        silver("regra_reposicao")
        .filter("ativo")
        .select(
            *PAR,
            F.col("estoque_minimo").alias("ponto_pedido_erp"),
            F.col("estoque_maximo").alias("estoque_maximo_erp"),
            F.lit(True).alias("tem_regra_reposicao"),
        )
    )
    nomes_evento = gold("dim_evento_regional").select("evento_codigo", F.col("nome").alias("evento_no_horizonte")).dropDuplicates(["evento_codigo"])

    base = (
        pares.join(demanda, CHAVE)
        .join(projecao, CHAVE)
        .join(por_par, PAR, "left")
        .join(proxima, PAR, "left")
        .join(estoque_diario, PAR, "left")
        .join(mediana_fornecedor, "fornecedor_principal_id", "left")
        .crossJoin(mediana_geral)
        .join(regra, PAR, "left")
        .join(nomes_evento, "evento_codigo", "left")
        .withColumn("qtd_a_receber", F.coalesce(F.col("qtd_a_receber"), F.lit(0)))
        .withColumn("qtd_compra_atrasada", F.coalesce(F.col("qtd_compra_atrasada"), F.lit(0)))
        .withColumn("dias_sem_estoque_28d", F.coalesce(F.col("dias_sem_estoque_28d"), F.lit(0)))
        .withColumn("tem_regra_reposicao", F.coalesce(F.col("tem_regra_reposicao"), F.lit(False)))
        .withColumn("data_evento_horizonte", F.col("data_evento"))
        .withColumn("fator_pico_horizonte", F.col("fator_pico"))
        .withColumn(
            "atraso_mediano_fornecedor_dias",
            F.coalesce(F.col("_mediana_fornecedor"), F.col("_mediana_geral")),
        )
        .withColumn(
            "demanda_possivelmente_subestimada",
            F.col("dias_sem_estoque_28d") >= DIAS_RUPTURA_SUBESTIMA,
        )
        .withColumn(
            "giro_91d",
            F.when(F.col("_estoque_medio_91d") > 0, F.col("_saidas_91d") / F.col("_estoque_medio_91d")),
        )
        .withColumn(
            "cobertura_dias",
            F.when(
                F.col("demanda_media_dia_horizonte") > 0,
                F.greatest(F.col("estoque_disponivel"), F.lit(0)) / F.col("demanda_media_dia_horizonte"),
            ),
        )
        .withColumn("qtd_faltante_28d", F.greatest(-F.col("min_estoque_projetado"), F.lit(0)))
        .withColumn("valor_em_risco", F.col("qtd_faltante_28d") * F.col("preco_venda"))
    )
    classificado = montar_motivo(classificar(base))
    return classificado.select(
        "data_referencia",
        F.col("produto_id").cast("bigint"),
        "codigo",
        "produto",
        F.col("categoria_id").cast("bigint"),
        "categoria",
        F.col("cd_id").cast("bigint"),
        "cd_sigla",
        "uf",
        F.col("fornecedor_principal_id").cast("bigint"),
        "fornecedor_principal",
        "codigo_ambiguo",
        F.col("estoque_fisico").cast("decimal(18,3)"),
        F.col("estoque_reservado").cast("decimal(18,3)"),
        F.col("estoque_disponivel").cast("decimal(18,3)"),
        F.col("demanda_28d").cast("decimal(18,3)"),
        F.col("demanda_91d").cast("decimal(18,3)"),
        F.col("demanda_media_dia_28d").cast("decimal(18,3)"),
        F.col("demanda_media_dia_91d").cast("decimal(18,3)"),
        F.col("desvio_dia_91d").cast("decimal(18,3)"),
        F.col("demanda_base_dia").cast("decimal(18,3)"),
        F.col("fator_semana_1").cast("decimal(9,4)"),
        F.col("fator_semana_2").cast("decimal(9,4)"),
        F.col("fator_semana_3").cast("decimal(9,4)"),
        F.col("fator_semana_4").cast("decimal(9,4)"),
        F.col("demanda_projetada_semana_1").cast("decimal(18,3)"),
        F.col("demanda_projetada_semana_2").cast("decimal(18,3)"),
        F.col("demanda_projetada_semana_3").cast("decimal(18,3)"),
        F.col("demanda_projetada_semana_4").cast("decimal(18,3)"),
        "evento_no_horizonte",
        "data_evento_horizonte",
        F.col("fator_pico_horizonte").cast("decimal(9,4)"),
        F.col("dias_sem_estoque_28d").cast("int"),
        "demanda_possivelmente_subestimada",
        F.col("giro_91d").cast("decimal(18,4)"),
        F.col("cobertura_dias").cast("decimal(18,2)"),
        F.col("qtd_a_receber").cast("decimal(18,3)"),
        "proxima_chegada_data",
        F.col("proxima_chegada_qtd").cast("decimal(18,3)"),
        F.col("qtd_compra_atrasada").cast("decimal(18,3)"),
        F.col("prazo_prometido_dias").cast("int"),
        F.col("atraso_mediano_fornecedor_dias").cast("decimal(9,2)"),
        F.col("ponto_pedido_erp").cast("decimal(18,3)"),
        F.col("estoque_maximo_erp").cast("decimal(18,3)"),
        "tem_regra_reposicao",
        F.col("estoque_projetado_semana_1").cast("decimal(18,3)"),
        F.col("estoque_projetado_semana_2").cast("decimal(18,3)"),
        F.col("estoque_projetado_semana_3").cast("decimal(18,3)"),
        F.col("estoque_projetado_semana_4").cast("decimal(18,3)"),
        "data_prevista_ruptura",
        F.col("dias_ate_ruptura").cast("int"),
        F.col("min_estoque_projetado").cast("decimal(18,3)"),
        F.col("qtd_faltante_28d").cast("decimal(18,3)"),
        F.col("valor_em_risco").cast("decimal(18,2)"),
        "classe_risco",
        "motivo_risco",
        "data_corte_saldo",
    )
