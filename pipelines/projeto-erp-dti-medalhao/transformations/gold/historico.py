import sys

from pyspark import pipelines as dp
from pyspark.sql import functions as F

RAIZ_PIPELINE = "/Workspace/Users/carlossilvaaeduuu@gmail.com/projeto-erp-dti/pipelines/projeto-erp-dti-medalhao"
try:
    from utilities.parametros_gold import PRIMEIRA_FOTO
except ModuleNotFoundError:
    sys.path.insert(0, RAIZ_PIPELINE)
    from utilities.parametros_gold import PRIMEIRA_FOTO

if not hasattr(dp, "expect_all_or_fail"):

    def _expectation_inerte(*_args, **_kwargs):
        return lambda funcao: funcao

    for _nome in ("expect", "expect_or_drop", "expect_or_fail", "expect_all", "expect_all_or_drop", "expect_all_or_fail"):
        setattr(dp, _nome, _expectation_inerte)

from utilities.regras_gold import classificar, fator_diario, projetar_estoque
from utilities.regras_historico import (
    CHAVE,
    base_diaria,
    chegadas_esperadas,
    com_rotulos,
    compras_abertas_nas_fotos,
    compras_por_par,
    datas_das_fotos,
    demanda_historica,
    elegiveis,
    janelas_na_base,
    medidas_fornecedor,
    observacoes_nas_fotos,
    serie_semanal,
    versoes_do_fator,
)

def _conf(chave, padrao):
    try:
        return spark.conf.get(chave)
    except Exception:
        return padrao


CAT = _conf("projeto_erp.catalogo", "estoque")
INICIO_OPERACAO = _conf("projeto_erp.inicio_operacao", "2022-12-31")

PROPRIEDADES = {"camada": "gold", "dominio": "historico", "contem_pii": "nao"}


def silver(tabela):
    return spark.read.table(f"{CAT}.silver.{tabela}")


def gold(tabela):
    return spark.read.table(f"{CAT}.gold.{tabela}")


def referencia():
    return silver("parametros_execucao").select("data_referencia")


@dp.materialized_view(
    name=f"{CAT}.gold.serie_demanda_semanal",
    comment="Demanda semanal por categoria e CD, com semanas completas desde a primeira segunda-feira da operação, sem lacunas. É a entrada da série temporal da Etapa 12. 1 linha por semana, categoria e CD.",
    table_properties=PROPRIEDADES,
    schema="""
        data_referencia DATE COMMENT 'Data de referência da execução (o hoje das métricas).',
        semana_inicio DATE COMMENT 'Segunda-feira que abre a semana. Chave com categoria_id e cd_id. Só entram semanas completas: semana_inicio mais 6 dias menor ou igual à data de referência.',
        categoria_id BIGINT COMMENT 'Categoria do produto. Chave com semana_inicio e cd_id.',
        categoria STRING COMMENT 'Nome da categoria.',
        cd_id BIGINT COMMENT 'Centro de distribuição. Chave com semana_inicio e categoria_id.',
        cd_sigla STRING COMMENT 'Sigla do CD: BEL, CAS, MAB ou STM.',
        qtd_pedida DECIMAL(18,3) COMMENT 'Quantidade pedida na semana, bonificação incluída. Zero nas semanas sem venda.',
        valor_pedido DECIMAL(18,2) COMMENT 'Subtotal pedido na semana, sem impostos, em R$. Zero nas semanas sem venda.',
        pct_dias_par_em_ruptura DECIMAL(9,4) COMMENT 'Fração, de 0 a 1, dos dias de produto e CD da categoria que fecharam a semana com estoque menor ou igual a zero. Nulo quando a categoria não tem estoque registrado no CD na semana.',
        evento_na_semana BOOLEAN COMMENT 'Verdadeiro quando o dia central de algum evento da UF do CD cai na semana. Eventos de um único CD não entram.'
    """,
)
@dp.expect_all_or_fail({
    "chave_presente": "semana_inicio IS NOT NULL AND categoria_id IS NOT NULL AND cd_id IS NOT NULL",
    "semana_comeca_na_segunda": "dayofweek(semana_inicio) = 2",
    "semana_completa": "date_add(semana_inicio, 6) <= data_referencia",
    "quantidade_nao_negativa": "qtd_pedida >= 0",
    "fracao_valida": "pct_dias_par_em_ruptura IS NULL OR pct_dias_par_em_ruptura BETWEEN 0 AND 1",
})
def serie_demanda_semanal():
    ref = referencia()
    produtos = gold("dim_produto").select("produto_id", "categoria_id", "categoria")
    cds = gold("dim_cd").select("cd_id", "sigla", "uf")
    eventos = gold("dim_evento_regional").filter("alvo_tipo = 'uf'").select("uf", "data_central")
    serie = serie_semanal(
        gold("fato_vendas_diarias"),
        produtos,
        cds,
        gold("fato_estoque_diario"),
        eventos,
        ref,
        INICIO_OPERACAO,
    )
    return serie.select(
        "data_referencia",
        "semana_inicio",
        F.col("categoria_id").cast("bigint"),
        "categoria",
        F.col("cd_id").cast("bigint"),
        "cd_sigla",
        F.col("qtd_pedida").cast("decimal(18,3)"),
        F.col("valor_pedido").cast("decimal(18,2)"),
        F.col("pct_dias_par_em_ruptura").cast("decimal(9,4)"),
        "evento_na_semana",
    )


@dp.materialized_view(
    name=f"{CAT}.gold.risco_ruptura_historico",
    comment="Risco de ruptura de cada produto e CD em cada segunda-feira desde a primeira foto, calculado só com o que se sabia até o dia, com o rótulo do que aconteceu nos 28 dias seguintes. Só pares com estoque positivo e venda em 91 dias. Treino da classificação e medição da regra. 1 linha por produto, CD e data da foto.",
    table_properties=PROPRIEDADES,
    cluster_by=["produto_id", "cd_id"],
    schema="""
        data_referencia DATE COMMENT 'Data de referência da execução (o hoje das métricas).',
        produto_id BIGINT COMMENT 'Variante do produto. Chave com cd_id e data_foto.',
        cd_id BIGINT COMMENT 'Centro de distribuição. Chave com produto_id e data_foto.',
        data_foto DATE COMMENT 'Dia da foto, que representa o fim desse dia. Segundas-feiras desde a primeira foto, mais a data de referência.',
        eh_foto_atual BOOLEAN COMMENT 'Verdadeiro na foto da data de referência, que ainda não tem rótulo.',
        categoria_id BIGINT COMMENT 'Categoria do produto.',
        uf STRING COMMENT 'UF do CD.',
        mes INT COMMENT 'Mês da data da foto.',
        semana_ano INT COMMENT 'Semana do ano da data da foto.',
        estoque_foto DECIMAL(18,3) COMMENT 'Estoque físico no fim do dia da foto, pelo razão. O reservado não tem histórico, então o físico faz o papel do disponível.',
        cobertura_dias DECIMAL(18,2) COMMENT 'Estoque da foto dividido pela demanda média diária projetada nos 28 dias seguintes. Nulo sem demanda projetada.',
        giro_91d DECIMAL(18,4) COMMENT 'Saídas por venda em 91 dias divididas pelo estoque médio diário em 91 dias. Nulo sem estoque médio positivo.',
        dias_sem_estoque_28d INT COMMENT 'Dias com estoque final menor ou igual a zero nos 28 dias até a foto.',
        demanda_28d DECIMAL(18,3) COMMENT 'Quantidade pedida nos 28 dias até a foto, com o dia da foto incluso.',
        demanda_91d DECIMAL(18,3) COMMENT 'Quantidade pedida nos 91 dias até a foto.',
        demanda_base_dia DECIMAL(18,3) COMMENT 'Demanda diária sem sazonalidade: demanda_28d dividida pela soma do fator diário nos mesmos 28 dias. Com fator ausente ou zero, a média simples.',
        desvio_dia_91d DECIMAL(18,3) COMMENT 'Desvio padrão amostral da demanda diária em 91 dias, com dias sem venda valendo zero.',
        cv_91d DECIMAL(18,4) COMMENT 'Desvio dividido pela demanda média diária de 91 dias. Nulo sem demanda média positiva.',
        razao_28d_91d DECIMAL(18,4) COMMENT 'Demanda média diária de 28 dias dividida pela de 91 dias.',
        dias_desde_ultima_venda INT COMMENT 'Dias entre a foto e o último dia com pedido do par.',
        qtd_a_receber DECIMAL(18,3) COMMENT 'Quantidade em compras abertas na foto: pendente atual mais o que foi recebido depois da foto, em pedidos aprovados até a foto. Cancelado nunca conta.',
        qtd_compra_atrasada DECIMAL(18,3) COMMENT 'Parte de qtd_a_receber em linhas com dia previsto anterior à foto.',
        linhas_abertas INT COMMENT 'Linhas de compra abertas na foto.',
        dias_ate_proxima_chegada INT COMMENT 'Dias entre a foto e a primeira chegada esperada, ajustada pelo atraso do fornecedor até a foto. Nulo sem compra aberta.',
        qtd_a_receber_sobre_demanda DECIMAL(18,4) COMMENT 'qtd_a_receber dividida por demanda_28d. Nulo sem demanda em 28 dias.',
        atraso_mediano_dias DECIMAL(9,2) COMMENT 'Mediana do atraso, em dias, dos recebimentos do fornecedor principal até a foto. Sem histórico, a mediana de todos os fornecedores.',
        pct_no_prazo DECIMAL(9,4) COMMENT 'Fração, de 0 a 1, dos recebimentos do fornecedor principal até a foto feitos no prazo. Nulo sem histórico.',
        lead_time_p50_dias DECIMAL(9,2) COMMENT 'Mediana dos dias entre a aprovação do pedido e o recebimento, do fornecedor principal até a foto. Nulo sem histórico.',
        fator_semana_1 DECIMAL(9,4) COMMENT 'Média do fator sazonal nos dias 1 a 7 depois da foto, com as versões do fator conhecidas até a foto. 1 sem evento ativo.',
        fator_semana_2 DECIMAL(9,4) COMMENT 'Média do fator sazonal nos dias 8 a 14.',
        fator_semana_3 DECIMAL(9,4) COMMENT 'Média do fator sazonal nos dias 15 a 21.',
        fator_semana_4 DECIMAL(9,4) COMMENT 'Média do fator sazonal nos dias 22 a 28.',
        fator_medio_horizonte DECIMAL(9,4) COMMENT 'Média dos quatro fatores semanais.',
        evento_no_horizonte BOOLEAN COMMENT 'Verdadeiro quando há evento ativo nos 28 dias seguintes à foto.',
        dias_ate_evento INT COMMENT 'Dias entre a foto e o dia central do evento ativo de maior efeito no horizonte. Nulo sem evento.',
        rompe_28d BOOLEAN COMMENT 'Rótulo: o estoque final ficou menor ou igual a zero em algum dia dos 28 seguintes à foto. Nulo sem janela completa.',
        faixa_ruptura STRING COMMENT 'Rótulo: ATÉ 7 DIAS, 8 A 14 DIAS ou 15 A 28 DIAS até a primeira ruptura, ou NÃO ROMPE. Nulo sem janela completa.',
        primeiro_dia_ruptura DATE COMMENT 'Primeiro dos 28 dias seguintes com estoque final menor ou igual a zero. Nulo quando não rompe ou sem janela completa.',
        janela_completa BOOLEAN COMMENT 'Verdadeiro quando existem os 28 dias seguintes à foto, e o rótulo é conhecido.',
        classe_risco STRING COMMENT 'Classe da regra atual aplicada à foto: SEM GIRO, CRÍTICO, ALTO, MÉDIO ou BAIXO. O critério de ponto de pedido não se aplica, porque o ponto de pedido guarda o valor do corte.',
        data_prevista_ruptura DATE COMMENT 'Primeiro dia dos 28 seguintes em que o estoque projetado fica negativo. Nulo sem ruptura prevista.'
    """,
)
@dp.expect_all_or_fail({
    "chave_presente": "produto_id IS NOT NULL AND cd_id IS NOT NULL AND data_foto IS NOT NULL",
    "classe_valida": "classe_risco IN ('SEM GIRO', 'CRÍTICO', 'ALTO', 'MÉDIO', 'BAIXO')",
    "elegivel": "estoque_foto > 0 AND demanda_91d > 0",
    "rotulo_so_com_janela_completa": "janela_completa OR (rompe_28d IS NULL AND faixa_ruptura IS NULL)",
    "foto_atual_sem_rotulo": "NOT eh_foto_atual OR NOT janela_completa",
    "faixa_valida": "faixa_ruptura IS NULL OR faixa_ruptura IN ('ATÉ 7 DIAS', '8 A 14 DIAS', '15 A 28 DIAS', 'NÃO ROMPE')",
})
def risco_ruptura_historico():
    ref = referencia()
    datas = datas_das_fotos(spark, PRIMEIRA_FOTO, ref)
    produtos = gold("dim_produto").select("produto_id", "categoria_id", "fornecedor_principal_id")
    cds = gold("dim_cd").select("cd_id", "uf")
    vendas = gold("fato_vendas_diarias")
    ocorrencias = (
        gold("dim_evento_regional")
        .filter("alvo_tipo = 'uf'")
        .select("uf", "evento_codigo", "data_central")
    )

    janelas = janelas_na_base(base_diaria(gold("fato_estoque_diario"), vendas))
    observacoes = com_rotulos(elegiveis(observacoes_nas_fotos(janelas, datas)))

    versoes = versoes_do_fator(
        vendas, produtos.select("produto_id", "categoria_id"), cds, ocorrencias, ref
    )
    fatores = fator_diario(
        observacoes.select("uf", "categoria_id", "data_foto"), versoes, ocorrencias
    )
    demanda = demanda_historica(observacoes, fatores)
    fotos = demanda.select(
        *CHAVE, "uf", "categoria_id", F.col("estoque_final").alias("estoque_disponivel")
    )

    por_fornecedor, geral = medidas_fornecedor(silver("recebimento_compra"), datas)
    abertas = chegadas_esperadas(
        compras_abertas_nas_fotos(silver("item_compra"), silver("movimento_estoque"), datas),
        por_fornecedor,
        geral,
    )
    compras = compras_por_par(abertas)
    chegadas = abertas.select(
        *CHAVE, F.col("chegada_esperada").alias("chegada"), F.col("qtd_aberta").alias("qtd")
    )
    projecao = projetar_estoque(fotos, demanda, chegadas, fatores)

    fornecedor_principal = produtos.select("produto_id", "fornecedor_principal_id")
    medidas_principal = por_fornecedor.select(
        F.col("fornecedor_id").alias("fornecedor_principal_id"),
        "data_foto",
        "atraso_mediano_dias",
        "pct_no_prazo",
        "lead_time_p50_dias",
    )

    base = (
        demanda.join(projecao, CHAVE)
        .join(compras, CHAVE, "left")
        .join(fornecedor_principal, "produto_id", "left")
        .join(medidas_principal, ["fornecedor_principal_id", "data_foto"], "left")
        .join(geral, "data_foto", "left")
        .crossJoin(ref)
        .withColumn("estoque_disponivel", F.col("estoque_final"))
        .withColumn("qtd_a_receber", F.coalesce(F.col("qtd_a_receber"), F.lit(0.0)))
        .withColumn("qtd_compra_atrasada", F.coalesce(F.col("qtd_compra_atrasada"), F.lit(0.0)))
        .withColumn("linhas_abertas", F.coalesce(F.col("linhas_abertas"), F.lit(0)))
        .withColumn("dias_ate_proxima_chegada", F.datediff("_primeira_chegada", "data_foto"))
        .withColumn(
            "qtd_a_receber_sobre_demanda",
            F.when(F.col("demanda_28d") > 0, F.col("qtd_a_receber") / F.col("demanda_28d")),
        )
        .withColumn(
            "atraso_mediano_dias",
            F.coalesce(F.col("atraso_mediano_dias"), F.col("_mediana_geral")),
        )
        .withColumn("tem_regra_reposicao", F.lit(False))
        .withColumn("ponto_pedido_erp", F.lit(None).cast("decimal(18,3)"))
        .withColumn(
            "giro_91d",
            F.when(
                F.col("_estoque_medio_91d") > 0, F.col("_saidas_91d") / F.col("_estoque_medio_91d")
            ),
        )
        .withColumn(
            "cobertura_dias",
            F.when(
                F.col("demanda_media_dia_horizonte") > 0,
                F.greatest(F.col("estoque_disponivel"), F.lit(0.0))
                / F.col("demanda_media_dia_horizonte"),
            ),
        )
        .withColumn(
            "fator_medio_horizonte",
            (
                F.col("fator_semana_1")
                + F.col("fator_semana_2")
                + F.col("fator_semana_3")
                + F.col("fator_semana_4")
            )
            / 4,
        )
        .withColumn("evento_no_horizonte", F.col("evento_codigo").isNotNull())
        .withColumn("dias_ate_evento", F.datediff("data_evento", "data_foto"))
        .withColumn("mes", F.month("data_foto"))
        .withColumn("semana_ano", F.weekofyear("data_foto"))
    )
    classificado = classificar(base)
    return classificado.select(
        "data_referencia",
        F.col("produto_id").cast("bigint"),
        F.col("cd_id").cast("bigint"),
        "data_foto",
        "eh_foto_atual",
        F.col("categoria_id").cast("bigint"),
        "uf",
        F.col("mes").cast("int"),
        F.col("semana_ano").cast("int"),
        F.col("estoque_final").cast("decimal(18,3)").alias("estoque_foto"),
        F.col("cobertura_dias").cast("decimal(18,2)"),
        F.col("giro_91d").cast("decimal(18,4)"),
        F.col("dias_sem_estoque_28d").cast("int"),
        F.col("demanda_28d").cast("decimal(18,3)"),
        F.col("demanda_91d").cast("decimal(18,3)"),
        F.col("demanda_base_dia").cast("decimal(18,3)"),
        F.col("desvio_dia_91d").cast("decimal(18,3)"),
        F.col("cv_91d").cast("decimal(18,4)"),
        F.col("razao_28d_91d").cast("decimal(18,4)"),
        F.col("dias_desde_ultima_venda").cast("int"),
        F.col("qtd_a_receber").cast("decimal(18,3)"),
        F.col("qtd_compra_atrasada").cast("decimal(18,3)"),
        F.col("linhas_abertas").cast("int"),
        F.col("dias_ate_proxima_chegada").cast("int"),
        F.col("qtd_a_receber_sobre_demanda").cast("decimal(18,4)"),
        F.col("atraso_mediano_dias").cast("decimal(9,2)"),
        F.col("pct_no_prazo").cast("decimal(9,4)"),
        F.col("lead_time_p50_dias").cast("decimal(9,2)"),
        F.col("fator_semana_1").cast("decimal(9,4)"),
        F.col("fator_semana_2").cast("decimal(9,4)"),
        F.col("fator_semana_3").cast("decimal(9,4)"),
        F.col("fator_semana_4").cast("decimal(9,4)"),
        F.col("fator_medio_horizonte").cast("decimal(9,4)"),
        "evento_no_horizonte",
        F.col("dias_ate_evento").cast("int"),
        "rompe_28d",
        "faixa_ruptura",
        "primeiro_dia_ruptura",
        "janela_completa",
        "classe_risco",
        "data_prevista_ruptura",
    )