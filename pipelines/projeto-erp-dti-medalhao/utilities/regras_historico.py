from pyspark.sql import Window
from pyspark.sql import functions as F

from utilities.parametros_gold import (
    HORIZONTE_DIAS,
    JANELA_CURTA_DIAS,
    JANELA_LONGA_DIAS,
)
from utilities.regras_gold import (
    indice_14d,
    ocorrencias_elegiveis,
    perfil_semanal,
    serie_densa,
    versoes_fator,
)

PAR = ["produto_id", "cd_id"]
CHAVE = [*PAR, "data_foto"]
CHAVES_FATOR = ["uf", "categoria_id"]


def _segunda(dia):
    return F.date_sub(F.col(dia), F.pmod(F.dayofweek(F.col(dia)) - F.lit(2), F.lit(7)))


def base_diaria(estoque, vendas):
    do_estoque = estoque.select(*PAR, "dia", "categoria_id", "uf", "estoque_final", "qtd_saida_venda")
    da_venda = vendas.select(*PAR, "dia", "qtd_pedida")
    return do_estoque.join(da_venda, [*PAR, "dia"], "full").withColumn(
        "qtd_pedida", F.coalesce(F.col("qtd_pedida"), F.lit(0))
    )


def janelas_na_base(base):
    dia = F.expr("unix_date(dia)")
    curta = Window.partitionBy(*PAR).orderBy(dia).rangeBetween(-(JANELA_CURTA_DIAS - 1), 0)
    longa = Window.partitionBy(*PAR).orderBy(dia).rangeBetween(-(JANELA_LONGA_DIAS - 1), 0)
    pedido = F.col("qtd_pedida")
    return (
        base.withColumn("_demanda_28d", F.sum(pedido).over(curta))
        .withColumn("_demanda_91d", F.sum(pedido).over(longa))
        .withColumn("_soma_quadrados_91d", F.sum(pedido * pedido).over(longa))
        .withColumn("_estoque_medio_91d", F.avg("estoque_final").over(longa))
        .withColumn("_saidas_91d", F.sum(F.coalesce("qtd_saida_venda", F.lit(0))).over(longa))
        .withColumn(
            "dias_sem_estoque_28d",
            F.sum(F.when(F.col("estoque_final") <= 0, F.lit(1)).otherwise(F.lit(0))).over(curta),
        )
        .withColumn("_ultimo_dia_com_pedido", F.max(F.when(pedido > 0, F.col("dia"))).over(longa))
    )


def datas_das_fotos(spark, primeira_foto, ref):
    segundas = (
        ref.select("data_referencia")
        .select(F.to_date(F.lit(primeira_foto)).alias("_primeira"), "data_referencia")
        .withColumn("data_foto", F.explode(F.sequence("_primeira", "data_referencia")))
        .filter(F.dayofweek("data_foto") == 2)
        .filter(F.col("data_foto") != F.col("data_referencia"))
        .select("data_foto", F.lit(False).alias("eh_foto_atual"))
    )
    atual = ref.select(F.col("data_referencia").alias("data_foto"), F.lit(True).alias("eh_foto_atual"))
    return segundas.unionByName(atual)


def observacoes_nas_fotos(janelas, datas):
    fotos = janelas.join(datas, F.col("dia") == F.col("data_foto")).select(
        *CHAVE,
        "eh_foto_atual",
        "uf",
        "categoria_id",
        "estoque_final",
        "_demanda_28d",
        "_demanda_91d",
        "_soma_quadrados_91d",
        "_estoque_medio_91d",
        "_saidas_91d",
        "dias_sem_estoque_28d",
        "_ultimo_dia_com_pedido",
    )
    futuros = (
        janelas.select(*PAR, "dia", F.col("estoque_final").alias("_estoque_futuro"))
        .join(fotos.select(*CHAVE), PAR)
        .filter(
            F.col("dia").between(
                F.date_add(F.col("data_foto"), 1), F.date_add(F.col("data_foto"), HORIZONTE_DIAS)
            )
        )
        .select(*CHAVE, F.col("dia").alias("_dia_futuro"), "_estoque_futuro")
    )
    return fotos.join(futuros, CHAVE, "left")


def elegiveis(observacoes):
    return observacoes.filter((F.col("estoque_final") > 0) & (F.col("_demanda_91d") > 0))


def com_rotulos(observacoes):
    fotos = observacoes.dropDuplicates(CHAVE)
    resumo = observacoes.groupBy(*CHAVE).agg(
        F.count("_dia_futuro").alias("_dias_futuros"),
        F.min(F.when(F.col("_estoque_futuro") <= 0, F.col("_dia_futuro"))).alias("_primeira"),
    )
    rotulos = (
        resumo.withColumn("janela_completa", F.col("_dias_futuros") == HORIZONTE_DIAS)
        .withColumn("primeiro_dia_ruptura", F.when(F.col("janela_completa"), F.col("_primeira")))
        .withColumn(
            "rompe_28d", F.when(F.col("janela_completa"), F.col("primeiro_dia_ruptura").isNotNull())
        )
        .withColumn(
            "_dias_ate", F.when(F.col("janela_completa"), F.datediff("primeiro_dia_ruptura", "data_foto"))
        )
        .withColumn(
            "faixa_ruptura",
            F.when(~F.col("janela_completa"), F.lit(None).cast("string"))
            .when(F.col("primeiro_dia_ruptura").isNull(), F.lit("NÃO ROMPE"))
            .when(F.col("_dias_ate") <= 7, F.lit("ATÉ 7 DIAS"))
            .when(F.col("_dias_ate") <= 14, F.lit("8 A 14 DIAS"))
            .otherwise(F.lit("15 A 28 DIAS")),
        )
        .drop("_dias_futuros", "_primeira", "_dias_ate")
    )
    return fotos.join(rotulos, CHAVE)


def demanda_historica(observacoes, fatores):
    soma_f = (
        fatores.filter(F.col("dia") <= F.col("data_foto"))
        .groupBy(*CHAVES_FATOR, "data_foto")
        .agg(F.sum("f").alias("soma_f_28d"))
    )
    return (
        observacoes.withColumn("demanda_28d", F.coalesce(F.col("_demanda_28d"), F.lit(0)))
        .withColumn("demanda_91d", F.coalesce(F.col("_demanda_91d"), F.lit(0)))
        .withColumn("_media_91d", F.col("demanda_91d") / JANELA_LONGA_DIAS)
        .withColumn(
            "desvio_dia_91d",
            F.sqrt(
                F.greatest(
                    (
                        F.coalesce(F.col("_soma_quadrados_91d"), F.lit(0))
                        - F.col("demanda_91d") * F.col("demanda_91d") / JANELA_LONGA_DIAS
                    )
                    / (JANELA_LONGA_DIAS - 1),
                    F.lit(0),
                )
            ),
        )
        .withColumn(
            "cv_91d", F.when(F.col("_media_91d") > 0, F.col("desvio_dia_91d") / F.col("_media_91d"))
        )
        .withColumn(
            "razao_28d_91d",
            F.when(
                F.col("_media_91d") > 0,
                (F.col("demanda_28d") / JANELA_CURTA_DIAS) / F.col("_media_91d"),
            ),
        )
        .withColumn("dias_desde_ultima_venda", F.datediff("data_foto", "_ultimo_dia_com_pedido"))
        .join(soma_f, [*CHAVES_FATOR, "data_foto"], "left")
        .withColumn(
            "demanda_base_dia",
            F.when(F.col("soma_f_28d") > 0, F.col("demanda_28d") / F.col("soma_f_28d")).otherwise(
                F.col("demanda_28d") / JANELA_CURTA_DIAS
            ),
        )
        .drop(
            "_demanda_28d",
            "_demanda_91d",
            "_soma_quadrados_91d",
            "_ultimo_dia_com_pedido",
            "_media_91d",
            "soma_f_28d",
        )
    )


def versoes_do_fator(vendas, produtos, cds, ocorrencias, ref):
    diaria = (
        vendas.join(produtos, "produto_id")
        .join(cds, "cd_id")
        .groupBy(*CHAVES_FATOR, "dia")
        .agg(F.sum("qtd_pedida").alias("qtd_pedida"))
    )
    primeiro_dia = diaria.agg(F.min("dia"))
    serie = serie_densa(diaria, CHAVES_FATOR, ["qtd_pedida"], primeiro_dia, ref)
    concluidas = ocorrencias_elegiveis(ocorrencias, ref, primeiro_dia)
    return versoes_fator(
        perfil_semanal(serie, concluidas, CHAVES_FATOR),
        indice_14d(serie, concluidas, CHAVES_FATOR),
        CHAVES_FATOR,
        ["uf"],
    )


def medidas_fornecedor(recebimentos, datas):
    ate = recebimentos.crossJoin(datas.select("data_foto")).filter(
        F.col("dia_recebimento") <= F.col("data_foto")
    )
    por_fornecedor = ate.groupBy("fornecedor_id", "data_foto").agg(
        F.expr("percentile(dias_atraso, 0.5)").alias("atraso_mediano_dias"),
        (F.count_if(F.col("dias_atraso") <= 0) / F.count(F.lit(1))).alias("pct_no_prazo"),
        F.expr(
            "percentile(datediff(dia_recebimento, to_date(data_aprovacao_local)), 0.5)"
        ).alias("lead_time_p50_dias"),
    )
    geral = ate.groupBy("data_foto").agg(F.expr("percentile(dias_atraso, 0.5)").alias("_mediana_geral"))
    return por_fornecedor, geral


def compras_abertas_nas_fotos(itens, movimentos, datas):
    linhas = itens.filter("eh_confirmado AND estado <> 'cancel'").select(
        "item_compra_id",
        "fornecedor_id",
        "produto_id",
        "cd_id",
        "qtd_pendente",
        "dia_previsto",
        F.to_date("data_aprovacao_local").alias("_aprovacao"),
    )
    recebimentos = movimentos.filter("tipo_movimento = 'compra_recebida' AND afeta_estoque").select(
        "item_compra_id", F.col("dia_movimento").alias("_dia_recebimento"), "quantidade"
    )
    return (
        linhas.crossJoin(datas.select("data_foto"))
        .filter(F.col("_aprovacao") <= F.col("data_foto"))
        .join(recebimentos, "item_compra_id", "left")
        .groupBy("item_compra_id", "data_foto")
        .agg(
            F.max("fornecedor_id").alias("fornecedor_id"),
            F.max("produto_id").alias("produto_id"),
            F.max("cd_id").alias("cd_id"),
            F.max("dia_previsto").alias("dia_previsto"),
            F.max("qtd_pendente").alias("qtd_pendente"),
            F.sum(
                F.when(F.col("_dia_recebimento") > F.col("data_foto"), F.col("quantidade"))
            ).alias("_recebido_depois"),
        )
        .withColumn(
            "qtd_aberta", F.coalesce(F.col("qtd_pendente"), F.lit(0)) + F.coalesce(F.col("_recebido_depois"), F.lit(0))
        )
        .filter(F.col("qtd_aberta") > 0)
        .select(
            "produto_id", "cd_id", "data_foto", "item_compra_id", "fornecedor_id", "dia_previsto", "qtd_aberta"
        )
    )


def chegadas_esperadas(abertas, por_fornecedor, geral):
    return (
        abertas.join(por_fornecedor, ["fornecedor_id", "data_foto"], "left")
        .join(geral, "data_foto", "left")
        .withColumn("_mediana", F.coalesce(F.col("atraso_mediano_dias"), F.col("_mediana_geral")))
        .withColumn("_atrasada", F.coalesce(F.col("dia_previsto") < F.col("data_foto"), F.lit(False)))
        .withColumn(
            "chegada_esperada",
            F.when(
                F.col("_atrasada"),
                F.expr("date_add(data_foto, greatest(1, cast(round(_mediana) as int)))"),
            ).otherwise(F.greatest(F.date_add(F.col("data_foto"), 1), F.col("dia_previsto"))),
        )
        .select(
            "produto_id", "cd_id", "data_foto", "item_compra_id", "fornecedor_id",
            "dia_previsto", "qtd_aberta", "chegada_esperada",
        )
    )


def compras_por_par(abertas):
    return abertas.groupBy(*CHAVE).agg(
        F.sum("qtd_aberta").alias("qtd_a_receber"),
        F.sum(
            F.when(F.col("dia_previsto") < F.col("data_foto"), F.col("qtd_aberta")).otherwise(F.lit(0))
        ).alias("qtd_compra_atrasada"),
        F.count(F.lit(1)).alias("linhas_abertas"),
        F.min("chegada_esperada").alias("_primeira_chegada"),
    )


def serie_semanal(vendas, produtos, cds, estoque, eventos, ref, inicio_operacao):
    atributos = (
        vendas.join(produtos, "produto_id")
        .join(cds, "cd_id")
        .select("categoria_id", "categoria", "cd_id", F.col("sigla").alias("cd_sigla"), "uf")
        .distinct()
    )
    semanas = (
        ref.select(F.to_date(F.lit(inicio_operacao)).alias("_inicio"), "data_referencia")
        .withColumn(
            "semana_inicio",
            F.explode(
                F.sequence(
                    F.expr("CASE WHEN dayofweek(_inicio) = 2 THEN _inicio ELSE next_day(_inicio, 'Mon') END"),
                    F.col("data_referencia"),
                    F.expr("INTERVAL 7 DAYS"),
                )
            ),
        )
        .filter(F.date_add(F.col("semana_inicio"), 6) <= F.col("data_referencia"))
        .select("data_referencia", "semana_inicio")
    )
    fatos = (
        vendas.join(produtos, "produto_id")
        .join(cds, "cd_id")
        .withColumn("semana_inicio", _segunda("dia"))
        .groupBy("categoria_id", "cd_id", "semana_inicio")
        .agg(F.sum("qtd_pedida").alias("qtd_pedida"), F.sum("valor_pedido").alias("valor_pedido"))
    )
    ruptura = (
        estoque.withColumn("semana_inicio", _segunda("dia"))
        .groupBy("categoria_id", "cd_id", "semana_inicio")
        .agg(F.avg(F.col("dia_em_ruptura").cast("int")).alias("pct_dias_par_em_ruptura"))
    )
    eventos_na_semana = (
        cds.select("cd_id", "uf")
        .join(eventos, "uf")
        .withColumn("semana_inicio", _segunda("data_central"))
        .select("cd_id", "semana_inicio")
        .distinct()
        .withColumn("evento_na_semana", F.lit(True))
    )
    return (
        semanas.crossJoin(atributos)
        .join(fatos, ["categoria_id", "cd_id", "semana_inicio"], "left")
        .join(ruptura, ["categoria_id", "cd_id", "semana_inicio"], "left")
        .join(eventos_na_semana, ["cd_id", "semana_inicio"], "left")
        .withColumn("qtd_pedida", F.coalesce(F.col("qtd_pedida"), F.lit(0)))
        .withColumn("valor_pedido", F.coalesce(F.col("valor_pedido"), F.lit(0)))
        .withColumn("evento_na_semana", F.coalesce(F.col("evento_na_semana"), F.lit(False)))
        .select(
            "data_referencia",
            "semana_inicio",
            "categoria_id",
            "categoria",
            "cd_id",
            "cd_sigla",
            "qtd_pedida",
            "valor_pedido",
            "pct_dias_par_em_ruptura",
            "evento_na_semana",
        )
    )
