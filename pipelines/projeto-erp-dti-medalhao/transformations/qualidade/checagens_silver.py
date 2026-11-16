from functools import reduce

from pyspark import pipelines as dp
from pyspark.sql import functions as F

from utilities.contratos_bronze import CONTRATOS

CAT = spark.conf.get("projeto_erp.catalogo")
TOLERANCIA = 0.001

PROPRIEDADES = {"camada": "ops", "dominio": "qualidade", "contem_pii": "nao"}

SEM_DIVERGENCIA = {"sem_divergencias": "divergentes = 0"}

CHAVES = {
    "extracao": ["_extracao"],
    "parametros_execucao": ["data_referencia"],
    "municipio": ["municipio_id"],
    "uf": ["uf_id"],
    "unidade_medida": ["unidade_id"],
    "categoria": ["categoria_id"],
    "cd": ["cd_id"],
    "local_estoque": ["local_id"],
    "tipo_operacao": ["tipo_operacao_id"],
    "condicao_pagamento": ["condicao_pagamento_id"],
    "produto": ["produto_id"],
    "fornecedor_produto": ["fornecedor_produto_id"],
    "parceiro": ["parceiro_id"],
    "mapa_cliente": ["parceiro_id"],
    "cliente": ["cliente_id"],
    "fornecedor": ["fornecedor_id"],
    "usuario": ["usuario_id"],
    "movimento_estoque": ["movimento_id"],
    "razao_estoque": ["movimento_id", "cd_id"],
    "saldo_estoque": ["produto_id", "local_id"],
    "regra_reposicao": ["regra_id"],
    "pedido_venda": ["pedido_venda_id"],
    "item_venda": ["item_venda_id"],
    "pedido_compra": ["pedido_compra_id"],
    "item_compra": ["item_compra_id"],
    "recebimento_compra": ["recebimento_id"],
    "titulo_pagar": ["titulo_id"],
    "parcela_pagar": ["parcela_id"],
    "pagamento": ["pagamento_id"],
    "feriado": ["dia", "uf"],
    "evento_regional": ["evento_codigo", "ano"],
}

RELACOES = [
    ("cd", "municipio_id", "municipio", "municipio_id"),
    ("local_estoque", "cd_id", "cd", "cd_id"),
    ("produto", "categoria_id", "categoria", "categoria_id"),
    ("produto", "unidade_id", "unidade_medida", "unidade_id"),
    ("fornecedor_produto", "fornecedor_id", "fornecedor", "fornecedor_id"),
    ("fornecedor_produto", "modelo_id", "produto", "modelo_id"),
    ("parceiro", "municipio_id", "municipio", "municipio_id"),
    ("cliente", "municipio_id", "municipio", "municipio_id"),
    ("fornecedor", "municipio_id", "municipio", "municipio_id"),
    ("movimento_estoque", "produto_id", "produto", "produto_id"),
    ("movimento_estoque", "local_origem_id", "local_estoque", "local_id"),
    ("movimento_estoque", "local_destino_id", "local_estoque", "local_id"),
    ("movimento_estoque", "cd_id", "cd", "cd_id"),
    ("movimento_estoque", "item_venda_id", "item_venda", "item_venda_id"),
    ("movimento_estoque", "item_compra_id", "item_compra", "item_compra_id"),
    ("saldo_estoque", "produto_id", "produto", "produto_id"),
    ("saldo_estoque", "local_id", "local_estoque", "local_id"),
    ("regra_reposicao", "produto_id", "produto", "produto_id"),
    ("regra_reposicao", "cd_id", "cd", "cd_id"),
    ("pedido_venda", "cliente_id", "cliente", "cliente_id"),
    ("pedido_venda", "cd_id", "cd", "cd_id"),
    ("item_venda", "pedido_venda_id", "pedido_venda", "pedido_venda_id"),
    ("item_venda", "produto_id", "produto", "produto_id"),
    ("pedido_compra", "fornecedor_id", "fornecedor", "fornecedor_id"),
    ("pedido_compra", "cd_id", "cd", "cd_id"),
    ("item_compra", "pedido_compra_id", "pedido_compra", "pedido_compra_id"),
    ("item_compra", "produto_id", "produto", "produto_id"),
    ("recebimento_compra", "item_compra_id", "item_compra", "item_compra_id"),
    ("titulo_pagar", "fornecedor_id", "fornecedor", "fornecedor_id"),
    ("titulo_pagar", "pedido_compra_id", "pedido_compra", "pedido_compra_id"),
    ("parcela_pagar", "titulo_id", "titulo_pagar", "titulo_id"),
    ("pagamento", "fornecedor_id", "fornecedor", "fornecedor_id"),
]


def silver(tabela):
    return spark.read.table(f"{CAT}.silver.{tabela}")


def resumo(df, divergente):
    return df.agg(
        F.count("*").alias("checados"),
        F.count_if(F.coalesce(divergente, F.lit(True))).alias("divergentes"),
    )


def diferente(a, b):
    return F.abs(F.coalesce(a, F.lit(0)) - F.coalesce(b, F.lit(0))) > TOLERANCIA


def unir(dfs):
    return reduce(lambda a, b: a.unionByName(b), dfs)


@dp.materialized_view(
    name=f"{CAT}.ops.dq_extracao_com_manifesto",
    comment="Toda extração presente na bronze do ERP tem manifesto em silver.extracao. 1 linha.",
    table_properties=PROPRIEDADES,
)
@dp.expect_all_or_fail(SEM_DIVERGENCIA)
def dq_extracao_com_manifesto():
    na_bronze = unir([
        spark.read.table(f"{CAT}.bronze.{t}").select("_extracao").distinct() for t in CONTRATOS
    ]).distinct()
    com_manifesto = silver("extracao").select(F.col("_extracao").alias("_com_manifesto"))
    return resumo(
        na_bronze.join(com_manifesto, F.col("_extracao") == F.col("_com_manifesto"), "left"),
        F.col("_com_manifesto").isNull(),
    )


@dp.materialized_view(
    name=f"{CAT}.ops.dq_reconciliacao_estoque",
    comment="Soma do razão por produto x local = estoque físico do ERP (saldo_estoque), com tolerância de 0,001. 1 linha.",
    table_properties=PROPRIEDADES,
)
@dp.expect_all_or_fail(SEM_DIVERGENCIA)
def dq_reconciliacao_estoque():
    razao = silver("razao_estoque").groupBy("produto_id", "local_id").agg(
        F.sum("quantidade_sinalizada").alias("_razao")
    )
    saldo = silver("saldo_estoque").select("produto_id", "local_id", "estoque_fisico")
    return resumo(
        razao.join(saldo, ["produto_id", "local_id"], "full_outer"),
        diferente(F.col("_razao"), F.col("estoque_fisico")),
    )


@dp.materialized_view(
    name=f"{CAT}.ops.dq_reservado",
    comment="Estoque reservado do ERP = soma das saídas de venda pendentes por produto x local. 1 linha.",
    table_properties=PROPRIEDADES,
)
@dp.expect_all_or_fail(SEM_DIVERGENCIA)
def dq_reservado():
    pendente = (
        silver("movimento_estoque")
        .filter("tipo_movimento = 'venda_entregue' AND eh_pendente")
        .groupBy("produto_id", F.col("local_origem_id").alias("local_id"))
        .agg(F.sum("quantidade").alias("_pendente"))
    )
    saldo = silver("saldo_estoque").select("produto_id", "local_id", "estoque_reservado")
    return resumo(
        pendente.join(saldo, ["produto_id", "local_id"], "full_outer"),
        diferente(F.col("_pendente"), F.col("estoque_reservado")),
    )


@dp.materialized_view(
    name=f"{CAT}.ops.dq_recebido",
    comment="Quantidade recebida de cada item de compra = soma dos recebimentos concluídos. 1 linha.",
    table_properties=PROPRIEDADES,
)
@dp.expect_all_or_fail(SEM_DIVERGENCIA)
def dq_recebido():
    recebido = silver("recebimento_compra").groupBy("item_compra_id").agg(F.sum("quantidade").alias("_recebido"))
    return resumo(
        silver("item_compra").join(recebido, "item_compra_id", "left"),
        diferente(F.col("qtd_recebida"), F.col("_recebido")),
    )


@dp.materialized_view(
    name=f"{CAT}.ops.dq_entregue",
    comment="Quantidade entregue de cada item de venda de mercadoria = entregas concluídas menos devoluções concluídas. 1 linha.",
    table_properties=PROPRIEDADES,
)
@dp.expect_all_or_fail(SEM_DIVERGENCIA)
def dq_entregue():
    sinal = (
        F.when(F.col("tipo_movimento") == "venda_entregue", F.col("quantidade"))
        .when(F.col("tipo_movimento") == "devolucao_cliente", -F.col("quantidade"))
        .otherwise(F.lit(0))
    )
    entregue = (
        silver("movimento_estoque")
        .filter("afeta_estoque AND item_venda_id IS NOT NULL")
        .groupBy("item_venda_id")
        .agg(F.sum(sinal).alias("_entregue"))
    )
    return resumo(
        silver("item_venda").filter("NOT eh_servico").join(entregue, "item_venda_id", "left"),
        diferente(F.col("qtd_entregue"), F.col("_entregue")),
    )


@dp.materialized_view(
    name=f"{CAT}.ops.dq_unicidade",
    comment="Linhas e chaves distintas de cada tabela da silver. 1 linha por tabela.",
    table_properties=PROPRIEDADES,
)
@dp.expect_all_or_fail({
    "tabela_com_linhas": "linhas > 0",
    "sem_chave_repetida": "linhas = chaves_distintas",
})
def dq_unicidade():
    return unir([
        silver(t).agg(
            F.lit(t).alias("tabela"),
            F.lit(", ".join(chave)).alias("chave"),
            F.count("*").alias("linhas"),
            F.count_distinct(F.struct(*chave)).alias("chaves_distintas"),
        )
        for t, chave in CHAVES.items()
    ])


@dp.materialized_view(
    name=f"{CAT}.ops.dq_integridade",
    comment="Chaves estrangeiras preenchidas sem correspondência na tabela de destino. 1 linha por relação.",
    table_properties=PROPRIEDADES,
)
@dp.expect_all_or_fail({"sem_orfaos": "orfaos = 0"})
def dq_integridade():
    resultados = []
    for origem, coluna, destino, coluna_destino in RELACOES:
        alvo = silver(destino).select(F.col(coluna_destino).alias("_alvo")).distinct()
        resultados.append(
            silver(origem).filter(F.col(coluna).isNotNull())
            .join(alvo, F.col(coluna) == F.col("_alvo"), "left")
            .agg(
                F.lit(f"{origem}.{coluna} -> {destino}.{coluna_destino}").alias("relacao"),
                F.count("*").alias("checados"),
                F.count_if(F.col("_alvo").isNull()).alias("orfaos"),
            )
        )
    return unir(resultados)


@dp.materialized_view(
    name=f"{CAT}.ops.dq_fornecedor_principal",
    comment="Modelos de produto com número de fornecedores principais diferente de 1. 1 linha.",
    table_properties=PROPRIEDADES,
)
@dp.expect_all_or_fail(SEM_DIVERGENCIA)
def dq_fornecedor_principal():
    por_modelo = silver("fornecedor_produto").groupBy("modelo_id").agg(
        F.count_if("eh_principal").alias("_principais")
    )
    return resumo(por_modelo, F.col("_principais") != 1)


@dp.materialized_view(
    name=f"{CAT}.ops.dq_regra_unica",
    comment="Pares produto x CD com mais de uma regra de reposição ativa. 1 linha.",
    table_properties=PROPRIEDADES,
)
@dp.expect_all_or_fail(SEM_DIVERGENCIA)
def dq_regra_unica():
    por_par = silver("regra_reposicao").filter("ativo").groupBy("produto_id", "cd_id").agg(
        F.count("*").alias("_regras")
    )
    return resumo(por_par, F.col("_regras") > 1)


@dp.materialized_view(
    name=f"{CAT}.ops.dq_cidades",
    comment="Percentual de parceiros com cidade preenchida e não reconhecida na lista do IBGE. 1 linha.",
    table_properties=PROPRIEDADES,
)
@dp.expect("ate_1_porcento_nao_reconhecidas", "percentual <= 1")
def dq_cidades():
    return (
        resumo(silver("parceiro").filter("cidade_informada IS NOT NULL"), ~F.col("cidade_reconhecida"))
        .withColumn(
            "percentual",
            F.when(F.col("checados") > 0, F.col("divergentes") * 100 / F.col("checados"))
            .otherwise(F.lit(0)).cast("decimal(5,2)"),
        )
    )


@dp.materialized_view(
    name=f"{CAT}.ops.dq_cds_configurados",
    comment="CDs ativos sem município e fuso em utilities/referencias.py (CDS). 1 linha.",
    table_properties=PROPRIEDADES,
)
@dp.expect("cds_ativos_configurados", "divergentes = 0")
def dq_cds_configurados():
    return resumo(silver("cd").filter("ativo"), ~F.col("cd_configurado"))
