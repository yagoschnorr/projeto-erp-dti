from pyspark import pipelines as dp
from pyspark.sql import functions as F

from utilities.parametros_gold import DIAS_SEM_VENDA_TOLERADOS

CAT = spark.conf.get("projeto_erp.catalogo")

STATUS_VALIDOS = "('ok', 'falha', 'atencao', 'registrado')"


def _checagem(df, grupo, checagem, checados, problemas, status_com_problema):
    return df.select(
        F.lit(grupo).alias("grupo"),
        checagem.alias("checagem"),
        checados.cast("bigint").alias("checados"),
        problemas.cast("bigint").alias("problemas"),
        F.lit(status_com_problema).alias("status_com_problema"),
    )


def _dq_simples(tabela, grupo, status_com_problema):
    df = spark.read.table(f"{CAT}.ops.{tabela}")
    return _checagem(
        df, grupo, F.lit(tabela), F.col("checados"), F.col("divergentes"), status_com_problema
    )


def _dq_unicidade():
    df = spark.read.table(f"{CAT}.ops.dq_unicidade")
    return _checagem(
        df,
        "unicidade",
        F.concat(F.lit("unicidade: "), F.col("tabela")),
        F.col("linhas"),
        F.col("linhas") - F.col("chaves_distintas"),
        "falha",
    )


def _dq_integridade():
    df = spark.read.table(f"{CAT}.ops.dq_integridade")
    return _checagem(
        df,
        "integridade",
        F.concat(F.lit("integridade: "), F.col("relacao")),
        F.col("checados"),
        F.col("orfaos"),
        "falha",
    )


def _quarentena():
    df = (
        spark.read.table(f"{CAT}.ops.quarentena_movimento_estoque")
        .groupBy("motivo")
        .agg(F.count(F.lit(1)).alias("qtd"))
    )
    return _checagem(
        df,
        "quarentena",
        F.concat(F.lit("quarentena: "), F.col("motivo")),
        F.col("qtd"),
        F.col("qtd"),
        "registrado",
    )


def _cidades_nao_reconhecidas():
    df = spark.read.table(f"{CAT}.ops.cidade_nao_reconhecida").agg(
        F.count(F.lit(1)).alias("qtd")
    )
    return _checagem(
        df,
        "cadastros",
        F.lit("cidades não reconhecidas"),
        F.col("qtd"),
        F.col("qtd"),
        "atencao",
    )


def _dias_sem_venda(ref):
    df = (
        spark.read.table(f"{CAT}.gold.fato_vendas_diarias")
        .agg(F.max("dia").alias("ultimo_dia"), F.min("dia").alias("primeiro_dia"))
        .crossJoin(ref)
    )
    return _checagem(
        df,
        "vendas",
        F.lit("vendas: dias sem venda no fim da série"),
        F.datediff(F.col("data_referencia"), F.col("primeiro_dia")) + 1,
        F.datediff(F.col("data_referencia"), F.col("ultimo_dia")),
        "atencao",
    )


@dp.materialized_view(
    name=f"{CAT}.gold.saude_dados",
    comment="Resultado das checagens de qualidade para consumidores do painel. 1 linha por checagem, só com nome, contagens e status.",
    table_properties={"camada": "gold", "dominio": "qualidade", "contem_pii": "nao"},
    schema="""
        data_referencia DATE COMMENT 'Data de corte da entrega, vinda de silver.parametros_execucao',
        grupo STRING COMMENT 'Família da checagem: extração, reconciliação, regras de negócio, unicidade, integridade, cadastros, quarentena ou vendas',
        checagem STRING COMMENT 'Nome da checagem; para unicidade, integridade e quarentena traz a tabela, a relação ou o motivo',
        checados BIGINT COMMENT 'Quantidade de itens examinados pela checagem',
        problemas BIGINT COMMENT 'Quantidade de itens com problema; em vendas é o número de dias entre a última venda e a data de referência',
        status STRING COMMENT 'ok quando problemas = 0; falha, atencao ou registrado conforme a gravidade quando há problema. Em vendas, atencao só quando problemas passa de DIAS_SEM_VENDA_TOLERADOS'
    """,
)
@dp.expect_or_fail("checagem_preenchida", "checagem IS NOT NULL")
@dp.expect_or_fail("status_valido", f"status IN {STATUS_VALIDOS}")
def saude_dados():
    ref = spark.read.table(f"{CAT}.silver.parametros_execucao").select("data_referencia")

    linhas = (
        _dq_simples("dq_extracao_com_manifesto", "extração", "falha")
        .unionByName(_dq_simples("dq_reconciliacao_estoque", "reconciliação", "falha"))
        .unionByName(_dq_simples("dq_reservado", "reconciliação", "falha"))
        .unionByName(_dq_simples("dq_recebido", "reconciliação", "falha"))
        .unionByName(_dq_simples("dq_entregue", "reconciliação", "falha"))
        .unionByName(_dq_simples("dq_fornecedor_principal", "regras de negócio", "falha"))
        .unionByName(_dq_simples("dq_regra_unica", "regras de negócio", "falha"))
        .unionByName(_dq_unicidade())
        .unionByName(_dq_integridade())
        .unionByName(_dq_simples("dq_cidades", "cadastros", "atencao"))
        .unionByName(_dq_simples("dq_cds_configurados", "cadastros", "atencao"))
        .unionByName(_cidades_nao_reconhecidas())
        .unionByName(_quarentena())
        .unionByName(_dias_sem_venda(ref))
    )

    status = (
        F.when(
            F.col("checagem") == "vendas: dias sem venda no fim da série",
            F.when(F.col("problemas") > DIAS_SEM_VENDA_TOLERADOS, F.lit("atencao")).otherwise(F.lit("ok")),
        )
        .when(F.col("problemas") > 0, F.col("status_com_problema"))
        .otherwise(F.lit("ok"))
    )

    return (
        linhas.crossJoin(ref)
        .select(
            F.col("data_referencia"),
            "grupo",
            "checagem",
            "checados",
            "problemas",
            status.alias("status"),
        )
    )
