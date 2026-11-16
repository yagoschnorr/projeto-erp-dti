from pyspark import pipelines as dp
from pyspark.sql import functions as F

from utilities.regras_gold import (
    indice_14d,
    ocorrencias_elegiveis,
    perfil_semanal,
    serie_densa,
    versoes_fator,
)

CAT = spark.conf.get("projeto_erp.catalogo")

PROPRIEDADES = {"camada": "gold", "dominio": "risco", "contem_pii": "nao"}

CHAVES = ["uf", "categoria_id"]


def silver(tabela):
    return spark.read.table(f"{CAT}.silver.{tabela}")


def gold(tabela):
    return spark.read.table(f"{CAT}.gold.{tabela}")


@dp.materialized_view(
    name=f"{CAT}.gold.fator_sazonal",
    comment="Fator de demanda por semana em torno de cada evento, por UF e categoria, calculado só com ocorrências já concluídas na data de referência. 1 linha por UF, categoria, evento e semana relativa.",
    table_properties=PROPRIEDADES,
    schema="""
        data_referencia DATE COMMENT 'Data de referência da execução (o hoje das métricas).',
        uf STRING COMMENT 'UF do alvo do evento. Chave com categoria_id, evento_codigo e semana_relativa.',
        categoria_id BIGINT COMMENT 'Categoria de produto. Chave com uf, evento_codigo e semana_relativa.',
        categoria STRING COMMENT 'Nome da categoria.',
        evento_codigo STRING COMMENT 'Evento nacional ou da UF. Chave com uf, categoria_id e semana_relativa.',
        semana_relativa INT COMMENT 'Semana em relação ao dia central do evento: 0 é a semana que termina na véspera, 1 a que começa no dia do evento, e -1 a -3 as anteriores.',
        fator DECIMAL(9,4) COMMENT 'Média, nas ocorrências já concluídas, da razão entre a demanda diária da semana e a demanda diária na base de 8 semanas que termina 22 dias antes do evento. Base zero vale 1.',
        ocorrencias INT COMMENT 'Ocorrências do evento usadas no fator: as que terminaram ao menos 7 dias antes da data de referência.',
        indice_14d_medio DECIMAL(9,4) COMMENT 'Média, nas ocorrências, do índice dos 14 dias antes do evento sobre as 8 semanas anteriores a eles.',
        indice_14d_minimo DECIMAL(9,4) COMMENT 'Menor índice dos 14 dias entre as ocorrências.',
        efeito_confirmado BOOLEAN COMMENT 'Verdadeiro quando a categoria tem ao menos 2 ocorrências, índice de pelo menos 1,15 em todas e média de pelo menos 1,25.',
        evento_ativo BOOLEAN COMMENT 'Verdadeiro quando ao menos 2 categorias da UF têm efeito confirmado. Só evento ativo entra no risco de ruptura, em todas as categorias.'
    """,
)
@dp.expect_all_or_fail({
    "semana_relativa_valida": "semana_relativa BETWEEN -3 AND 1",
    "fator_valido": "fator IS NOT NULL AND fator >= 0",
})
def fator_sazonal():
    ref = silver("parametros_execucao").select("data_referencia")
    categorias = gold("dim_produto").select("categoria_id", "categoria").distinct()
    produtos = gold("dim_produto").select("produto_id", "categoria_id")
    cds = gold("dim_cd").select("cd_id", "uf")
    diaria = (
        gold("fato_vendas_diarias")
        .join(produtos, "produto_id")
        .join(cds, "cd_id")
        .groupBy("uf", "categoria_id", "dia")
        .agg(F.sum("qtd_pedida").alias("qtd_pedida"))
    )
    primeiro_dia = diaria.agg(F.min("dia"))
    serie = serie_densa(diaria, CHAVES, ["qtd_pedida"], primeiro_dia, ref)
    ocorrencias = ocorrencias_elegiveis(
        gold("dim_evento_regional")
        .filter("alvo_tipo = 'uf'")
        .select("uf", "evento_codigo", "data_central"),
        ref,
        primeiro_dia,
    )
    indices = indice_14d(serie, ocorrencias, CHAVES)
    perfis = perfil_semanal(serie, ocorrencias, CHAVES)
    vigentes = versoes_fator(perfis, indices, CHAVES, ["uf"]).filter("valido_ate IS NULL")
    return (
        vigentes.join(categorias, "categoria_id")
        .crossJoin(ref)
        .select(
            "data_referencia",
            "uf",
            F.col("categoria_id").cast("bigint"),
            "categoria",
            "evento_codigo",
            F.col("semana_relativa").cast("int"),
            F.col("fator").cast("decimal(9,4)"),
            F.col("ocorrencias").cast("int"),
            F.col("indice_14d_medio").cast("decimal(9,4)"),
            F.col("indice_14d_minimo").cast("decimal(9,4)"),
            "efeito_confirmado",
            "evento_ativo",
        )
    )
