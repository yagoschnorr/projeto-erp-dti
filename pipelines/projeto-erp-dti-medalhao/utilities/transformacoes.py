from pyspark.sql import Column, DataFrame, Window
from pyspark.sql import functions as F

COLUNAS_RASTREIO = ["_extracao", "_arquivo_origem"]

UFS = [
    "AC", "AL", "AM", "AP", "BA", "CE", "DF", "ES", "GO", "MA", "MG", "MS", "MT", "PA",
    "PB", "PE", "PI", "PR", "RJ", "RN", "RO", "RR", "RS", "SC", "SE", "SP", "TO",
]
_SUFIXO_UF = r"\s*[-/]\s*(?i:(" + "|".join(UFS) + r"))\s*$"


def selecionar_extracoes(df: DataFrame, controle: DataFrame, modo: str = "upsert") -> DataFrame:
    if modo == "snapshot":
        maxima = df.agg(F.max("_extracao").alias("_corte"))
        return df.join(maxima, F.col("_extracao") == F.col("_corte")).drop("_corte")
    if modo != "upsert":
        raise ValueError(f"modo desconhecido: {modo}")
    base = controle.filter(F.col("tipo") == "completa").agg(F.max("_extracao").alias("_base"))
    return df.crossJoin(base).filter(F.col("_extracao") >= F.col("_base")).drop("_base")


def deduplicar(df: DataFrame, chave: str = "id", ordem: str | None = "write_date") -> DataFrame:
    criterios = []
    if "_extracao" in df.columns:
        criterios.append(F.col("_extracao").desc())
    if ordem is not None and ordem in df.columns:
        criterios.append(F.col(ordem).desc_nulls_last())
    criterios.append(F.xxhash64(*[F.col(c) for c in df.columns]).desc())
    w = Window.partitionBy(chave).orderBy(*criterios)
    return df.withColumn("_rn", F.row_number().over(w)).filter("_rn = 1").drop("_rn")


def preparar(
    df: DataFrame, controle: DataFrame, modo: str = "upsert", chave: str = "id",
    ordem: str | None = "write_date",
) -> DataFrame:
    return deduplicar(selecionar_extracoes(df, controle, modo), chave, ordem)


def para_local(coluna: str, fuso: Column) -> Column:
    return F.convert_timezone(F.lit("UTC"), fuso, F.col(coluna))


def dia_local(coluna: str, fuso: Column) -> Column:
    return F.to_date(para_local(coluna, fuso))


def texto_pt(coluna: str) -> Column:
    return F.coalesce(
        F.get_json_object(F.col(coluna), "$.pt_BR"),
        F.get_json_object(F.col(coluna), "$.en_US"),
    )


def valor_da_empresa(coluna: str, empresa_id: str) -> Column:
    return F.get_json_object(F.col(coluna), f"$.{empresa_id}").cast("double")


def so_digitos(coluna: str) -> Column:
    d = F.regexp_replace(F.col(coluna), r"[^0-9]", "")
    return F.when(d == "", F.lit(None)).otherwise(d)


def normalizar_email(coluna: str) -> Column:
    e = F.lower(F.regexp_replace(F.col(coluna), r"\s+", ""))
    return F.when(e == "", F.lit(None)).otherwise(e)


def email_valido(coluna: str) -> Column:
    return F.col(coluna).rlike(r"^[^@\s]+@[^@\s]+\.[^@\s]+$")


def uf_do_sufixo(coluna: str) -> Column:
    sigla = F.upper(F.regexp_extract(F.trim(F.col(coluna)), _SUFIXO_UF, 1))
    return F.when(sigla == "", F.lit(None)).otherwise(sigla)


def chave_cidade(coluna: str) -> Column:
    s = F.regexp_replace(F.trim(F.col(coluna)), _SUFIXO_UF, "")
    s = F.translate(F.lower(s), "áàâãäéèêëíìîïóòôõöúùûüç", "aaaaaeeeeiiiiooooouuuuc")
    s = F.regexp_replace(s, r"[^a-z0-9]+", " ")
    return F.trim(s)


def hash_com_salt(coluna: str, salt: Column) -> Column:
    return F.when(F.col(coluna).isNull(), F.lit(None)).otherwise(
        F.sha2(F.concat(salt, F.col(coluna)), 256)
    )


def mascarar_documento(coluna: str) -> Column:
    return F.when(F.col(coluna).isNull(), F.lit(None)).otherwise(
        F.concat(F.expr(f"repeat('*', length(`{coluna}`) - 2)"), F.expr(f"right(`{coluna}`, 2)"))
    )


def reconhecer_municipio(
    df: DataFrame, coluna_cidade: str, coluna_uf: str, municipios: DataFrame, apelidos: DataFrame,
) -> DataFrame:
    m = municipios.select("municipio_id", "municipio_nome", "municipio_uf", "municipio_regiao", "municipio_chave")
    unicos = (
        m.groupBy("municipio_chave").agg(F.count("*").alias("_n"), F.first("municipio_id").alias("_mid_unico"))
        .filter("_n = 1").select(F.col("municipio_chave").alias("_chave_unica"), "_mid_unico")
    )
    base = (
        df.withColumn("cidade_chave", chave_cidade(coluna_cidade))
        .withColumn("uf_efetiva", F.coalesce(F.col(coluna_uf), uf_do_sufixo(coluna_cidade)))
        .join(apelidos, (F.col("cidade_chave") == F.col("apelido_chave")) & (F.col("uf_efetiva") == F.col("apelido_uf")), "left")
        .join(
            m.select(F.col("municipio_id").alias("_mid_uf"), F.col("municipio_chave").alias("_ch"), F.col("municipio_uf").alias("_uf")),
            (F.col("cidade_chave") == F.col("_ch")) & (F.col("uf_efetiva") == F.col("_uf")), "left",
        )
        .join(unicos, (F.col("uf_efetiva").isNull()) & (F.col("cidade_chave") == F.col("_chave_unica")), "left")
        .withColumn("municipio_id", F.coalesce("apelido_municipio_id", "_mid_uf", "_mid_unico").cast("bigint"))
        .drop("apelido_chave", "apelido_uf", "apelido_municipio_id", "_mid_uf", "_ch", "_uf", "_chave_unica", "_mid_unico")
    )
    return (
        base.join(m.drop("municipio_chave"), "municipio_id", "left")
        .withColumn("cidade", F.coalesce(F.col("municipio_nome"), F.initcap(F.trim(F.col(coluna_cidade)))))
        .withColumn("uf", F.coalesce(F.col("municipio_uf"), F.col("uf_efetiva")))
        .withColumn("regiao", F.col("municipio_regiao"))
        .withColumn("cidade_reconhecida", F.col("municipio_id").isNotNull())
        .drop("municipio_nome", "municipio_uf", "municipio_regiao")
    )
