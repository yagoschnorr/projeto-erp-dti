from pyspark import pipelines as dp
from pyspark.sql import functions as F

CAT = spark.conf.get("projeto_erp.catalogo")

CONTRATO_MANIFESTO = "data_corte STRING, tipo STRING, observacao STRING"

_UF = "STRUCT<id: BIGINT, sigla: STRING, nome: STRING, regiao: STRUCT<id: BIGINT, sigla: STRING, nome: STRING>>"
CONTRATO_FERIADO = "data STRING, nome STRING, uf STRING"
CONTRATO_EVENTO = (
    "evento_codigo STRING, nome STRING, tipo STRING, abrangencia STRING, uf STRING, cd_sigla STRING, "
    "ano INT, data_central STRING, confianca_data STRING, fonte STRING"
)
CONTRATO_IBGE = (
    "id BIGINT, nome STRING, "
    f"microrregiao STRUCT<id: BIGINT, nome: STRING, mesorregiao: STRUCT<id: BIGINT, nome: STRING, UF: {_UF}>>, "
    f"`regiao-imediata` STRUCT<id: BIGINT, nome: STRING, `regiao-intermediaria`: STRUCT<id: BIGINT, nome: STRING, UF: {_UF}>>"
)


def _ler_json(pasta: str, arquivos: str, contrato: str):
    return (
        spark.readStream.format("cloudFiles")
        .option("cloudFiles.format", "json")
        .option("cloudFiles.useStrictGlobber", "true")
        .option("pathGlobFilter", arquivos)
        .option("multiLine", "true")
        .option("rescuedDataColumn", "_rescued_data")
        .schema(contrato)
        .load(pasta)
        .select(
            "*",
            F.col("_metadata.file_path").alias("_arquivo_origem"),
            F.col("_metadata.file_modification_time").alias("_arquivo_modificado_em"),
            F.current_timestamp().alias("_ingerido_em"),
        )
    )


@dp.table(
    name=f"{CAT}.bronze.manifesto_extracao",
    comment="Manifesto de cada entrega do ERP (manifesto.json na pasta da extração): data de corte e tipo, completa ou incremental.",
    table_properties={"camada": "bronze", "dominio": "controle"},
)
@dp.expect("schema_conforme", "_rescued_data IS NULL")
def manifesto_extracao():
    return _ler_json(f"/Volumes/{CAT}/bronze/erp_raw/", "manifesto.json", CONTRATO_MANIFESTO).withColumn(
        "_extracao", F.regexp_extract(F.col("_arquivo_origem"), r"extracao=([0-9-]+)", 1)
    )


@dp.table(
    name=f"{CAT}.bronze.ibge_municipio",
    comment="Lista oficial de municípios do IBGE, como baixada da API de localidades. Uma pasta por versão.",
    table_properties={"camada": "bronze", "dominio": "referencia"},
)
@dp.expect_or_fail("id_presente", "id IS NOT NULL")
@dp.expect("schema_conforme", "_rescued_data IS NULL")
def ibge_municipio():
    return _ler_json(f"/Volumes/{CAT}/bronze/referencias/ibge_municipios/", "*.json", CONTRATO_IBGE).withColumn(
        "_versao", F.regexp_extract(F.col("_arquivo_origem"), r"versao=([0-9-]+)", 1)
    )


@dp.table(
    name=f"{CAT}.bronze.feriado",
    comment="Feriados nacionais e estaduais, como publicados em referencias/calendario/feriados.json. Uma pasta por versão.",
    table_properties={"camada": "bronze", "dominio": "referencia"},
)
@dp.expect_or_fail("data_presente", "data IS NOT NULL")
@dp.expect("schema_conforme", "_rescued_data IS NULL")
def feriado():
    return _ler_json(f"/Volumes/{CAT}/bronze/referencias/calendario/", "feriados.json", CONTRATO_FERIADO).withColumn(
        "_versao", F.regexp_extract(F.col("_arquivo_origem"), r"versao=([0-9-]+)", 1)
    )


@dp.table(
    name=f"{CAT}.bronze.evento_regional",
    comment="Eventos regionais e nacionais (religiosos, sazonais, locais), uma linha por ocorrência, como publicados em referencias/calendario/eventos.json. Uma pasta por versão.",
    table_properties={"camada": "bronze", "dominio": "referencia"},
)
@dp.expect_or_fail("evento_codigo_presente", "evento_codigo IS NOT NULL")
@dp.expect_or_fail("data_central_presente", "data_central IS NOT NULL")
@dp.expect("schema_conforme", "_rescued_data IS NULL")
def evento_regional():
    return _ler_json(f"/Volumes/{CAT}/bronze/referencias/calendario/", "eventos.json", CONTRATO_EVENTO).withColumn(
        "_versao", F.regexp_extract(F.col("_arquivo_origem"), r"versao=([0-9-]+)", 1)
    )
