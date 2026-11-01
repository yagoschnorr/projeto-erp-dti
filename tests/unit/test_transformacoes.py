from datetime import datetime

from utilities.transformacoes import (
    chave_cidade,
    deduplicar,
    dia_local,
    email_valido,
    mascarar_documento,
    normalizar_email,
    preparar,
    reconhecer_municipio,
    so_digitos,
    texto_pt,
    uf_do_sufixo,
    valor_da_empresa,
)
from pyspark.sql import functions as F

CONTROLE_SCHEMA = "_extracao string, tipo string"


def test_entrega_incremental_atualiza_e_acrescenta(spark):
    controle = spark.createDataFrame([("2026-09-30", "completa"), ("2026-10-31", "incremental")], CONTROLE_SCHEMA)
    df = spark.createDataFrame(
        [(1, "velho", "2026-09-30"), (2, "igual", "2026-09-30"), (1, "novo", "2026-10-31"), (3, "novo", "2026-10-31")],
        "id int, v string, _extracao string",
    )
    r = {x.id: x.v for x in preparar(df, controle).collect()}
    assert r == {1: "novo", 2: "igual", 3: "novo"}


def test_entrega_completa_nova_descarta_o_que_sumiu(spark):
    controle = spark.createDataFrame([("2026-09-30", "completa"), ("2026-10-31", "completa")], CONTROLE_SCHEMA)
    df = spark.createDataFrame(
        [(1, "2026-09-30"), (2, "2026-09-30"), (1, "2026-10-31")], "id int, _extracao string"
    )
    assert [x.id for x in preparar(df, controle).collect()] == [1]


def test_modo_snapshot_usa_so_a_extracao_mais_recente_da_tabela(spark):
    controle = spark.createDataFrame([("2026-09-30", "completa"), ("2026-10-31", "incremental")], CONTROLE_SCHEMA)
    df = spark.createDataFrame([(1, "2026-09-30"), (2, "2026-10-31")], "id int, _extracao string")
    assert [x.id for x in preparar(df, controle, modo="snapshot").collect()] == [2]


def test_deduplicar_mantem_uma_copia_de_linhas_identicas(spark):
    linha = (1, 5.0, datetime(2024, 1, 1))
    df = spark.createDataFrame([linha, linha], "id int, quantity double, write_date timestamp_ntz")
    assert deduplicar(df).count() == 1


def test_deduplicar_fica_com_a_escrita_mais_recente(spark):
    df = spark.createDataFrame(
        [(1, "velho", datetime(2024, 1, 1)), (1, "novo", datetime(2025, 1, 1))],
        "id int, v string, write_date timestamp_ntz",
    )
    assert deduplicar(df).first().v == "novo"


def test_deduplicar_funciona_sem_write_date(spark):
    df = spark.createDataFrame([(1, "a"), (1, "a"), (2, "b")], "id int, v string")
    assert deduplicar(df).count() == 2


def test_pedido_das_22h30_de_segunda_fica_na_segunda_em_belem(spark):
    df = spark.createDataFrame([(datetime(2026, 9, 29, 1, 30),)], "date_order timestamp_ntz")
    assert str(df.select(dia_local("date_order", F.lit("America/Belem")).alias("d")).first().d) == "2026-09-28"


def test_fuso_por_linha_respeita_o_cd(spark):
    df = spark.createDataFrame(
        [(datetime(2026, 9, 29, 3, 30), "America/Belem"), (datetime(2026, 9, 29, 3, 30), "America/Manaus")],
        "ts timestamp_ntz, fuso string",
    )
    dias = [str(r.d) for r in df.select(dia_local("ts", F.col("fuso")).alias("d")).collect()]
    assert dias == ["2026-09-29", "2026-09-28"]


def test_texto_pt_usa_pt_br_e_cai_para_en_us(spark):
    df = spark.createDataFrame(
        [('{"en_US": "Units", "pt_BR": "Unidades"}',), ('{"en_US": "kg"}',)], "name string"
    )
    assert [r.t for r in df.select(texto_pt("name").alias("t")).collect()] == ["Unidades", "kg"]


def test_valor_da_empresa_le_o_custo_da_empresa_1(spark):
    df = spark.createDataFrame([('{"1": 12.34}',)], "standard_price string")
    assert df.select(valor_da_empresa("standard_price", "1").alias("c")).first().c == 12.34


def test_so_digitos_limpa_os_quatro_formatos_de_documento(spark):
    df = spark.createDataFrame(
        [("12.345.678/0001-90",), ("123.456.789-01",), ("12345678000190",), ("",)], "vat string"
    )
    assert [r.d for r in df.select(so_digitos("vat").alias("d")).collect()] == [
        "12345678000190", "12345678901", "12345678000190", None,
    ]


def test_email_com_espaco_antes_do_arroba_vira_valido(spark):
    df = spark.createDataFrame([(" financeiro @Loja.com.br",)], "email string")
    r = df.select(normalizar_email("email").alias("e")).select("e", email_valido("e").alias("ok")).first()
    assert (r.e, r.ok) == ("financeiro@loja.com.br", True)


def test_mascara_mantem_os_dois_ultimos_digitos(spark):
    df = spark.createDataFrame([("12345678901",)], "doc string")
    assert df.select(mascarar_documento("doc").alias("m")).first().m == "*********01"


def test_grafias_de_belem_viram_a_mesma_chave(spark):
    grafias = ["BELEM", "BELEM-PA", "BELÉM", "Belem", "Belém", "Belém ", "Belém-PA", "belém"]
    df = spark.createDataFrame([(g,) for g in grafias], "city string")
    assert {r.k for r in df.select(chave_cidade("city").alias("k")).collect()} == {"belem"}


def test_chave_tira_sufixo_de_qualquer_uf_e_pontuacao(spark):
    df = spark.createDataFrame(
        [("Teresina-PI",), ("São Paulo / sp",), ("Igarapé-Miri",), ("Igarape Miri",), ("Pau D'Arco",)], "city string"
    )
    assert [r.k for r in df.select(chave_cidade("city").alias("k")).collect()] == [
        "teresina", "sao paulo", "igarape miri", "igarape miri", "pau d arco",
    ]


def test_uf_do_sufixo_so_aceita_sigla_valida(spark):
    df = spark.createDataFrame([("Teresina-PI",), ("Belém-pa",), ("Mogi-Mirim",), ("Belém",)], "city string")
    assert [r.u for r in df.select(uf_do_sufixo("city").alias("u")).collect()] == ["PI", "PA", None, None]


def _municipios(spark):
    linhas = [
        (1501402, "Belém", "PA", "Norte"),
        (1502202, "Capanema", "PA", "Norte"),
        (4104501, "Capanema", "PR", "Sul"),
        (2211001, "Teresina", "PI", "Nordeste"),
        (1600303, "Macapá", "AP", "Norte"),
        (1506500, "Santa Izabel do Pará", "PA", "Norte"),
    ]
    df = spark.createDataFrame(linhas, "municipio_id bigint, municipio_nome string, municipio_uf string, municipio_regiao string")
    return df.withColumn("municipio_chave", chave_cidade("municipio_nome"))


def _apelidos(spark, itens=()):
    return spark.createDataFrame(list(itens), "apelido_chave string, apelido_uf string, apelido_municipio_id bigint")


def test_reconhece_clientes_de_outros_estados(spark):
    df = spark.createDataFrame(
        [(1, "BELÉM-PA", "PA"), (2, "Capanema", "PR"), (3, "Capanema", "PA"), (4, "Teresina-PI", None),
         (5, "Macapa", "AP"), (6, "Cidade Inventada", "PA")],
        "id int, city string, uf string",
    )
    r = {x.id: (x.municipio_id, x.cidade, x.uf, x.cidade_reconhecida)
         for x in reconhecer_municipio(df, "city", "uf", _municipios(spark), _apelidos(spark)).collect()}
    assert r == {
        1: (1501402, "Belém", "PA", True),
        2: (4104501, "Capanema", "PR", True),
        3: (1502202, "Capanema", "PA", True),
        4: (2211001, "Teresina", "PI", True),
        5: (1600303, "Macapá", "AP", True),
        6: (None, "Cidade Inventada", "PA", False),
    }


def test_nome_repetido_entre_estados_sem_uf_nao_e_adivinhado(spark):
    df = spark.createDataFrame([(1, "Capanema", None), (2, "Teresina", None)], "id int, city string, uf string")
    r = {x.id: x.municipio_id for x in reconhecer_municipio(df, "city", "uf", _municipios(spark), _apelidos(spark)).collect()}
    assert r == {1: None, 2: 2211001}


def test_apelido_manual_resolve_abreviacao(spark):
    df = spark.createDataFrame([(1, "Sta. Izabel do Pará", "PA")], "id int, city string, uf string")
    apelidos = _apelidos(spark, [("sta izabel do para", "PA", 1506500)])
    r = reconhecer_municipio(df, "city", "uf", _municipios(spark), apelidos).first()
    assert (r.municipio_id, r.cidade) == (1506500, "Santa Izabel do Pará")
