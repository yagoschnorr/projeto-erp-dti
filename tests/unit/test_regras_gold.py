from datetime import date, timedelta

import pytest

from utilities.regras_gold import (
    efeito_confirmado,
    fator_diario,
    indice_14d,
    ocorrencias_elegiveis,
    perfil_semanal,
    serie_densa,
    versoes_fator,
)

CHAVES = ["uf", "categoria_id"]
E1 = date(2024, 6, 30)
E2 = date(2025, 6, 30)
E3 = date(2026, 6, 30)


def serie_com_picos(spark, picos, categorias=(1, 2, 3)):
    linhas = []
    dia = date(2024, 1, 1)
    while dia <= date(2026, 12, 31):
        for categoria in categorias:
            qtd = 10.0
            for evento, multiplo in picos.get(categoria, []):
                if evento - timedelta(days=14) <= dia <= evento - timedelta(days=1):
                    qtd = 10.0 * multiplo
            linhas.append(("PA", categoria, dia, qtd))
        dia += timedelta(days=1)
    return spark.createDataFrame(linhas, "uf string, categoria_id long, dia date, qtd_pedida double")


def ocorrencias(spark, datas):
    return spark.createDataFrame(
        [("PA", "evento_x", d) for d in datas], "uf string, evento_codigo string, data_central date"
    )


@pytest.fixture(scope="module")
def cenario(spark):
    picos = {1: [(E1, 2), (E2, 4)], 2: [(E1, 2), (E2, 4)]}
    serie = serie_com_picos(spark, picos)
    oc = ocorrencias(spark, [E1, E2])
    indices = indice_14d(serie, oc, CHAVES)
    perfis = perfil_semanal(serie, oc, CHAVES)
    versoes = versoes_fator(perfis, indices, CHAVES, ["uf"])
    return {"serie": serie, "oc": oc, "indices": indices, "perfis": perfis, "versoes": versoes}


def test_serie_densa_preenche_zero_nos_dias_sem_venda(spark):
    df = spark.createDataFrame(
        [("PA", 1, date(2026, 1, 1), 5.0), ("PA", 1, date(2026, 1, 4), 7.0), ("PA", 2, date(2026, 1, 2), 3.0)],
        "uf string, categoria_id long, dia date, qtd_pedida double",
    )
    r = serie_densa(df, CHAVES, ["qtd_pedida"], "2026-01-01", "2026-01-05")
    assert r.count() == 10
    por_dia = {(x.categoria_id, x.dia): x.qtd_pedida for x in r.collect()}
    assert por_dia[(1, date(2026, 1, 2))] == 0
    assert por_dia[(1, date(2026, 1, 4))] == 7.0
    assert por_dia[(2, date(2026, 1, 5))] == 0
    assert min(x.dia for x in r.collect()) == date(2026, 1, 1)
    assert max(x.dia for x in r.collect()) == date(2026, 1, 5)


def test_serie_densa_aceita_limites_em_dataframe(spark):
    df = spark.createDataFrame([("PA", 1, date(2026, 1, 2), 5.0)], "uf string, categoria_id long, dia date, qtd_pedida double")
    inicio = df.agg({"dia": "min"})
    fim = spark.createDataFrame([(date(2026, 1, 4),)], "d date")
    assert serie_densa(df, CHAVES, ["qtd_pedida"], inicio, fim).count() == 3


def test_indice_14d_e_a_razao_entre_a_janela_e_a_base(cenario):
    r = {(x.categoria_id, x.data_central): float(x.indice_14d) for x in cenario["indices"].collect()}
    assert r[(1, E1)] == pytest.approx(2.0)
    assert r[(1, E2)] == pytest.approx(4.0)
    assert r[(3, E1)] == pytest.approx(1.0)


def test_indice_14d_com_base_zero_fica_nulo(spark):
    linhas = []
    dia = date(2024, 1, 1)
    while dia <= date(2024, 12, 31):
        qtd = 5.0 if E1 - timedelta(days=14) <= dia <= E1 - timedelta(days=1) else 0.0
        linhas.append(("PA", 1, dia, qtd))
        dia += timedelta(days=1)
    serie = spark.createDataFrame(linhas, "uf string, categoria_id long, dia date, qtd_pedida double")
    r = indice_14d(serie, ocorrencias(spark, [E1]), CHAVES).first()
    assert r.indice_14d is None


def test_perfil_semanal_mede_cada_semana_contra_a_base(cenario):
    r = {
        (x.categoria_id, x.data_central, x.semana_relativa): float(x.razao)
        for x in cenario["perfis"].collect()
    }
    assert sorted({k[2] for k in r}) == [-3, -2, -1, 0, 1]
    assert r[(1, E1, 0)] == pytest.approx(2.0)
    assert r[(1, E1, -1)] == pytest.approx(2.0)
    assert r[(1, E1, -2)] == pytest.approx(1.0)
    assert r[(1, E1, -3)] == pytest.approx(1.0)
    assert r[(1, E1, 1)] == pytest.approx(1.0)
    assert r[(1, E2, 0)] == pytest.approx(4.0)


def test_perfil_semanal_com_base_zero_vale_um(spark):
    linhas = []
    dia = date(2024, 1, 1)
    while dia <= date(2024, 12, 31):
        qtd = 5.0 if E1 - timedelta(days=7) <= dia <= E1 - timedelta(days=1) else 0.0
        linhas.append(("PA", 1, dia, qtd))
        dia += timedelta(days=1)
    serie = spark.createDataFrame(linhas, "uf string, categoria_id long, dia date, qtd_pedida double")
    r = {x.semana_relativa: float(x.razao) for x in perfil_semanal(serie, ocorrencias(spark, [E1]), CHAVES).collect()}
    assert set(r.values()) == {1.0}


def test_efeito_confirmado_exige_todas_as_ocorrencias_acima_do_minimo(spark):
    indices = spark.createDataFrame(
        [
            ("a", "e", 1.5), ("a", "e", 1.4), ("a", "e", 1.3),
            ("b", "e", 1.5), ("b", "e", 1.0),
            ("c", "e", 3.0),
            ("d", "e", 1.2), ("d", "e", 1.2),
        ],
        "categoria string, evento_codigo string, indice_14d double",
    )
    r = {x.categoria: x for x in efeito_confirmado(indices, ["categoria", "evento_codigo"]).collect()}
    assert r["a"].efeito_confirmado is True
    assert r["a"].ocorrencias == 3
    assert r["a"].indice_14d_minimo == pytest.approx(1.3)
    assert r["b"].efeito_confirmado is False
    assert r["c"].efeito_confirmado is False
    assert r["d"].efeito_confirmado is False


def test_efeito_confirmado_com_indice_nulo_nao_confirma(spark):
    indices = spark.createDataFrame(
        [("a", "e", 2.0), ("a", "e", None)], "categoria string, evento_codigo string, indice_14d double"
    )
    assert efeito_confirmado(indices, ["categoria", "evento_codigo"]).first().efeito_confirmado is False


def test_ocorrencia_so_entra_sete_dias_depois_do_evento(spark):
    oc = ocorrencias(spark, [E1, E2])
    assert ocorrencias_elegiveis(oc, E2 + timedelta(days=6), date(2024, 1, 1)).count() == 1
    assert ocorrencias_elegiveis(oc, E2 + timedelta(days=7), date(2024, 1, 1)).count() == 2


def test_ocorrencia_sem_historico_suficiente_nao_entra(spark):
    oc = ocorrencias(spark, [E1, E2])
    primeiro = E1 - timedelta(days=76)
    assert [x.data_central for x in ocorrencias_elegiveis(oc, date(2026, 1, 1), primeiro).collect()] == [E2]
    assert ocorrencias_elegiveis(oc, date(2026, 1, 1), E1 - timedelta(days=77)).count() == 2


def test_versoes_trazem_so_as_ocorrencias_anteriores(cenario):
    semana0 = [x for x in cenario["versoes"].collect() if x.categoria_id == 1 and x.semana_relativa == 0]
    semana0.sort(key=lambda x: x.valido_desde)
    v1, v2 = semana0
    assert v1.valido_desde == E1 + timedelta(days=7)
    assert v1.ocorrencias == 1
    assert float(v1.fator) == pytest.approx(2.0)
    assert v1.valido_ate == E2 + timedelta(days=6)
    assert v2.valido_desde == E2 + timedelta(days=7)
    assert v2.ocorrencias == 2
    assert float(v2.fator) == pytest.approx(3.0)
    assert v2.valido_ate is None


def test_versao_so_confirma_com_duas_ocorrencias_e_ativa_com_duas_categorias(cenario):
    por_versao = {}
    for x in cenario["versoes"].collect():
        if x.semana_relativa == 0:
            por_versao[(x.categoria_id, x.ocorrencias)] = x
    assert por_versao[(1, 1)].efeito_confirmado is False
    assert por_versao[(1, 1)].evento_ativo is False
    assert por_versao[(1, 2)].efeito_confirmado is True
    assert por_versao[(2, 2)].efeito_confirmado is True
    assert por_versao[(3, 2)].efeito_confirmado is False
    assert por_versao[(3, 2)].evento_ativo is True
    assert float(por_versao[(3, 2)].fator) == pytest.approx(1.0)


def test_evento_com_uma_categoria_confirmada_nao_fica_ativo(spark):
    picos = {1: [(E1, 2), (E2, 4)]}
    serie = serie_com_picos(spark, picos)
    oc = ocorrencias(spark, [E1, E2])
    indices = indice_14d(serie, oc, CHAVES)
    perfis = perfil_semanal(serie, oc, CHAVES)
    v = versoes_fator(perfis, indices, CHAVES, ["uf"]).filter("valido_ate IS NULL").collect()
    assert {x.categoria_id: x.efeito_confirmado for x in v if x.semana_relativa == 0} == {1: True, 2: False, 3: False}
    assert all(x.evento_ativo is False for x in v)


def test_fator_diario_cobre_56_dias_e_categoria_sem_pico_fica_em_um(spark, cenario):
    fotos = spark.createDataFrame([("PA", 3, date(2026, 6, 10))], "uf string, categoria_id long, data_foto date")
    oc = ocorrencias(spark, [E1, E2, E3])
    r = {x.dia: x for x in fator_diario(fotos, cenario["versoes"], oc).collect()}
    assert len(r) == 56
    assert min(r) == date(2026, 6, 10) - timedelta(days=27)
    assert max(r) == date(2026, 6, 10) + timedelta(days=28)
    assert all(float(x.f) == pytest.approx(1.0) for x in r.values())


def test_fator_diario_usa_o_fator_das_ocorrencias_ja_concluidas(spark, cenario):
    fotos = spark.createDataFrame([("PA", 1, date(2026, 6, 10))], "uf string, categoria_id long, data_foto date")
    oc = ocorrencias(spark, [E1, E2, E3])
    r = {x.dia: x for x in fator_diario(fotos, cenario["versoes"], oc).collect()}
    assert float(r[E3 - timedelta(days=3)].f) == pytest.approx(3.0)
    assert float(r[E3 - timedelta(days=10)].f) == pytest.approx(3.0)
    assert float(r[E3 - timedelta(days=20)].f) == pytest.approx(1.0)
    assert float(r[E3 + timedelta(days=5)].f) == pytest.approx(1.0)
    assert r[E3 - timedelta(days=3)].evento_codigo == "evento_x"


def test_fator_diario_antes_da_segunda_ocorrencia_concluir_o_evento_nao_esta_ativo(spark, cenario):
    foto = E2 + timedelta(days=6)
    fotos = spark.createDataFrame([("PA", 1, foto)], "uf string, categoria_id long, data_foto date")
    oc = ocorrencias(spark, [E1, E2])
    r = fator_diario(fotos, cenario["versoes"], oc).collect()
    assert all(float(x.f) == pytest.approx(1.0) for x in r)


def test_fator_diario_escolhe_o_evento_de_maior_efeito_e_desempata_pelo_codigo(spark):
    fotos = spark.createDataFrame([("PA", 1, date(2026, 6, 10))], "uf string, categoria_id long, data_foto date")
    dia = date(2026, 6, 20)
    oc = spark.createDataFrame(
        [("PA", "b", dia + timedelta(days=3)), ("PA", "a", dia + timedelta(days=3)), ("PA", "c", dia + timedelta(days=3))],
        "uf string, evento_codigo string, data_central date",
    )
    linhas = []
    for evento, fator in (("a", 1.5), ("b", 1.5), ("c", 1.2)):
        linhas.append(("PA", 1, evento, 0, date(2026, 1, 1), None, fator, True))
    versoes = spark.createDataFrame(
        linhas,
        "uf string, categoria_id long, evento_codigo string, semana_relativa int, valido_desde date, valido_ate date, fator double, evento_ativo boolean",
    )
    r = {x.dia: x for x in fator_diario(fotos, versoes, oc).collect()}
    assert r[dia].evento_codigo == "a"
    assert float(r[dia].f) == pytest.approx(1.5)
