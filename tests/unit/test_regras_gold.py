from datetime import date, timedelta

import pytest

from utilities.regras_gold import (
    classificar,
    demanda_base,
    efeito_confirmado,
    fator_diario,
    indice_14d,
    montar_motivo,
    ocorrencias_elegiveis,
    perfil_semanal,
    projetar_estoque,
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
    assert r[E3 - timedelta(days=3)].data_central == E3
    assert r[E3 - timedelta(days=20)].data_central == E3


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


FOTO = date(2026, 9, 30)


def fotos_df(spark, estoque):
    return spark.createDataFrame(
        [(1, 1, "PA", 1, FOTO, float(estoque))],
        "produto_id long, cd_id long, uf string, categoria_id long, data_foto date, estoque_disponivel double",
    )


def fatores_df(spark, especiais=None):
    linhas = []
    for i in range(-27, 29):
        dia = FOTO + timedelta(days=i)
        f, codigo, centro = (especiais or {}).get(dia, (1.0, None, None))
        linhas.append(("PA", 1, FOTO, dia, f, codigo, centro))
    return spark.createDataFrame(
        linhas,
        "uf string, categoria_id long, data_foto date, dia date, f double, evento_codigo string, data_central date",
    )


def demanda_df(spark, base):
    return spark.createDataFrame(
        [(1, 1, FOTO, float(base))], "produto_id long, cd_id long, data_foto date, demanda_base_dia double"
    )


def chegadas_df(spark, chegadas):
    return spark.createDataFrame(
        [(1, 1, FOTO, FOTO + timedelta(days=dia), float(qtd)) for dia, qtd in chegadas],
        "produto_id long, cd_id long, data_foto date, chegada date, qtd double",
    )


def projetar(spark, estoque, base, chegadas=(), especiais=None):
    return projetar_estoque(
        fotos_df(spark, estoque),
        demanda_df(spark, base),
        chegadas_df(spark, chegadas),
        fatores_df(spark, especiais),
    ).first()


def serie_pedidos(spark, dias_e_quantidades):
    return spark.createDataFrame(
        [(1, 1, FOTO - timedelta(days=d), float(q)) for d, q in dias_e_quantidades],
        "produto_id long, cd_id long, dia date, qtd_pedida double",
    )


def test_ruptura_no_primeiro_dia_do_horizonte(spark):
    r = projetar(spark, 5, 10)
    assert r.data_prevista_ruptura == FOTO + timedelta(days=1)
    assert r.dias_ate_ruptura == 1
    assert float(r.min_estoque_projetado) == pytest.approx(-275.0)


def test_ruptura_no_ultimo_dia_do_horizonte(spark):
    r = projetar(spark, 275, 10)
    assert r.data_prevista_ruptura == FOTO + timedelta(days=28)
    assert r.dias_ate_ruptura == 28
    assert float(r.min_estoque_projetado) == pytest.approx(-5.0)


def test_estoque_que_chega_exatamente_a_zero_nao_rompe(spark):
    r = projetar(spark, 280, 10)
    assert r.data_prevista_ruptura is None
    assert r.dias_ate_ruptura is None
    assert float(r.min_estoque_projetado) == pytest.approx(0.0)


def test_chegada_dentro_do_horizonte_evita_a_ruptura(spark):
    r = projetar(spark, 5, 10, chegadas=[(1, 400)])
    assert r.data_prevista_ruptura is None
    assert float(r.min_estoque_projetado) == pytest.approx(125.0)


def test_chegada_depois_da_ruptura_nao_a_evita(spark):
    r = projetar(spark, 55, 10, chegadas=[(11, 100)])
    assert r.data_prevista_ruptura == FOTO + timedelta(days=6)


def test_chegada_fora_do_horizonte_nao_conta(spark):
    r = projetar(spark, 5, 10, chegadas=[(29, 1000)])
    assert r.data_prevista_ruptura == FOTO + timedelta(days=1)


def test_posicoes_semanais_do_estoque_projetado(spark):
    r = projetar(spark, 300, 10)
    assert float(r.estoque_projetado_semana_1) == pytest.approx(230.0)
    assert float(r.estoque_projetado_semana_2) == pytest.approx(160.0)
    assert float(r.estoque_projetado_semana_3) == pytest.approx(90.0)
    assert float(r.estoque_projetado_semana_4) == pytest.approx(20.0)
    assert float(r.demanda_projetada_semana_1) == pytest.approx(70.0)
    assert float(r.fator_semana_1) == pytest.approx(1.0)
    assert float(r.demanda_media_dia_horizonte) == pytest.approx(10.0)


def test_fator_do_evento_aumenta_a_demanda_da_semana(spark):
    especiais = {
        FOTO + timedelta(days=i): (2.0, "evento_x", FOTO + timedelta(days=10)) for i in range(8, 15)
    }
    r = projetar(spark, 300, 10, especiais=especiais)
    assert float(r.fator_semana_2) == pytest.approx(2.0)
    assert float(r.demanda_projetada_semana_2) == pytest.approx(140.0)
    assert r.evento_codigo == "evento_x"
    assert r.data_evento == FOTO + timedelta(days=10)
    assert float(r.fator_pico) == pytest.approx(2.0)


def test_evento_de_maior_efeito_e_desempate_pelo_menor_codigo(spark):
    especiais = {
        FOTO + timedelta(days=3): (1.5, "b", date(2026, 10, 3)),
        FOTO + timedelta(days=4): (1.5, "a", date(2026, 10, 4)),
        FOTO + timedelta(days=10): (1.2, "c", date(2026, 10, 10)),
    }
    r = projetar(spark, 300, 10, especiais=especiais)
    assert r.evento_codigo == "a"
    assert r.data_evento == date(2026, 10, 4)


def test_sem_evento_ativo_nao_ha_pico(spark):
    assert projetar(spark, 300, 10).evento_codigo is None


def test_demanda_base_divide_pela_soma_do_fator(spark):
    serie = serie_pedidos(spark, [(d, 10) for d in range(0, 28)])
    especiais = {FOTO - timedelta(days=d): (2.0, "e", FOTO) for d in range(0, 14)}
    r = demanda_base(fotos_df(spark, 0), serie, fatores_df(spark, especiais)).first()
    assert float(r.demanda_28d) == pytest.approx(280.0)
    assert float(r.soma_f_28d) == pytest.approx(42.0)
    assert float(r.demanda_base_dia) == pytest.approx(280.0 / 42.0)


def test_demanda_base_com_soma_do_fator_zero_ou_nula_usa_a_media_simples(spark):
    serie = serie_pedidos(spark, [(d, 10) for d in range(0, 28)])
    zero = {FOTO - timedelta(days=d): (0.0, "e", FOTO) for d in range(0, 28)}
    r = demanda_base(fotos_df(spark, 0), serie, fatores_df(spark, zero)).first()
    assert float(r.soma_f_28d) == pytest.approx(0.0)
    assert float(r.demanda_base_dia) == pytest.approx(10.0)
    sem_fatores = fatores_df(spark).filter("1 = 0")
    r = demanda_base(fotos_df(spark, 0), serie, sem_fatores).first()
    assert r.soma_f_28d is None
    assert float(r.demanda_base_dia) == pytest.approx(10.0)


def test_demanda_so_nos_91_dias_e_zero_nos_28_zera_a_base(spark):
    serie = serie_pedidos(spark, [(60, 50)])
    r = demanda_base(fotos_df(spark, 10), serie, fatores_df(spark)).first()
    assert float(r.demanda_28d) == pytest.approx(0.0)
    assert float(r.demanda_91d) == pytest.approx(50.0)
    assert float(r.demanda_base_dia) == pytest.approx(0.0)


def test_demanda_ignora_venda_fora_da_janela_de_91_dias(spark):
    serie = serie_pedidos(spark, [(91, 500), (90, 7), (0, 3)])
    r = demanda_base(fotos_df(spark, 10), serie, fatores_df(spark)).first()
    assert float(r.demanda_91d) == pytest.approx(10.0)
    assert float(r.demanda_28d) == pytest.approx(3.0)


def test_medias_e_desvio_contam_os_dias_sem_venda(spark):
    r = demanda_base(fotos_df(spark, 10), serie_pedidos(spark, [(0, 91)]), fatores_df(spark)).first()
    assert float(r.demanda_media_dia_28d) == pytest.approx(91.0 / 28.0, rel=1e-3)
    assert float(r.demanda_media_dia_91d) == pytest.approx(1.0)
    assert float(r.desvio_dia_91d) == pytest.approx(91.0 ** 0.5, rel=1e-3)


CLASSES = (
    "demanda_91d double, demanda_28d double, estoque_disponivel double, dias_ate_ruptura int, "
    "tem_regra_reposicao boolean, ponto_pedido_erp double, qtd_a_receber double"
)


def classe(spark, **dados):
    base = dict(
        demanda_91d=100.0, demanda_28d=10.0, estoque_disponivel=50.0, dias_ate_ruptura=None,
        tem_regra_reposicao=False, ponto_pedido_erp=None, qtd_a_receber=0.0,
    )
    base.update(dados)
    df = spark.createDataFrame([tuple(base.values())], CLASSES)
    return classificar(df).first().classe_risco


def test_classe_sem_giro_vem_antes_de_todas(spark):
    assert classe(spark, demanda_91d=0.0, demanda_28d=0.0, estoque_disponivel=0.0) == "SEM GIRO"
    assert classe(spark, demanda_91d=0.0, demanda_28d=0.0, dias_ate_ruptura=1) == "SEM GIRO"


def test_disponivel_zero_com_demanda_e_critico(spark):
    assert classe(spark, estoque_disponivel=0.0) == "CRÍTICO"
    assert classe(spark, estoque_disponivel=-3.0) == "CRÍTICO"


def test_disponivel_zero_sem_demanda_nos_28_dias_nao_e_critico(spark):
    assert classe(spark, estoque_disponivel=0.0, demanda_28d=0.0) == "BAIXO"


def test_faixas_de_dias_ate_a_ruptura(spark):
    esperado = {1: "CRÍTICO", 7: "CRÍTICO", 8: "ALTO", 21: "ALTO", 22: "MÉDIO", 28: "MÉDIO", None: "BAIXO"}
    assert {d: classe(spark, dias_ate_ruptura=d) for d in esperado} == esperado


def test_par_sem_regra_nao_entra_no_criterio_do_ponto_de_pedido(spark):
    assert classe(spark, tem_regra_reposicao=False, ponto_pedido_erp=100.0) == "BAIXO"
    assert classe(spark, tem_regra_reposicao=True, ponto_pedido_erp=100.0) == "MÉDIO"


def test_ponto_de_pedido_nao_vale_com_compra_aberta(spark):
    assert classe(spark, tem_regra_reposicao=True, ponto_pedido_erp=100.0, qtd_a_receber=40.0) == "BAIXO"


def test_estoque_igual_ao_ponto_de_pedido_nao_e_abaixo_dele(spark):
    assert classe(spark, tem_regra_reposicao=True, ponto_pedido_erp=50.0, estoque_disponivel=50.0) == "BAIXO"


def test_ordem_das_classes_critico_vence_o_ponto_de_pedido(spark):
    assert classe(spark, dias_ate_ruptura=3, tem_regra_reposicao=True, ponto_pedido_erp=100.0) == "CRÍTICO"
    assert classe(spark, dias_ate_ruptura=10, tem_regra_reposicao=True, ponto_pedido_erp=100.0) == "ALTO"


MOTIVO = (
    "classe_risco string, estoque_disponivel double, cobertura_dias double, qtd_a_receber double, "
    "proxima_chegada_qtd double, proxima_chegada_data date, qtd_compra_atrasada double, "
    "atraso_mediano_fornecedor_dias double, evento_no_horizonte string, data_evento_horizonte date, "
    "fator_pico_horizonte double, demanda_possivelmente_subestimada boolean, dias_sem_estoque_28d int"
)


def motivo(spark, **dados):
    base = dict(
        classe_risco="BAIXO", estoque_disponivel=100.0, cobertura_dias=50.0, qtd_a_receber=0.0,
        proxima_chegada_qtd=None, proxima_chegada_data=None, qtd_compra_atrasada=0.0,
        atraso_mediano_fornecedor_dias=0.0, evento_no_horizonte=None, data_evento_horizonte=None,
        fator_pico_horizonte=None, demanda_possivelmente_subestimada=False, dias_sem_estoque_28d=0,
    )
    base.update(dados)
    df = spark.createDataFrame([tuple(base.values())], MOTIVO)
    return montar_motivo(df).first().motivo_risco


def test_motivo_completo_na_ordem_do_plano(spark):
    texto = motivo(
        spark, classe_risco="CRÍTICO", estoque_disponivel=30.0, cobertura_dias=3.4, qtd_a_receber=300.0,
        proxima_chegada_qtd=300.0, proxima_chegada_data=date(2026, 10, 12),
        atraso_mediano_fornecedor_dias=4.0, evento_no_horizonte="Círio",
        data_evento_horizonte=date(2026, 10, 11), fator_pico_horizonte=2.3,
    )
    assert texto == (
        "Disponível cobre 3 dias; próxima compra de 300 un. prevista para 12/10; "
        "o fornecedor atrasa 4 dias em mediana; Círio em 11/10 com fator de 2,3×"
    )


def test_motivo_sem_estoque_e_sem_compra(spark):
    assert motivo(spark, estoque_disponivel=0.0, cobertura_dias=0.0) == "Sem estoque disponível; sem compra aberta"


def test_motivo_sem_giro(spark):
    assert motivo(spark, classe_risco="SEM GIRO") == "Sem venda nos últimos 91 dias"


def test_motivo_sem_demanda_projetada(spark):
    assert motivo(spark, estoque_disponivel=1250.0, cobertura_dias=None) == (
        "Disponível de 1.250 un., sem venda nos últimos 28 dias; sem compra aberta"
    )


def test_motivo_com_menos_de_um_dia_e_com_um_dia(spark):
    assert motivo(spark, cobertura_dias=0.4).startswith("Disponível cobre menos de 1 dia;")
    assert motivo(spark, cobertura_dias=1.5).startswith("Disponível cobre 1 dia;")


def test_motivo_cita_compra_atrasada_e_demanda_subestimada(spark):
    texto = motivo(
        spark, qtd_a_receber=200.0, proxima_chegada_qtd=80.0, proxima_chegada_data=date(2026, 10, 5),
        qtd_compra_atrasada=120.0, demanda_possivelmente_subestimada=True, dias_sem_estoque_28d=9,
    )
    assert "120 un. em compra atrasada" in texto
    assert texto.endswith("demanda possivelmente subestimada: 9 dias sem estoque em 28")


def test_motivo_so_cita_o_evento_com_fator_alto_e_o_fornecedor_com_atraso(spark):
    sem_evento = motivo(
        spark, evento_no_horizonte="Natal", data_evento_horizonte=date(2026, 12, 25), fator_pico_horizonte=1.05
    )
    assert "Natal" not in sem_evento
    com_evento = motivo(
        spark, evento_no_horizonte="Natal", data_evento_horizonte=date(2026, 12, 25), fator_pico_horizonte=1.1
    )
    assert com_evento.endswith("Natal em 25/12 com fator de 1,1×")
    sem_atraso = motivo(
        spark, qtd_a_receber=10.0, proxima_chegada_qtd=10.0, proxima_chegada_data=date(2026, 10, 5),
        atraso_mediano_fornecedor_dias=0.4,
    )
    assert "fornecedor atrasa" not in sem_atraso


from utilities.regras_historico import (
    base_diaria,
    com_rotulos,
    compras_abertas_nas_fotos,
    demanda_historica,
    elegiveis,
    janelas_na_base,
    medidas_fornecedor,
    observacoes_nas_fotos,
)

H_FOTO = date(2026, 6, 1)
CAMPOS_FOTO = (
    "estoque_final",
    "demanda_28d",
    "demanda_91d",
    "desvio_dia_91d",
    "cv_91d",
    "razao_28d_91d",
    "dias_desde_ultima_venda",
    "demanda_base_dia",
    "dias_sem_estoque_28d",
)


def historico_razao_e_vendas(spark, ate):
    estoque, vendas = [], []
    dia = H_FOTO - timedelta(days=120)
    while dia <= ate:
        offset = (dia - H_FOTO).days
        estoque.append((1, 1, dia, 1, "PA", float(10 + abs(offset) % 7), 3.0))
        vendas.append((1, 1, dia, float(1 + offset % 5)))
        dia += timedelta(days=1)
    e = spark.createDataFrame(
        estoque,
        "produto_id long, cd_id long, dia date, categoria_id long, uf string, estoque_final double, qtd_saida_venda double",
    )
    v = spark.createDataFrame(vendas, "produto_id long, cd_id long, dia date, qtd_pedida double")
    return e, v


def historico_fatores(spark):
    return spark.createDataFrame(
        [("PA", 1, H_FOTO, H_FOTO - timedelta(days=i), 1.0) for i in range(28)],
        "uf string, categoria_id long, data_foto date, dia date, f double",
    )


def foto_historica(spark, ate):
    e, v = historico_razao_e_vendas(spark, ate)
    janelas = janelas_na_base(base_diaria(e, v))
    datas = spark.createDataFrame([(H_FOTO, True)], "data_foto date, eh_foto_atual boolean")
    obs = com_rotulos(elegiveis(observacoes_nas_fotos(janelas, datas)))
    return demanda_historica(obs, historico_fatores(spark)).first()


def test_foto_historica_nao_usa_fatos_posteriores_ao_dia(spark):
    completo = foto_historica(spark, H_FOTO + timedelta(days=30))
    ate_a_foto = foto_historica(spark, H_FOTO)
    assert ate_a_foto.janela_completa is False
    assert completo.janela_completa is True
    for campo in CAMPOS_FOTO:
        assert getattr(completo, campo) == pytest.approx(getattr(ate_a_foto, campo)), campo


def test_medidas_do_fornecedor_na_foto_ignoram_recebimento_posterior(spark):
    recebimentos = spark.createDataFrame(
        [
            (1, H_FOTO - timedelta(days=20), -1.0, "2026-04-01 08:00:00"),
            (1, H_FOTO - timedelta(days=10), 2.0, "2026-05-01 08:00:00"),
            (1, H_FOTO + timedelta(days=10), 90.0, "2026-05-01 08:00:00"),
        ],
        "fornecedor_id long, dia_recebimento date, dias_atraso double, data_aprovacao_local string",
    )
    datas = spark.createDataFrame([(H_FOTO, True)], "data_foto date, eh_foto_atual boolean")
    por_fornecedor, _ = medidas_fornecedor(recebimentos, datas)
    r = por_fornecedor.first()
    assert float(r.atraso_mediano_dias) == pytest.approx(0.5)
    assert float(r.pct_no_prazo) == pytest.approx(0.5)


def test_compra_aberta_na_foto_conta_recebimento_posterior_e_ignora_cancelado(spark):
    itens = spark.createDataFrame(
        [
            (10, 1, 1, 1, 5.0, date(2026, 5, 20), "2026-05-01 08:00:00", True, "purchase"),
            (11, 1, 2, 1, 7.0, date(2026, 5, 25), "2026-05-02 08:00:00", True, "cancel"),
            (12, 2, 3, 1, 8.0, date(2026, 7, 1), "2026-06-15 08:00:00", True, "purchase"),
            (13, 3, 1, 1, 0.0, date(2026, 5, 30), "2026-05-03 08:00:00", True, "purchase"),
        ],
        "item_compra_id long, fornecedor_id long, produto_id long, cd_id long, qtd_pendente double, "
        "dia_previsto date, data_aprovacao_local string, eh_confirmado boolean, estado string",
    )
    movimentos = spark.createDataFrame(
        [
            (10, date(2026, 6, 10), 20.0, "compra_recebida", True),
            (10, date(2026, 6, 3), 1.0, "compra_recebida", False),
            (11, date(2026, 6, 5), 50.0, "compra_recebida", True),
            (13, date(2026, 6, 2), 30.0, "transferencia_recebida", True),
        ],
        "item_compra_id long, dia_movimento date, quantidade double, tipo_movimento string, afeta_estoque boolean",
    )
    datas = spark.createDataFrame(
        [(date(2026, 6, 1), True), (date(2026, 6, 30), True)], "data_foto date, eh_foto_atual boolean"
    )
    r = compras_abertas_nas_fotos(itens, movimentos, datas)
    em_m = {x.item_compra_id: float(x.qtd_aberta) for x in r.where("data_foto = date '2026-06-01'").collect()}
    em_fim = {x.item_compra_id: float(x.qtd_aberta) for x in r.where("data_foto = date '2026-06-30'").collect()}
    assert em_m == {10: 25.0}
    assert em_fim == {10: 5.0, 12: 8.0}
