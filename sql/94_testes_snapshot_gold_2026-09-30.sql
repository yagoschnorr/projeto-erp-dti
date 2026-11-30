USE CATALOG estoque;

SELECT current_catalog() AS catalogo;

CREATE OR REPLACE TEMPORARY VIEW snapshot_aplica_gold AS
SELECT extracao_mais_recente = '2026-09-30' AND data_referencia = DATE'2026-09-30' AS aplica,
       extracao_mais_recente,
       data_referencia
FROM silver.parametros_execucao;

SELECT CASE
         WHEN aplica THEN 'Snapshot da gold de 2026-09-30 se aplica: conferindo os números desta entrega.'
         ELSE concat('Snapshot não se aplica: entrega mais recente ', extracao_mais_recente,
                     ', data de referência ', CAST(data_referencia AS STRING), '. Nada a conferir neste arquivo.')
       END AS snapshot
FROM snapshot_aplica_gold;

DECLARE OR REPLACE VARIABLE sql_contagem_previsoes STRING;

SET VAR sql_contagem_previsoes = CASE
  WHEN (SELECT count(*) FROM information_schema.tables
        WHERE table_schema = 'gold' AND table_name IN ('previsao_demanda', 'previsao_risco_ruptura')) = 2 THEN
    'CREATE OR REPLACE TEMPORARY VIEW contagem_previsoes AS
     SELECT \'linhas: previsao_demanda\' AS verificacao, CAST(count(*) AS DECIMAL(18,2)) AS obtido FROM gold.previsao_demanda
     UNION ALL SELECT \'linhas: previsao_risco_ruptura\', count(*) FROM gold.previsao_risco_ruptura'
  ELSE
    'CREATE OR REPLACE TEMPORARY VIEW contagem_previsoes AS
     SELECT CAST(NULL AS STRING) AS verificacao, CAST(NULL AS DECIMAL(18,2)) AS obtido WHERE false'
END;

EXECUTE IMMEDIATE sql_contagem_previsoes;

CREATE OR REPLACE TEMPORARY VIEW snapshot_gold AS
WITH esperado(verificacao, esperado) AS (VALUES
  ('linhas: dim_produto', 678),
  ('linhas: dim_cd', 4),
  ('linhas: dim_municipio', 5571),
  ('linhas: dim_fornecedor', 102),
  ('linhas: dim_cliente', 8935),
  ('linhas: dim_calendario', 1462),
  ('linhas: dim_evento_regional', 64),
  ('linhas: fato_estoque_diario', 2630325),
  ('linhas: fato_vendas_diarias', 823379),
  ('linhas: fato_atendimento_cliente', 677361),
  ('linhas: fato_compras_abertas', 1350),
  ('linhas: fato_recebimento_fornecedor', 138967),
  ('linhas: fato_contas_pagar', 133190),
  ('linhas: kpi_fornecedor', 102),
  ('linhas: fator_sazonal', 525),
  ('linhas: risco_ruptura', 2492),
  ('linhas: saude_dados', 77),
  ('linhas: analise_evento_regional', 1922),
  ('linhas: perfil_evento_regional', 2675),
  ('linhas: serie_demanda_semanal', 11310),
  ('linhas: risco_ruptura_historico', 318464),
  ('linhas: previsao_demanda', 232),
  ('linhas: previsao_risco_ruptura', 1807),
  ('saude_dados: falhas', 0),
  ('saude_dados: atencao', 0),
  ('saude_dados: registrado', 3),
  ('saude_dados: ok', 74),
  ('analise_evento_regional: efeito_confirmado', 173),
  ('analise_evento_regional: sem_efeito', 1749),
  ('dim_produto: ativo e estocável', 623),
  ('dim_produto: serviços', 3),
  ('dim_produto: sem fornecedor principal', 4),
  ('dim_produto: codigo_ambiguo', 4),
  ('dim_fornecedor: com papel de fornecedor nas compras', 62),
  ('dim_cliente: pessoa física', 1582),
  ('dim_cliente: pessoa jurídica', 7353),
  ('dim_calendario: dias de feriado', 43),
  ('dim_evento_regional: com data a confirmar', 12),
  ('fato_estoque_diario: pares produto e CD', 2089),
  ('fato_estoque_diario: estoque somado no último dia', 591717.5),
  ('fato_estoque_diario: pares em ruptura no último dia', 170),
  ('fato_estoque_diario: dias em ruptura', 182518),
  ('fato_vendas_diarias: quantidade pedida', 31188391),
  ('fato_vendas_diarias: quantidade bonificada', 62214),
  ('fato_vendas_diarias: valor pedido', 311341507.16),
  ('fato_vendas_diarias: valor realizado', 298069723.19),
  ('fato_atendimento_cliente: quantidade pedida', 31188391),
  ('fato_atendimento_cliente: linhas com falta', 66777),
  ('fato_compras_abertas: unidades pendentes', 358318),
  ('fato_compras_abertas: valor pendente', 2567308.42),
  ('fato_compras_abertas: linhas atrasadas', 307),
  ('fato_compras_abertas: pedidos atrasados', 166),
  ('fato_compras_abertas: fornecedores com atraso', 51),
  ('fato_compras_abertas: unidades atrasadas', 63144),
  ('fato_compras_abertas: linhas com mediana geral', 0),
  ('fato_recebimento_fornecedor: unidades recebidas', 30060552.5),
  ('fato_recebimento_fornecedor: linhas com recebimento parcial', 5386),
  ('fato_recebimento_fornecedor: linhas no prazo', 58973),
  ('fato_contas_pagar: parcelas pagas', 129292),
  ('fato_contas_pagar: parcelas a vencer', 3726),
  ('fato_contas_pagar: parcelas em aberto', 3898),
  ('fato_contas_pagar: saldo em aberto', 9145914.46),
  ('fato_contas_pagar: parcelas vencidas', 172),
  ('fato_contas_pagar: saldo vencido', 234448.82),
  ('kpi_fornecedor: fornecedores sem histórico', 40),
  ('fator_sazonal: pares categoria e evento confirmados', 16),
  ('fator_sazonal: categorias confirmadas em cirio', 5),
  ('fator_sazonal: categorias confirmadas em natal', 6),
  ('fator_sazonal: categorias confirmadas em ferias_julho', 3),
  ('fator_sazonal: categorias confirmadas em semana_santa', 2),
  ('fator_sazonal: eventos ativos no PA', 4),
  ('fator_sazonal: eventos com fator', 7),
  ('risco_ruptura: SEM GIRO', 577),
  ('risco_ruptura: CRÍTICO', 261),
  ('risco_ruptura: ALTO', 453),
  ('risco_ruptura: MÉDIO', 308),
  ('risco_ruptura: BAIXO', 893),
  ('risco_ruptura: pares com venda em 28 dias', 1886),
  ('risco_ruptura: pares com disponível zerado e demanda', 164),
  ('risco_ruptura: pares sem regra de reposição', 601),
  ('risco_ruptura: pares com demanda possivelmente subestimada', 167),
  ('risco_ruptura: pares com ruptura prevista', 993),
  ('risco_ruptura: quantidade a receber', 358318),
  ('risco_ruptura: quantidade de compra atrasada', 63144),
  ('risco_ruptura: quantidade faltante em 28 dias', 181917.67),
  ('risco_ruptura: valor em risco', 2517653.79),
  ('risco_ruptura: pares com o Círio de Nazaré no horizonte', 2492),
  ('risco_ruptura: pares com fator de pico de pelo menos 1,1', 1800)
),
obtido AS (
  SELECT 'linhas: dim_produto' AS verificacao, CAST(count(*) AS DECIMAL(18,2)) AS obtido FROM gold.dim_produto
  UNION ALL SELECT 'linhas: dim_cd', count(*) FROM gold.dim_cd
  UNION ALL SELECT 'linhas: dim_municipio', count(*) FROM gold.dim_municipio
  UNION ALL SELECT 'linhas: dim_fornecedor', count(*) FROM gold.dim_fornecedor
  UNION ALL SELECT 'linhas: dim_cliente', count(*) FROM gold.dim_cliente
  UNION ALL SELECT 'linhas: dim_calendario', count(*) FROM gold.dim_calendario
  UNION ALL SELECT 'linhas: dim_evento_regional', count(*) FROM gold.dim_evento_regional
  UNION ALL SELECT 'linhas: fato_estoque_diario', count(*) FROM gold.fato_estoque_diario
  UNION ALL SELECT 'linhas: fato_vendas_diarias', count(*) FROM gold.fato_vendas_diarias
  UNION ALL SELECT 'linhas: fato_atendimento_cliente', count(*) FROM gold.fato_atendimento_cliente
  UNION ALL SELECT 'linhas: fato_compras_abertas', count(*) FROM gold.fato_compras_abertas
  UNION ALL SELECT 'linhas: fato_recebimento_fornecedor', count(*) FROM gold.fato_recebimento_fornecedor
  UNION ALL SELECT 'linhas: fato_contas_pagar', count(*) FROM gold.fato_contas_pagar
  UNION ALL SELECT 'linhas: kpi_fornecedor', count(*) FROM gold.kpi_fornecedor
  UNION ALL SELECT 'linhas: fator_sazonal', count(*) FROM gold.fator_sazonal
  UNION ALL SELECT 'linhas: risco_ruptura', count(*) FROM gold.risco_ruptura
  UNION ALL SELECT 'linhas: saude_dados', count(*) FROM gold.saude_dados
  UNION ALL SELECT 'linhas: analise_evento_regional', count(*) FROM gold.analise_evento_regional
  UNION ALL SELECT 'linhas: perfil_evento_regional', count(*) FROM gold.perfil_evento_regional
  UNION ALL SELECT 'linhas: serie_demanda_semanal', count(*) FROM gold.serie_demanda_semanal
  UNION ALL SELECT 'linhas: risco_ruptura_historico', count(*) FROM gold.risco_ruptura_historico
  UNION ALL SELECT verificacao, obtido FROM contagem_previsoes
  UNION ALL SELECT 'saude_dados: falhas', count_if(status = 'falha') FROM gold.saude_dados
  UNION ALL SELECT 'saude_dados: atencao', count_if(status = 'atencao') FROM gold.saude_dados
  UNION ALL SELECT 'saude_dados: registrado', count_if(status = 'registrado') FROM gold.saude_dados
  UNION ALL SELECT 'saude_dados: ok', count_if(status = 'ok') FROM gold.saude_dados
  UNION ALL SELECT 'analise_evento_regional: efeito_confirmado', count_if(status = 'efeito_confirmado') FROM gold.analise_evento_regional
  UNION ALL SELECT 'analise_evento_regional: sem_efeito', count_if(status = 'sem_efeito') FROM gold.analise_evento_regional
  UNION ALL SELECT 'dim_produto: ativo e estocável', count_if(ativo AND controla_estoque) FROM gold.dim_produto
  UNION ALL SELECT 'dim_produto: serviços', count_if(eh_servico) FROM gold.dim_produto
  UNION ALL SELECT 'dim_produto: sem fornecedor principal', count_if(fornecedor_principal_id IS NULL) FROM gold.dim_produto
  UNION ALL SELECT 'dim_produto: codigo_ambiguo', count_if(codigo_ambiguo) FROM gold.dim_produto
  UNION ALL SELECT 'dim_fornecedor: com papel de fornecedor nas compras', count_if(tem_compra) FROM gold.dim_fornecedor
  UNION ALL SELECT 'dim_cliente: pessoa física', count_if(tipo_pessoa = 'PF') FROM gold.dim_cliente
  UNION ALL SELECT 'dim_cliente: pessoa jurídica', count_if(tipo_pessoa = 'PJ') FROM gold.dim_cliente
  UNION ALL SELECT 'dim_calendario: dias de feriado', count_if(eh_feriado) FROM gold.dim_calendario
  UNION ALL SELECT 'dim_evento_regional: com data a confirmar', count_if(confianca_data = 'a_confirmar') FROM gold.dim_evento_regional
  UNION ALL SELECT 'fato_estoque_diario: pares produto e CD', count(DISTINCT struct(produto_id, cd_id)) FROM gold.fato_estoque_diario
  UNION ALL SELECT 'fato_estoque_diario: estoque somado no último dia', sum(estoque_final) FROM gold.fato_estoque_diario WHERE dia = data_referencia
  UNION ALL SELECT 'fato_estoque_diario: pares em ruptura no último dia', count_if(dia_em_ruptura) FROM gold.fato_estoque_diario WHERE dia = data_referencia
  UNION ALL SELECT 'fato_estoque_diario: dias em ruptura', count_if(dia_em_ruptura) FROM gold.fato_estoque_diario
  UNION ALL SELECT 'fato_vendas_diarias: quantidade pedida', sum(qtd_pedida) FROM gold.fato_vendas_diarias
  UNION ALL SELECT 'fato_vendas_diarias: quantidade bonificada', sum(qtd_bonificada) FROM gold.fato_vendas_diarias
  UNION ALL SELECT 'fato_vendas_diarias: valor pedido', sum(valor_pedido) FROM gold.fato_vendas_diarias
  UNION ALL SELECT 'fato_vendas_diarias: valor realizado', sum(valor_realizado) FROM gold.fato_vendas_diarias
  UNION ALL SELECT 'fato_atendimento_cliente: quantidade pedida', sum(qtd_pedida) FROM gold.fato_atendimento_cliente
  UNION ALL SELECT 'fato_atendimento_cliente: linhas com falta', sum(linhas_com_falta) FROM gold.fato_atendimento_cliente
  UNION ALL SELECT 'fato_compras_abertas: unidades pendentes', sum(qtd_pendente) FROM gold.fato_compras_abertas
  UNION ALL SELECT 'fato_compras_abertas: valor pendente', sum(valor_pendente) FROM gold.fato_compras_abertas
  UNION ALL SELECT 'fato_compras_abertas: linhas atrasadas', count_if(esta_atrasada) FROM gold.fato_compras_abertas
  UNION ALL SELECT 'fato_compras_abertas: pedidos atrasados', count(DISTINCT CASE WHEN esta_atrasada THEN pedido_compra_id END) FROM gold.fato_compras_abertas
  UNION ALL SELECT 'fato_compras_abertas: fornecedores com atraso', count(DISTINCT CASE WHEN esta_atrasada THEN fornecedor_id END) FROM gold.fato_compras_abertas
  UNION ALL SELECT 'fato_compras_abertas: unidades atrasadas', sum(CASE WHEN esta_atrasada THEN qtd_pendente ELSE 0 END) FROM gold.fato_compras_abertas
  UNION ALL SELECT 'fato_compras_abertas: linhas com mediana geral', count_if(usou_mediana_geral) FROM gold.fato_compras_abertas
  UNION ALL SELECT 'fato_recebimento_fornecedor: unidades recebidas', sum(qtd_recebida) FROM gold.fato_recebimento_fornecedor
  UNION ALL SELECT 'fato_recebimento_fornecedor: linhas com recebimento parcial', count_if(recebeu_parcial) FROM gold.fato_recebimento_fornecedor
  UNION ALL SELECT 'fato_recebimento_fornecedor: linhas no prazo', count_if(no_prazo) FROM gold.fato_recebimento_fornecedor
  UNION ALL SELECT 'fato_contas_pagar: parcelas pagas', count_if(situacao = 'paga') FROM gold.fato_contas_pagar
  UNION ALL SELECT 'fato_contas_pagar: parcelas a vencer', count_if(situacao = 'a_vencer') FROM gold.fato_contas_pagar
  UNION ALL SELECT 'fato_contas_pagar: parcelas em aberto', count_if(saldo_aberto > 0) FROM gold.fato_contas_pagar
  UNION ALL SELECT 'fato_contas_pagar: saldo em aberto', sum(saldo_aberto) FROM gold.fato_contas_pagar
  UNION ALL SELECT 'fato_contas_pagar: parcelas vencidas', count_if(situacao = 'vencida') FROM gold.fato_contas_pagar
  UNION ALL SELECT 'fato_contas_pagar: saldo vencido', sum(CASE WHEN situacao = 'vencida' THEN saldo_aberto ELSE 0 END) FROM gold.fato_contas_pagar
  UNION ALL SELECT 'kpi_fornecedor: fornecedores sem histórico', count_if(sem_historico) FROM gold.kpi_fornecedor
  UNION ALL SELECT 'fator_sazonal: pares categoria e evento confirmados', count(DISTINCT struct(uf, categoria_id, evento_codigo)) FROM gold.fator_sazonal WHERE efeito_confirmado
  UNION ALL SELECT 'fator_sazonal: categorias confirmadas em cirio', count(DISTINCT categoria_id) FROM gold.fator_sazonal WHERE efeito_confirmado AND evento_codigo = 'cirio'
  UNION ALL SELECT 'fator_sazonal: categorias confirmadas em natal', count(DISTINCT categoria_id) FROM gold.fator_sazonal WHERE efeito_confirmado AND evento_codigo = 'natal'
  UNION ALL SELECT 'fator_sazonal: categorias confirmadas em ferias_julho', count(DISTINCT categoria_id) FROM gold.fator_sazonal WHERE efeito_confirmado AND evento_codigo = 'ferias_julho'
  UNION ALL SELECT 'fator_sazonal: categorias confirmadas em semana_santa', count(DISTINCT categoria_id) FROM gold.fator_sazonal WHERE efeito_confirmado AND evento_codigo = 'semana_santa'
  UNION ALL SELECT 'fator_sazonal: eventos ativos no PA', count(DISTINCT CASE WHEN evento_ativo AND uf = 'PA' THEN evento_codigo END) FROM gold.fator_sazonal
  UNION ALL SELECT 'fator_sazonal: eventos com fator', count(DISTINCT evento_codigo) FROM gold.fator_sazonal
  UNION ALL SELECT 'risco_ruptura: SEM GIRO', count_if(classe_risco = 'SEM GIRO') FROM gold.risco_ruptura
  UNION ALL SELECT 'risco_ruptura: CRÍTICO', count_if(classe_risco = 'CRÍTICO') FROM gold.risco_ruptura
  UNION ALL SELECT 'risco_ruptura: ALTO', count_if(classe_risco = 'ALTO') FROM gold.risco_ruptura
  UNION ALL SELECT 'risco_ruptura: MÉDIO', count_if(classe_risco = 'MÉDIO') FROM gold.risco_ruptura
  UNION ALL SELECT 'risco_ruptura: BAIXO', count_if(classe_risco = 'BAIXO') FROM gold.risco_ruptura
  UNION ALL SELECT 'risco_ruptura: pares com venda em 28 dias', count_if(demanda_28d > 0) FROM gold.risco_ruptura
  UNION ALL SELECT 'risco_ruptura: pares com disponível zerado e demanda', count_if(estoque_disponivel <= 0 AND demanda_28d > 0) FROM gold.risco_ruptura
  UNION ALL SELECT 'risco_ruptura: pares sem regra de reposição', count_if(NOT tem_regra_reposicao) FROM gold.risco_ruptura
  UNION ALL SELECT 'risco_ruptura: pares com demanda possivelmente subestimada', count_if(demanda_possivelmente_subestimada) FROM gold.risco_ruptura
  UNION ALL SELECT 'risco_ruptura: pares com ruptura prevista', count_if(data_prevista_ruptura IS NOT NULL) FROM gold.risco_ruptura
  UNION ALL SELECT 'risco_ruptura: quantidade a receber', sum(qtd_a_receber) FROM gold.risco_ruptura
  UNION ALL SELECT 'risco_ruptura: quantidade de compra atrasada', sum(qtd_compra_atrasada) FROM gold.risco_ruptura
  UNION ALL SELECT 'risco_ruptura: quantidade faltante em 28 dias', sum(qtd_faltante_28d) FROM gold.risco_ruptura
  UNION ALL SELECT 'risco_ruptura: valor em risco', sum(valor_em_risco) FROM gold.risco_ruptura
  UNION ALL SELECT 'risco_ruptura: pares com o Círio de Nazaré no horizonte', count_if(evento_no_horizonte = 'Círio de Nazaré') FROM gold.risco_ruptura
  UNION ALL SELECT 'risco_ruptura: pares com fator de pico de pelo menos 1,1', count_if(fator_pico_horizonte >= 1.1) FROM gold.risco_ruptura
)
SELECT e.verificacao,
       CAST(e.esperado AS DECIMAL(18,2)) AS esperado,
       coalesce(o.obtido, 0) AS obtido,
       CASE WHEN abs(coalesce(o.obtido, 0) - e.esperado) <= 0.001 THEN 'ok' ELSE 'DIVERGENTE' END AS status
FROM esperado e LEFT JOIN obtido o USING (verificacao)
WHERE (SELECT aplica FROM snapshot_aplica_gold);

SELECT * FROM snapshot_gold ORDER BY status = 'ok', verificacao;

SELECT assert_true(
  count_if(status <> 'ok') = 0,
  concat('Snapshot da gold de 2026-09-30 divergente em: ', array_join(collect_list(CASE WHEN status <> 'ok' THEN verificacao END), ', '))
) AS snapshot_ok
FROM snapshot_gold;
