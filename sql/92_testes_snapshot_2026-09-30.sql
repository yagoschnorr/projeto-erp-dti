USE CATALOG estoque;

SELECT current_catalog() AS catalogo;

CREATE OR REPLACE TEMPORARY VIEW snapshot_aplica AS
SELECT extracao_mais_recente = '2026-09-30' AND data_referencia = DATE'2026-09-30' AS aplica,
       extracao_mais_recente,
       data_referencia
FROM silver.parametros_execucao;

SELECT CASE
         WHEN aplica THEN 'Snapshot de 2026-09-30 se aplica: conferindo os números desta entrega.'
         ELSE concat('Snapshot não se aplica: entrega mais recente ', extracao_mais_recente,
                     ', data de referência ', CAST(data_referencia AS STRING), '. Nada a conferir neste arquivo.')
       END AS snapshot
FROM snapshot_aplica;

CREATE OR REPLACE TEMPORARY VIEW snapshot_silver AS
WITH esperado(verificacao, esperado) AS (VALUES
  ('linhas: extracao', 1),
  ('linhas: parametros_execucao', 1),
  ('linhas: municipio', 5571),
  ('linhas: uf', 27),
  ('linhas: unidade_medida', 6),
  ('linhas: categoria', 18),
  ('linhas: cd', 4),
  ('linhas: local_estoque', 15),
  ('linhas: tipo_operacao', 12),
  ('linhas: condicao_pagamento', 9),
  ('linhas: produto', 678),
  ('linhas: fornecedor_produto', 819),
  ('linhas: parceiro', 9767),
  ('linhas: mapa_cliente', 9036),
  ('linhas: cliente', 8935),
  ('linhas: fornecedor', 102),
  ('linhas: usuario', 29),
  ('linhas: ops.cidade_nao_reconhecida', 0),
  ('linhas: movimento_estoque', 1715361),
  ('linhas: ops.quarentena_movimento_estoque', 165),
  ('linhas: razao_estoque', 1623725),
  ('linhas: saldo_estoque', 1919),
  ('linhas: regra_reposicao', 2011),
  ('linhas: pedido_venda', 248073),
  ('linhas: item_venda', 1562865),
  ('linhas: pedido_compra', 54246),
  ('linhas: item_compra', 145997),
  ('linhas: recebimento_compra', 144353),
  ('linhas: titulo_pagar', 93039),
  ('linhas: parcela_pagar', 133386),
  ('linhas: pagamento', 134383),
  ('linhas: feriado', 43),
  ('linhas: evento_regional', 64),
  ('feriado: nacionais', 39),
  ('evento_regional: com data a confirmar', 12),
  ('quarentena: quantidade_negativa', 71),
  ('quarentena: produto_nulo', 90),
  ('quarentena: quantidade_demandada_negativa', 4),
  ('movimento_estoque com data_corrigida', 90),
  ('movimento_estoque no fuso America/Santarem', 299995),
  ('produto ativo e estocável', 623),
  ('produto com codigo_ambiguo', 4),
  ('cliente com qtd_cadastros = 2', 101),
  ('parceiro com cidade_reconhecida', 9738),
  ('municípios distintos dos parceiros', 52),
  ('saldo_estoque: soma do reservado', 49435),
  ('pedido_venda confirmado', 236938),
  ('pedido_venda com dia local diferente do dia UTC', 15671),
  ('item_venda confirmado: bonificações', 2810),
  ('item_venda confirmado: serviços', 34791),
  ('item_compra com qtd_pendente > 0: linhas', 1350),
  ('item_compra com qtd_pendente > 0: unidades', 358318),
  ('compras atrasadas: linhas', 307),
  ('compras atrasadas: pedidos', 166),
  ('compras atrasadas: fornecedores', 51),
  ('compras atrasadas: unidades', 63144),
  ('item_compra: soma do saldo cancelado', 606771.5),
  ('parcelas em aberto (não rascunho): quantidade', 3898),
  ('parcelas em aberto (não rascunho): valor', 9145914.46),
  ('parcelas vencidas: quantidade', 172),
  ('parcelas vencidas: valor', 234448.82),
  ('faturas em rascunho: valor', 350858.90),
  ('faturas com nf_repetida', 218)
),
ref AS (
  SELECT data_referencia FROM silver.parametros_execucao
),
atrasadas AS (
  SELECT i.* FROM silver.item_compra i CROSS JOIN ref r
  WHERE i.qtd_pendente > 0 AND i.dia_previsto < r.data_referencia
),
abertas AS (
  SELECT * FROM silver.parcela_pagar WHERE NOT eh_rascunho AND saldo_aberto > 0
),
obtido AS (
  SELECT 'linhas: extracao' AS verificacao, CAST(count(*) AS DECIMAL(18,2)) AS obtido FROM silver.extracao
  UNION ALL SELECT 'linhas: parametros_execucao', count(*) FROM silver.parametros_execucao
  UNION ALL SELECT 'linhas: municipio', count(*) FROM silver.municipio
  UNION ALL SELECT 'linhas: uf', count(*) FROM silver.uf
  UNION ALL SELECT 'linhas: unidade_medida', count(*) FROM silver.unidade_medida
  UNION ALL SELECT 'linhas: categoria', count(*) FROM silver.categoria
  UNION ALL SELECT 'linhas: cd', count(*) FROM silver.cd
  UNION ALL SELECT 'linhas: local_estoque', count(*) FROM silver.local_estoque
  UNION ALL SELECT 'linhas: tipo_operacao', count(*) FROM silver.tipo_operacao
  UNION ALL SELECT 'linhas: condicao_pagamento', count(*) FROM silver.condicao_pagamento
  UNION ALL SELECT 'linhas: produto', count(*) FROM silver.produto
  UNION ALL SELECT 'linhas: fornecedor_produto', count(*) FROM silver.fornecedor_produto
  UNION ALL SELECT 'linhas: parceiro', count(*) FROM silver.parceiro
  UNION ALL SELECT 'linhas: mapa_cliente', count(*) FROM silver.mapa_cliente
  UNION ALL SELECT 'linhas: cliente', count(*) FROM silver.cliente
  UNION ALL SELECT 'linhas: fornecedor', count(*) FROM silver.fornecedor
  UNION ALL SELECT 'linhas: usuario', count(*) FROM silver.usuario
  UNION ALL SELECT 'linhas: ops.cidade_nao_reconhecida', count(*) FROM ops.cidade_nao_reconhecida
  UNION ALL SELECT 'linhas: movimento_estoque', count(*) FROM silver.movimento_estoque
  UNION ALL SELECT 'linhas: ops.quarentena_movimento_estoque', count(*) FROM ops.quarentena_movimento_estoque
  UNION ALL SELECT 'linhas: razao_estoque', count(*) FROM silver.razao_estoque
  UNION ALL SELECT 'linhas: saldo_estoque', count(*) FROM silver.saldo_estoque
  UNION ALL SELECT 'linhas: regra_reposicao', count(*) FROM silver.regra_reposicao
  UNION ALL SELECT 'linhas: pedido_venda', count(*) FROM silver.pedido_venda
  UNION ALL SELECT 'linhas: item_venda', count(*) FROM silver.item_venda
  UNION ALL SELECT 'linhas: pedido_compra', count(*) FROM silver.pedido_compra
  UNION ALL SELECT 'linhas: item_compra', count(*) FROM silver.item_compra
  UNION ALL SELECT 'linhas: recebimento_compra', count(*) FROM silver.recebimento_compra
  UNION ALL SELECT 'linhas: titulo_pagar', count(*) FROM silver.titulo_pagar
  UNION ALL SELECT 'linhas: parcela_pagar', count(*) FROM silver.parcela_pagar
  UNION ALL SELECT 'linhas: pagamento', count(*) FROM silver.pagamento
  UNION ALL SELECT 'linhas: feriado', count(*) FROM silver.feriado
  UNION ALL SELECT 'linhas: evento_regional', count(*) FROM silver.evento_regional
  UNION ALL SELECT 'feriado: nacionais', count_if(uf IS NULL) FROM silver.feriado
  UNION ALL SELECT 'evento_regional: com data a confirmar', count_if(confianca_data = 'a_confirmar') FROM silver.evento_regional
  UNION ALL SELECT 'quarentena: quantidade_negativa', count_if(motivo = 'quantidade_negativa') FROM ops.quarentena_movimento_estoque
  UNION ALL SELECT 'quarentena: produto_nulo', count_if(motivo = 'produto_nulo') FROM ops.quarentena_movimento_estoque
  UNION ALL SELECT 'quarentena: quantidade_demandada_negativa', count_if(motivo = 'quantidade_demandada_negativa') FROM ops.quarentena_movimento_estoque
  UNION ALL SELECT 'movimento_estoque com data_corrigida', count_if(data_corrigida) FROM silver.movimento_estoque
  UNION ALL SELECT 'movimento_estoque no fuso America/Santarem', count_if(fuso = 'America/Santarem') FROM silver.movimento_estoque
  UNION ALL SELECT 'produto ativo e estocável', count_if(ativo AND controla_estoque) FROM silver.produto
  UNION ALL SELECT 'produto com codigo_ambiguo', count_if(codigo_ambiguo) FROM silver.produto
  UNION ALL SELECT 'cliente com qtd_cadastros = 2', count_if(qtd_cadastros = 2) FROM silver.cliente
  UNION ALL SELECT 'parceiro com cidade_reconhecida', count_if(cidade_reconhecida) FROM silver.parceiro
  UNION ALL SELECT 'municípios distintos dos parceiros', count(DISTINCT municipio_id) FROM silver.parceiro WHERE cidade_reconhecida
  UNION ALL SELECT 'saldo_estoque: soma do reservado', sum(estoque_reservado) FROM silver.saldo_estoque
  UNION ALL SELECT 'pedido_venda confirmado', count_if(eh_venda_confirmada) FROM silver.pedido_venda
  UNION ALL SELECT 'pedido_venda com dia local diferente do dia UTC', count_if(dia_pedido <> to_date(data_pedido_utc)) FROM silver.pedido_venda
  UNION ALL SELECT 'item_venda confirmado: bonificações', count_if(eh_venda_confirmada AND eh_bonificacao) FROM silver.item_venda
  UNION ALL SELECT 'item_venda confirmado: serviços', count_if(eh_venda_confirmada AND eh_servico) FROM silver.item_venda
  UNION ALL SELECT 'item_compra com qtd_pendente > 0: linhas', count_if(qtd_pendente > 0) FROM silver.item_compra
  UNION ALL SELECT 'item_compra com qtd_pendente > 0: unidades', sum(qtd_pendente) FROM silver.item_compra
  UNION ALL SELECT 'compras atrasadas: linhas', count(*) FROM atrasadas
  UNION ALL SELECT 'compras atrasadas: pedidos', count(DISTINCT pedido_compra_id) FROM atrasadas
  UNION ALL SELECT 'compras atrasadas: fornecedores', count(DISTINCT fornecedor_id) FROM atrasadas
  UNION ALL SELECT 'compras atrasadas: unidades', sum(qtd_pendente) FROM atrasadas
  UNION ALL SELECT 'item_compra: soma do saldo cancelado', sum(qtd_saldo_cancelado) FROM silver.item_compra
  UNION ALL SELECT 'parcelas em aberto (não rascunho): quantidade', count(*) FROM abertas
  UNION ALL SELECT 'parcelas em aberto (não rascunho): valor', sum(saldo_aberto) FROM abertas
  UNION ALL SELECT 'parcelas vencidas: quantidade', count(*) FROM abertas a CROSS JOIN ref r WHERE a.data_vencimento < r.data_referencia
  UNION ALL SELECT 'parcelas vencidas: valor', sum(a.saldo_aberto) FROM abertas a CROSS JOIN ref r WHERE a.data_vencimento < r.data_referencia
  UNION ALL SELECT 'faturas em rascunho: valor', sum(valor_total) FROM silver.titulo_pagar WHERE eh_rascunho
  UNION ALL SELECT 'faturas com nf_repetida', count_if(nf_repetida) FROM silver.titulo_pagar
)
SELECT e.verificacao,
       CAST(e.esperado AS DECIMAL(18,2)) AS esperado,
       coalesce(o.obtido, 0) AS obtido,
       CASE WHEN abs(coalesce(o.obtido, 0) - e.esperado) <= 0.001 THEN 'ok' ELSE 'DIVERGENTE' END AS status
FROM esperado e LEFT JOIN obtido o USING (verificacao)
WHERE (SELECT aplica FROM snapshot_aplica);

SELECT * FROM snapshot_silver ORDER BY status = 'ok', verificacao;

SELECT assert_true(
  count_if(status <> 'ok') = 0,
  concat('Snapshot de 2026-09-30 divergente em: ', array_join(collect_list(CASE WHEN status <> 'ok' THEN verificacao END), ', '))
) AS snapshot_ok
FROM snapshot_silver;
