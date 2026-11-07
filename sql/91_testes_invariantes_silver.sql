CREATE TABLE IF NOT EXISTS estoque.ops.impressao_silver (
  registrado_em TIMESTAMP,
  extracao_mais_recente STRING,
  data_referencia DATE,
  tabela STRING,
  linhas BIGINT,
  impressao DECIMAL(38,0)
)
COMMENT 'Contagem e impressão digital (soma de xxhash64 das linhas) de cada tabela da silver, gravadas pelo sql/91_testes_invariantes_silver.sql para provar a idempotência entre execuções da pipeline.';

INSERT INTO estoque.ops.impressao_silver
WITH p AS (
  SELECT extracao_mais_recente, data_referencia FROM estoque.silver.parametros_execucao
),
t AS (
  SELECT 'extracao' AS tabela, count(*) AS linhas, sum(CAST(xxhash64(*) AS DECIMAL(38,0))) AS impressao FROM estoque.silver.extracao
  UNION ALL SELECT 'parametros_execucao', count(*), sum(CAST(xxhash64(*) AS DECIMAL(38,0))) FROM estoque.silver.parametros_execucao
  UNION ALL SELECT 'municipio', count(*), sum(CAST(xxhash64(*) AS DECIMAL(38,0))) FROM estoque.silver.municipio
  UNION ALL SELECT 'uf', count(*), sum(CAST(xxhash64(*) AS DECIMAL(38,0))) FROM estoque.silver.uf
  UNION ALL SELECT 'unidade_medida', count(*), sum(CAST(xxhash64(*) AS DECIMAL(38,0))) FROM estoque.silver.unidade_medida
  UNION ALL SELECT 'categoria', count(*), sum(CAST(xxhash64(*) AS DECIMAL(38,0))) FROM estoque.silver.categoria
  UNION ALL SELECT 'cd', count(*), sum(CAST(xxhash64(*) AS DECIMAL(38,0))) FROM estoque.silver.cd
  UNION ALL SELECT 'local_estoque', count(*), sum(CAST(xxhash64(*) AS DECIMAL(38,0))) FROM estoque.silver.local_estoque
  UNION ALL SELECT 'tipo_operacao', count(*), sum(CAST(xxhash64(*) AS DECIMAL(38,0))) FROM estoque.silver.tipo_operacao
  UNION ALL SELECT 'condicao_pagamento', count(*), sum(CAST(xxhash64(*) AS DECIMAL(38,0))) FROM estoque.silver.condicao_pagamento
  UNION ALL SELECT 'produto', count(*), sum(CAST(xxhash64(*) AS DECIMAL(38,0))) FROM estoque.silver.produto
  UNION ALL SELECT 'fornecedor_produto', count(*), sum(CAST(xxhash64(*) AS DECIMAL(38,0))) FROM estoque.silver.fornecedor_produto
  UNION ALL SELECT 'parceiro', count(*), sum(CAST(xxhash64(*) AS DECIMAL(38,0))) FROM estoque.silver.parceiro
  UNION ALL SELECT 'mapa_cliente', count(*), sum(CAST(xxhash64(*) AS DECIMAL(38,0))) FROM estoque.silver.mapa_cliente
  UNION ALL SELECT 'cliente', count(*), sum(CAST(xxhash64(*) AS DECIMAL(38,0))) FROM estoque.silver.cliente
  UNION ALL SELECT 'fornecedor', count(*), sum(CAST(xxhash64(*) AS DECIMAL(38,0))) FROM estoque.silver.fornecedor
  UNION ALL SELECT 'usuario', count(*), sum(CAST(xxhash64(*) AS DECIMAL(38,0))) FROM estoque.silver.usuario
  UNION ALL SELECT 'movimento_estoque', count(*), sum(CAST(xxhash64(*) AS DECIMAL(38,0))) FROM estoque.silver.movimento_estoque
  UNION ALL SELECT 'razao_estoque', count(*), sum(CAST(xxhash64(*) AS DECIMAL(38,0))) FROM estoque.silver.razao_estoque
  UNION ALL SELECT 'saldo_estoque', count(*), sum(CAST(xxhash64(*) AS DECIMAL(38,0))) FROM estoque.silver.saldo_estoque
  UNION ALL SELECT 'regra_reposicao', count(*), sum(CAST(xxhash64(*) AS DECIMAL(38,0))) FROM estoque.silver.regra_reposicao
  UNION ALL SELECT 'pedido_venda', count(*), sum(CAST(xxhash64(*) AS DECIMAL(38,0))) FROM estoque.silver.pedido_venda
  UNION ALL SELECT 'item_venda', count(*), sum(CAST(xxhash64(*) AS DECIMAL(38,0))) FROM estoque.silver.item_venda
  UNION ALL SELECT 'pedido_compra', count(*), sum(CAST(xxhash64(*) AS DECIMAL(38,0))) FROM estoque.silver.pedido_compra
  UNION ALL SELECT 'item_compra', count(*), sum(CAST(xxhash64(*) AS DECIMAL(38,0))) FROM estoque.silver.item_compra
  UNION ALL SELECT 'recebimento_compra', count(*), sum(CAST(xxhash64(*) AS DECIMAL(38,0))) FROM estoque.silver.recebimento_compra
  UNION ALL SELECT 'titulo_pagar', count(*), sum(CAST(xxhash64(*) AS DECIMAL(38,0))) FROM estoque.silver.titulo_pagar
  UNION ALL SELECT 'parcela_pagar', count(*), sum(CAST(xxhash64(*) AS DECIMAL(38,0))) FROM estoque.silver.parcela_pagar
  UNION ALL SELECT 'pagamento', count(*), sum(CAST(xxhash64(*) AS DECIMAL(38,0))) FROM estoque.silver.pagamento
)
SELECT current_timestamp(), p.extracao_mais_recente, p.data_referencia, t.tabela, t.linhas, coalesce(t.impressao, 0)
FROM t CROSS JOIN p;

CREATE OR REPLACE TEMPORARY VIEW idempotencia_silver AS
WITH ultima AS (
  SELECT extracao_mais_recente, data_referencia
  FROM estoque.ops.impressao_silver
  ORDER BY registrado_em DESC
  LIMIT 1
),
execucoes AS (
  SELECT registrado_em, row_number() OVER (ORDER BY registrado_em DESC) AS ordem
  FROM (
    SELECT DISTINCT i.registrado_em
    FROM estoque.ops.impressao_silver i
    JOIN ultima u ON i.extracao_mais_recente = u.extracao_mais_recente AND i.data_referencia = u.data_referencia
  )
),
atual AS (
  SELECT i.tabela, i.linhas, i.impressao
  FROM estoque.ops.impressao_silver i JOIN execucoes e ON i.registrado_em = e.registrado_em AND e.ordem = 1
),
anterior AS (
  SELECT i.tabela, i.linhas, i.impressao
  FROM estoque.ops.impressao_silver i JOIN execucoes e ON i.registrado_em = e.registrado_em AND e.ordem = 2
)
SELECT a.tabela,
       a.linhas,
       an.linhas AS linhas_anteriores,
       an.tabela IS NOT NULL AS tem_anterior,
       an.tabela IS NULL OR (a.linhas = an.linhas AND a.impressao = an.impressao) AS igual_a_anterior
FROM atual a LEFT JOIN anterior an USING (tabela);

SELECT CASE
         WHEN count_if(tem_anterior) = 0
           THEN 'Primeira execução registrada com esta entrega e data de referência: rode a pipeline de novo e depois este arquivo para comparar.'
         ELSE 'Idempotência comparada com a execução anterior registrada.'
       END AS idempotencia
FROM idempotencia_silver;

CREATE OR REPLACE TEMPORARY VIEW invariantes_silver AS
SELECT 'dq_extracao_com_manifesto' AS verificacao, divergentes AS problemas FROM estoque.ops.dq_extracao_com_manifesto
UNION ALL SELECT 'dq_reconciliacao_estoque', divergentes FROM estoque.ops.dq_reconciliacao_estoque
UNION ALL SELECT 'dq_reservado', divergentes FROM estoque.ops.dq_reservado
UNION ALL SELECT 'dq_recebido', divergentes FROM estoque.ops.dq_recebido
UNION ALL SELECT 'dq_entregue', divergentes FROM estoque.ops.dq_entregue
UNION ALL SELECT 'dq_fornecedor_principal', divergentes FROM estoque.ops.dq_fornecedor_principal
UNION ALL SELECT 'dq_regra_unica', divergentes FROM estoque.ops.dq_regra_unica
UNION ALL SELECT concat('dq_unicidade: ', tabela), CASE WHEN linhas = 0 OR linhas <> chaves_distintas THEN 1 ELSE 0 END
  FROM estoque.ops.dq_unicidade
UNION ALL SELECT concat('dq_integridade: ', relacao), orfaos FROM estoque.ops.dq_integridade
UNION ALL SELECT concat('tabela da silver fora do dq_unicidade: ', t.table_name), 1
  FROM estoque.information_schema.tables t
  WHERE t.table_schema = 'silver'
    AND NOT startswith(t.table_name, '__materialization_')
    AND t.table_name NOT IN (SELECT tabela FROM estoque.ops.dq_unicidade)
UNION ALL SELECT 'parametros_execucao com 1 linha e data de referência', abs(count(*) - 1) + count_if(data_referencia IS NULL)
  FROM estoque.silver.parametros_execucao
UNION ALL SELECT concat('idempotencia: ', tabela), CASE WHEN igual_a_anterior THEN 0 ELSE 1 END FROM idempotencia_silver;

SELECT * FROM invariantes_silver ORDER BY problemas = 0, verificacao;

SELECT assert_true(
  count_if(problemas <> 0) = 0,
  concat('Invariantes da silver violados em: ', array_join(collect_list(CASE WHEN problemas <> 0 THEN verificacao END), ', '))
) AS invariantes_ok
FROM invariantes_silver;
