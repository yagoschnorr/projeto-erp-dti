USE CATALOG estoque;

SELECT current_catalog() AS catalogo;

CREATE TABLE IF NOT EXISTS ops.impressao_gold (
  registrado_em TIMESTAMP,
  extracao_mais_recente STRING,
  data_referencia DATE,
  tabela STRING,
  linhas BIGINT,
  impressao DECIMAL(38,0)
)
COMMENT 'Contagem e impressão digital (soma de xxhash64 das linhas) de cada tabela da gold, gravadas pelo sql/93_testes_invariantes_gold.sql para provar a idempotência entre execuções da pipeline. Tabelas gravadas fora da pipeline, como as de previsão, ficam de fora.';

INSERT INTO ops.impressao_gold
WITH p AS (
  SELECT extracao_mais_recente, data_referencia FROM silver.parametros_execucao
),
t AS (
  SELECT 'dim_produto' AS tabela, count(*) AS linhas, sum(CAST(xxhash64(*) AS DECIMAL(38,0))) AS impressao FROM gold.dim_produto
  UNION ALL SELECT 'dim_cd', count(*), sum(CAST(xxhash64(*) AS DECIMAL(38,0))) FROM gold.dim_cd
  UNION ALL SELECT 'dim_municipio', count(*), sum(CAST(xxhash64(*) AS DECIMAL(38,0))) FROM gold.dim_municipio
  UNION ALL SELECT 'dim_fornecedor', count(*), sum(CAST(xxhash64(*) AS DECIMAL(38,0))) FROM gold.dim_fornecedor
  UNION ALL SELECT 'dim_cliente', count(*), sum(CAST(xxhash64(*) AS DECIMAL(38,0))) FROM gold.dim_cliente
  UNION ALL SELECT 'dim_calendario', count(*), sum(CAST(xxhash64(*) AS DECIMAL(38,0))) FROM gold.dim_calendario
  UNION ALL SELECT 'dim_evento_regional', count(*), sum(CAST(xxhash64(*) AS DECIMAL(38,0))) FROM gold.dim_evento_regional
  UNION ALL SELECT 'fato_estoque_diario', count(*), sum(CAST(xxhash64(*) AS DECIMAL(38,0))) FROM gold.fato_estoque_diario
  UNION ALL SELECT 'fato_vendas_diarias', count(*), sum(CAST(xxhash64(*) AS DECIMAL(38,0))) FROM gold.fato_vendas_diarias
  UNION ALL SELECT 'fato_atendimento_cliente', count(*), sum(CAST(xxhash64(*) AS DECIMAL(38,0))) FROM gold.fato_atendimento_cliente
  UNION ALL SELECT 'fato_compras_abertas', count(*), sum(CAST(xxhash64(*) AS DECIMAL(38,0))) FROM gold.fato_compras_abertas
  UNION ALL SELECT 'fato_recebimento_fornecedor', count(*), sum(CAST(xxhash64(*) AS DECIMAL(38,0))) FROM gold.fato_recebimento_fornecedor
  UNION ALL SELECT 'fato_contas_pagar', count(*), sum(CAST(xxhash64(*) AS DECIMAL(38,0))) FROM gold.fato_contas_pagar
  UNION ALL SELECT 'kpi_fornecedor', count(*), sum(CAST(xxhash64(*) AS DECIMAL(38,0))) FROM gold.kpi_fornecedor
  UNION ALL SELECT 'fator_sazonal', count(*), sum(CAST(xxhash64(*) AS DECIMAL(38,0))) FROM gold.fator_sazonal
  UNION ALL SELECT 'risco_ruptura', count(*), sum(CAST(xxhash64(*) AS DECIMAL(38,0))) FROM gold.risco_ruptura
  UNION ALL SELECT 'saude_dados', count(*), sum(CAST(xxhash64(*) AS DECIMAL(38,0))) FROM gold.saude_dados
  UNION ALL SELECT 'analise_evento_regional', count(*), sum(CAST(xxhash64(*) AS DECIMAL(38,0))) FROM gold.analise_evento_regional
  UNION ALL SELECT 'perfil_evento_regional', count(*), sum(CAST(xxhash64(*) AS DECIMAL(38,0))) FROM gold.perfil_evento_regional
  UNION ALL SELECT 'serie_demanda_semanal', count(*), sum(CAST(xxhash64(*) AS DECIMAL(38,0))) FROM gold.serie_demanda_semanal
  UNION ALL SELECT 'risco_ruptura_historico', count(*), sum(CAST(xxhash64(*) AS DECIMAL(38,0))) FROM gold.risco_ruptura_historico
)
SELECT current_timestamp(), p.extracao_mais_recente, p.data_referencia, t.tabela, t.linhas, coalesce(t.impressao, 0)
FROM t CROSS JOIN p;

CREATE OR REPLACE TEMPORARY VIEW idempotencia_gold AS
WITH ultima AS (
  SELECT extracao_mais_recente, data_referencia
  FROM ops.impressao_gold
  ORDER BY registrado_em DESC
  LIMIT 1
),
execucoes AS (
  SELECT registrado_em, row_number() OVER (ORDER BY registrado_em DESC) AS ordem
  FROM (
    SELECT DISTINCT i.registrado_em
    FROM ops.impressao_gold i
    JOIN ultima u ON i.extracao_mais_recente = u.extracao_mais_recente AND i.data_referencia = u.data_referencia
  )
),
atual AS (
  SELECT i.tabela, i.linhas, i.impressao
  FROM ops.impressao_gold i JOIN execucoes e ON i.registrado_em = e.registrado_em AND e.ordem = 1
),
anterior AS (
  SELECT i.tabela, i.linhas, i.impressao
  FROM ops.impressao_gold i JOIN execucoes e ON i.registrado_em = e.registrado_em AND e.ordem = 2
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
FROM idempotencia_gold;

DECLARE OR REPLACE VARIABLE previsoes_existentes INT;

SET VAR previsoes_existentes = (
  SELECT count(*) FROM information_schema.tables
  WHERE table_schema = 'gold' AND table_name IN ('previsao_demanda', 'previsao_risco_ruptura')
);

DECLARE OR REPLACE VARIABLE sql_previsoes STRING;

SET VAR sql_previsoes = CASE
  WHEN previsoes_existentes = 2 THEN
    'CREATE OR REPLACE TEMPORARY VIEW previsoes_gold AS
     WITH ref AS (SELECT data_referencia FROM silver.parametros_execucao),
     grain AS (
       SELECT \'previsao_demanda\' AS tabela, count(*) AS linhas, count(DISTINCT struct(categoria_id, cd_id, semana_inicio)) AS chaves_distintas, count_if(categoria_id IS NULL OR cd_id IS NULL OR semana_inicio IS NULL) AS chaves_nulas FROM gold.previsao_demanda
       UNION ALL SELECT \'previsao_risco_ruptura\', count(*), count(DISTINCT struct(produto_id, cd_id)), count_if(produto_id IS NULL OR cd_id IS NULL) FROM gold.previsao_risco_ruptura
     ),
     corte AS (
       SELECT \'previsao_demanda\' AS tabela, count_if(t.data_referencia IS NULL OR t.data_referencia <> r.data_referencia) AS divergentes FROM gold.previsao_demanda t CROSS JOIN ref r
       UNION ALL SELECT \'previsao_risco_ruptura\', count_if(t.data_referencia IS NULL OR t.data_referencia <> r.data_referencia) FROM gold.previsao_risco_ruptura t CROSS JOIN ref r
     )
     SELECT concat(\'grain: \', tabela) AS verificacao, CASE WHEN linhas = 0 THEN 1 ELSE (linhas - chaves_distintas) + chaves_nulas END AS problemas FROM grain
     UNION ALL SELECT concat(\'corte: data_referencia de \', tabela, \' diferente de silver.parametros_execucao: rode o notebook de novo\'), divergentes FROM corte'
  WHEN previsoes_existentes = 0 THEN
    'CREATE OR REPLACE TEMPORARY VIEW previsoes_gold AS
     SELECT \'previsões: previsao_demanda e previsao_risco_ruptura não existem neste catálogo (notebooks 20 e 21 não rodaram)\' AS verificacao,
            CASE WHEN current_catalog() = \'estoque\' THEN 1 ELSE 0 END AS problemas'
  ELSE
    'CREATE OR REPLACE TEMPORARY VIEW previsoes_gold AS
     SELECT \'previsões: só uma das tabelas previsao_demanda e previsao_risco_ruptura existe neste catálogo\' AS verificacao, 1 AS problemas'
END;

EXECUTE IMMEDIATE sql_previsoes;

CREATE OR REPLACE TEMPORARY VIEW invariantes_gold AS
WITH ref AS (
  SELECT data_referencia FROM silver.parametros_execucao
),
grain AS (
  SELECT 'dim_produto' AS tabela, count(*) AS linhas, count(DISTINCT struct(produto_id)) AS chaves_distintas, count_if(produto_id IS NULL) AS chaves_nulas FROM gold.dim_produto
  UNION ALL SELECT 'dim_cd', count(*), count(DISTINCT struct(cd_id)), count_if(cd_id IS NULL) FROM gold.dim_cd
  UNION ALL SELECT 'dim_municipio', count(*), count(DISTINCT struct(municipio_id)), count_if(municipio_id IS NULL) FROM gold.dim_municipio
  UNION ALL SELECT 'dim_fornecedor', count(*), count(DISTINCT struct(fornecedor_id)), count_if(fornecedor_id IS NULL) FROM gold.dim_fornecedor
  UNION ALL SELECT 'dim_cliente', count(*), count(DISTINCT struct(cliente_id)), count_if(cliente_id IS NULL) FROM gold.dim_cliente
  UNION ALL SELECT 'dim_calendario', count(*), count(DISTINCT struct(dia, uf)), count_if(dia IS NULL OR uf IS NULL) FROM gold.dim_calendario
  UNION ALL SELECT 'dim_evento_regional', count(*), count(DISTINCT struct(evento_codigo, ano, uf, cd_id)), count_if(evento_codigo IS NULL OR ano IS NULL OR uf IS NULL) FROM gold.dim_evento_regional
  UNION ALL SELECT 'fato_estoque_diario', count(*), count(DISTINCT struct(produto_id, cd_id, dia)), count_if(produto_id IS NULL OR cd_id IS NULL OR dia IS NULL) FROM gold.fato_estoque_diario
  UNION ALL SELECT 'fato_vendas_diarias', count(*), count(DISTINCT struct(produto_id, cd_id, dia)), count_if(produto_id IS NULL OR cd_id IS NULL OR dia IS NULL) FROM gold.fato_vendas_diarias
  UNION ALL SELECT 'fato_atendimento_cliente', count(*), count(DISTINCT struct(cliente_id, cd_id, categoria_id, mes)), count_if(cliente_id IS NULL OR cd_id IS NULL OR categoria_id IS NULL OR mes IS NULL) FROM gold.fato_atendimento_cliente
  UNION ALL SELECT 'fato_compras_abertas', count(*), count(DISTINCT struct(item_compra_id)), count_if(item_compra_id IS NULL) FROM gold.fato_compras_abertas
  UNION ALL SELECT 'fato_recebimento_fornecedor', count(*), count(DISTINCT struct(item_compra_id)), count_if(item_compra_id IS NULL) FROM gold.fato_recebimento_fornecedor
  UNION ALL SELECT 'fato_contas_pagar', count(*), count(DISTINCT struct(parcela_id)), count_if(parcela_id IS NULL) FROM gold.fato_contas_pagar
  UNION ALL SELECT 'kpi_fornecedor', count(*), count(DISTINCT struct(fornecedor_id)), count_if(fornecedor_id IS NULL) FROM gold.kpi_fornecedor
  UNION ALL SELECT 'fator_sazonal', count(*), count(DISTINCT struct(uf, categoria_id, evento_codigo, semana_relativa)), count_if(uf IS NULL OR categoria_id IS NULL OR evento_codigo IS NULL OR semana_relativa IS NULL) FROM gold.fator_sazonal
  UNION ALL SELECT 'risco_ruptura', count(*), count(DISTINCT struct(produto_id, cd_id)), count_if(produto_id IS NULL OR cd_id IS NULL) FROM gold.risco_ruptura
  UNION ALL SELECT 'saude_dados', count(*), count(DISTINCT struct(grupo, checagem)), count_if(grupo IS NULL OR checagem IS NULL) FROM gold.saude_dados
  UNION ALL SELECT 'analise_evento_regional', count(*), count(DISTINCT struct(evento_codigo, data_central, categoria_id, cd_id)), count_if(evento_codigo IS NULL OR data_central IS NULL OR categoria_id IS NULL OR cd_id IS NULL) FROM gold.analise_evento_regional
  UNION ALL SELECT 'perfil_evento_regional', count(*), count(DISTINCT struct(evento_codigo, categoria_id, cd_id, semana_relativa)), count_if(evento_codigo IS NULL OR categoria_id IS NULL OR cd_id IS NULL OR semana_relativa IS NULL) FROM gold.perfil_evento_regional
  UNION ALL SELECT 'serie_demanda_semanal', count(*), count(DISTINCT struct(categoria_id, cd_id, semana_inicio)), count_if(categoria_id IS NULL OR cd_id IS NULL OR semana_inicio IS NULL) FROM gold.serie_demanda_semanal
  UNION ALL SELECT 'risco_ruptura_historico', count(*), count(DISTINCT struct(produto_id, cd_id, data_foto)), count_if(produto_id IS NULL OR cd_id IS NULL OR data_foto IS NULL) FROM gold.risco_ruptura_historico
),
categorias AS (
  SELECT DISTINCT categoria_id FROM gold.dim_produto
),
ufs AS (
  SELECT DISTINCT uf FROM gold.dim_cd
),
pares_estoque AS (
  SELECT DISTINCT produto_id, cd_id, categoria_id, uf FROM gold.fato_estoque_diario
),
orfaos AS (
  SELECT 'fato_estoque_diario.produto_id' AS relacao, count(*) AS orfaos FROM pares_estoque f LEFT ANTI JOIN gold.dim_produto d ON f.produto_id = d.produto_id
  UNION ALL SELECT 'fato_estoque_diario.cd_id', count(*) FROM pares_estoque f LEFT ANTI JOIN gold.dim_cd d ON f.cd_id = d.cd_id
  UNION ALL SELECT 'fato_estoque_diario.categoria_id', count(*) FROM pares_estoque f LEFT ANTI JOIN categorias d ON f.categoria_id = d.categoria_id
  UNION ALL SELECT 'fato_estoque_diario.uf', count(*) FROM pares_estoque f LEFT ANTI JOIN ufs d ON f.uf = d.uf
  UNION ALL SELECT 'fato_vendas_diarias.produto_id', count(*) FROM gold.fato_vendas_diarias f LEFT ANTI JOIN gold.dim_produto d ON f.produto_id = d.produto_id
  UNION ALL SELECT 'fato_vendas_diarias.cd_id', count(*) FROM gold.fato_vendas_diarias f LEFT ANTI JOIN gold.dim_cd d ON f.cd_id = d.cd_id
  UNION ALL SELECT 'fato_atendimento_cliente.cliente_id', count(*) FROM gold.fato_atendimento_cliente f LEFT ANTI JOIN gold.dim_cliente d ON f.cliente_id = d.cliente_id
  UNION ALL SELECT 'fato_atendimento_cliente.cd_id', count(*) FROM gold.fato_atendimento_cliente f LEFT ANTI JOIN gold.dim_cd d ON f.cd_id = d.cd_id
  UNION ALL SELECT 'fato_atendimento_cliente.categoria_id', count(*) FROM gold.fato_atendimento_cliente f LEFT ANTI JOIN categorias d ON f.categoria_id = d.categoria_id
  UNION ALL SELECT 'fato_compras_abertas.fornecedor_id', count(*) FROM gold.fato_compras_abertas f LEFT ANTI JOIN gold.dim_fornecedor d ON f.fornecedor_id = d.fornecedor_id
  UNION ALL SELECT 'fato_compras_abertas.produto_id', count(*) FROM gold.fato_compras_abertas f LEFT ANTI JOIN gold.dim_produto d ON f.produto_id = d.produto_id
  UNION ALL SELECT 'fato_compras_abertas.cd_id', count(*) FROM gold.fato_compras_abertas f LEFT ANTI JOIN gold.dim_cd d ON f.cd_id = d.cd_id
  UNION ALL SELECT 'fato_recebimento_fornecedor.fornecedor_id', count(*) FROM gold.fato_recebimento_fornecedor f LEFT ANTI JOIN gold.dim_fornecedor d ON f.fornecedor_id = d.fornecedor_id
  UNION ALL SELECT 'fato_recebimento_fornecedor.produto_id', count(*) FROM gold.fato_recebimento_fornecedor f LEFT ANTI JOIN gold.dim_produto d ON f.produto_id = d.produto_id
  UNION ALL SELECT 'fato_recebimento_fornecedor.cd_id', count(*) FROM gold.fato_recebimento_fornecedor f LEFT ANTI JOIN gold.dim_cd d ON f.cd_id = d.cd_id
  UNION ALL SELECT 'fato_contas_pagar.fornecedor_id', count(*) FROM gold.fato_contas_pagar f LEFT ANTI JOIN gold.dim_fornecedor d ON f.fornecedor_id = d.fornecedor_id
  UNION ALL SELECT 'kpi_fornecedor.fornecedor_id', count(*) FROM gold.kpi_fornecedor f LEFT ANTI JOIN gold.dim_fornecedor d ON f.fornecedor_id = d.fornecedor_id
  UNION ALL SELECT 'risco_ruptura.produto_id', count(*) FROM gold.risco_ruptura f LEFT ANTI JOIN gold.dim_produto d ON f.produto_id = d.produto_id
  UNION ALL SELECT 'risco_ruptura.cd_id', count(*) FROM gold.risco_ruptura f LEFT ANTI JOIN gold.dim_cd d ON f.cd_id = d.cd_id
  UNION ALL SELECT 'risco_ruptura.categoria_id', count(*) FROM gold.risco_ruptura f LEFT ANTI JOIN categorias d ON f.categoria_id = d.categoria_id
  UNION ALL SELECT 'risco_ruptura.fornecedor_principal_id', count(*) FROM gold.risco_ruptura f LEFT ANTI JOIN gold.dim_fornecedor d ON f.fornecedor_principal_id = d.fornecedor_id WHERE f.fornecedor_principal_id IS NOT NULL
  UNION ALL SELECT 'fator_sazonal.categoria_id', count(*) FROM gold.fator_sazonal f LEFT ANTI JOIN categorias d ON f.categoria_id = d.categoria_id
  UNION ALL SELECT 'fator_sazonal.uf', count(*) FROM gold.fator_sazonal f LEFT ANTI JOIN ufs d ON f.uf = d.uf
  UNION ALL SELECT 'dim_calendario.uf', count(*) FROM gold.dim_calendario f LEFT ANTI JOIN ufs d ON f.uf = d.uf
  UNION ALL SELECT 'dim_evento_regional.uf', count(*) FROM gold.dim_evento_regional f LEFT ANTI JOIN ufs d ON f.uf = d.uf
  UNION ALL SELECT 'dim_evento_regional.cd_id', count(*) FROM gold.dim_evento_regional f LEFT ANTI JOIN gold.dim_cd d ON f.cd_id = d.cd_id WHERE f.cd_id IS NOT NULL
  UNION ALL SELECT 'dim_produto.fornecedor_principal_id', count(*) FROM gold.dim_produto f LEFT ANTI JOIN gold.dim_fornecedor d ON f.fornecedor_principal_id = d.fornecedor_id WHERE f.fornecedor_principal_id IS NOT NULL
  UNION ALL SELECT 'dim_cliente.municipio_id', count(*) FROM gold.dim_cliente f LEFT ANTI JOIN gold.dim_municipio d ON f.municipio_id = d.municipio_id WHERE f.municipio_id IS NOT NULL
  UNION ALL SELECT 'dim_fornecedor.municipio_id', count(*) FROM gold.dim_fornecedor f LEFT ANTI JOIN gold.dim_municipio d ON f.municipio_id = d.municipio_id WHERE f.municipio_id IS NOT NULL
  UNION ALL SELECT 'dim_cd.municipio_id', count(*) FROM gold.dim_cd f LEFT ANTI JOIN gold.dim_municipio d ON f.municipio_id = d.municipio_id WHERE f.municipio_id IS NOT NULL
  UNION ALL SELECT 'serie_demanda_semanal.categoria_id', count(*) FROM gold.serie_demanda_semanal f LEFT ANTI JOIN categorias d ON f.categoria_id = d.categoria_id
  UNION ALL SELECT 'serie_demanda_semanal.cd_id', count(*) FROM gold.serie_demanda_semanal f LEFT ANTI JOIN gold.dim_cd d ON f.cd_id = d.cd_id
  UNION ALL SELECT 'risco_ruptura_historico.produto_id', count(*) FROM gold.risco_ruptura_historico f LEFT ANTI JOIN gold.dim_produto d ON f.produto_id = d.produto_id
  UNION ALL SELECT 'risco_ruptura_historico.cd_id', count(*) FROM gold.risco_ruptura_historico f LEFT ANTI JOIN gold.dim_cd d ON f.cd_id = d.cd_id
  UNION ALL SELECT 'risco_ruptura_historico.categoria_id', count(*) FROM gold.risco_ruptura_historico f LEFT ANTI JOIN categorias d ON f.categoria_id = d.categoria_id
),
saldo AS (
  SELECT produto_id, cd_id, sum(estoque_fisico) AS fisico
  FROM silver.saldo_estoque
  WHERE uso = 'internal' AND cd_id IS NOT NULL
  GROUP BY produto_id, cd_id
),
ultimo_dia AS (
  SELECT f.produto_id, f.cd_id, f.estoque_final
  FROM gold.fato_estoque_diario f JOIN ref r ON f.dia = r.data_referencia
),
variacao AS (
  SELECT dia,
         data_referencia,
         estoque_final - coalesce(lag(estoque_final) OVER (PARTITION BY produto_id, cd_id ORDER BY dia), 0) AS variacao_estoque,
         qtd_entrada_compra - qtd_saida_venda + qtd_devolucao_cliente + qtd_devolucao_fornecedor + qtd_ajuste + qtd_perda + qtd_transferencia AS soma_movimentos,
         datediff(dia, lag(dia) OVER (PARTITION BY produto_id, cd_id ORDER BY dia)) AS salto_dias,
         dia_em_ruptura,
         estoque_final
  FROM gold.fato_estoque_diario
),
ultimo_por_par AS (
  SELECT count_if(ultimo <> data_referencia) AS pares_sem_o_dia_da_referencia
  FROM (SELECT max(dia) AS ultimo, max(data_referencia) AS data_referencia FROM gold.fato_estoque_diario GROUP BY produto_id, cd_id)
),
reconciliacao AS (
  SELECT 'saldo_estoque x último dia de fato_estoque_diario' AS verificacao,
         count(*) AS problemas
  FROM saldo s FULL OUTER JOIN ultimo_dia u USING (produto_id, cd_id)
  WHERE coalesce(s.fisico, 0) <> coalesce(u.estoque_final, 0)
  UNION ALL SELECT 'fato_estoque_diario: variação do estoque = soma das 7 colunas de movimento', count_if(variacao_estoque <> soma_movimentos) FROM variacao
  UNION ALL SELECT 'fato_estoque_diario: série sem lacuna de dias', count_if(salto_dias <> 1) FROM variacao
  UNION ALL SELECT 'fato_estoque_diario: série de cada par vai até a data de referência', pares_sem_o_dia_da_referencia FROM ultimo_por_par
  UNION ALL SELECT 'fato_estoque_diario: dia_em_ruptura = estoque_final <= 0', count_if(dia_em_ruptura <> (estoque_final <= 0)) FROM variacao
  UNION ALL SELECT 'qtd_pedida: fato_vendas_diarias x silver.item_venda',
    CASE WHEN abs(
      coalesce((SELECT sum(qtd_pedida) FROM gold.fato_vendas_diarias), 0)
      - coalesce((SELECT sum(i.qtd_pedida) FROM silver.item_venda i CROSS JOIN ref r WHERE i.eh_venda_confirmada AND NOT i.eh_servico AND i.dia_pedido <= r.data_referencia), 0)
    ) <= 0.001 THEN 0 ELSE 1 END
  UNION ALL SELECT 'qtd_pedida: fato_atendimento_cliente x silver.item_venda',
    CASE WHEN abs(
      coalesce((SELECT sum(qtd_pedida) FROM gold.fato_atendimento_cliente), 0)
      - coalesce((SELECT sum(i.qtd_pedida) FROM silver.item_venda i CROSS JOIN ref r WHERE i.eh_venda_confirmada AND NOT i.eh_servico AND i.dia_pedido <= r.data_referencia), 0)
    ) <= 0.001 THEN 0 ELSE 1 END
  UNION ALL SELECT 'qtd_pendente: fato_compras_abertas x silver.item_compra',
    CASE WHEN abs(
      coalesce((SELECT sum(qtd_pendente) FROM gold.fato_compras_abertas), 0)
      - coalesce((SELECT sum(qtd_pendente) FROM silver.item_compra WHERE qtd_pendente > 0), 0)
    ) <= 0.001 THEN 0 ELSE 1 END
  UNION ALL SELECT 'linhas: fato_compras_abertas x silver.item_compra',
    abs((SELECT count(*) FROM gold.fato_compras_abertas) - (SELECT count_if(qtd_pendente > 0) FROM silver.item_compra))
  UNION ALL SELECT 'qtd_pendente: kpi_fornecedor x fato_compras_abertas',
    CASE WHEN abs(
      coalesce((SELECT sum(qtd_pendente) FROM gold.kpi_fornecedor), 0)
      - coalesce((SELECT sum(qtd_pendente) FROM gold.fato_compras_abertas), 0)
    ) <= 0.001 THEN 0 ELSE 1 END
  UNION ALL SELECT 'qtd_atrasada: kpi_fornecedor x fato_compras_abertas',
    CASE WHEN abs(
      coalesce((SELECT sum(qtd_atrasada) FROM gold.kpi_fornecedor), 0)
      - coalesce((SELECT sum(qtd_pendente) FROM gold.fato_compras_abertas WHERE esta_atrasada), 0)
    ) <= 0.001 THEN 0 ELSE 1 END
  UNION ALL SELECT 'qtd_a_receber: risco_ruptura x fato_compras_abertas nos pares do mart',
    CASE WHEN abs(
      coalesce((SELECT sum(qtd_a_receber) FROM gold.risco_ruptura), 0)
      - coalesce((SELECT sum(c.qtd_pendente) FROM gold.fato_compras_abertas c JOIN gold.risco_ruptura r ON c.produto_id = r.produto_id AND c.cd_id = r.cd_id), 0)
    ) <= 0.001 THEN 0 ELSE 1 END
  UNION ALL SELECT 'qtd_compra_atrasada: risco_ruptura x fato_compras_abertas nos pares do mart',
    CASE WHEN abs(
      coalesce((SELECT sum(qtd_compra_atrasada) FROM gold.risco_ruptura), 0)
      - coalesce((SELECT sum(c.qtd_pendente) FROM gold.fato_compras_abertas c JOIN gold.risco_ruptura r ON c.produto_id = r.produto_id AND c.cd_id = r.cd_id WHERE c.esta_atrasada), 0)
    ) <= 0.001 THEN 0 ELSE 1 END
  UNION ALL SELECT 'qtd_recebida: fato_recebimento_fornecedor x silver.recebimento_compra',
    CASE WHEN abs(
      coalesce((SELECT sum(qtd_recebida) FROM gold.fato_recebimento_fornecedor), 0)
      - coalesce((SELECT sum(quantidade) FROM silver.recebimento_compra c CROSS JOIN ref r WHERE c.item_compra_id IS NOT NULL AND c.dia_recebimento <= r.data_referencia), 0)
    ) <= 0.001 THEN 0 ELSE 1 END
  UNION ALL SELECT 'linhas: fato_contas_pagar x silver.parcela_pagar sem rascunho',
    abs((SELECT count(*) FROM gold.fato_contas_pagar) - (SELECT count_if(NOT eh_rascunho) FROM silver.parcela_pagar))
  UNION ALL SELECT 'saldo_aberto: fato_contas_pagar x silver.parcela_pagar sem rascunho',
    CASE WHEN abs(
      coalesce((SELECT sum(saldo_aberto) FROM gold.fato_contas_pagar), 0)
      - coalesce((SELECT sum(saldo_aberto) FROM silver.parcela_pagar WHERE NOT eh_rascunho), 0)
    ) <= 0.001 THEN 0 ELSE 1 END
  UNION ALL SELECT 'saldo_a_pagar: kpi_fornecedor x fato_contas_pagar',
    CASE WHEN abs(
      coalesce((SELECT sum(saldo_a_pagar) FROM gold.kpi_fornecedor), 0)
      - coalesce((SELECT sum(saldo_aberto) FROM gold.fato_contas_pagar), 0)
    ) <= 0.001 THEN 0 ELSE 1 END
  UNION ALL SELECT 'saldo_vencido: kpi_fornecedor x fato_contas_pagar',
    CASE WHEN abs(
      coalesce((SELECT sum(saldo_vencido) FROM gold.kpi_fornecedor), 0)
      - coalesce((SELECT sum(saldo_aberto) FROM gold.fato_contas_pagar WHERE situacao = 'vencida'), 0)
    ) <= 0.001 THEN 0 ELSE 1 END
  UNION ALL SELECT 'linhas: dim_produto x silver.produto', abs((SELECT count(*) FROM gold.dim_produto) - (SELECT count(*) FROM silver.produto))
  UNION ALL SELECT 'linhas: dim_cd x silver.cd', abs((SELECT count(*) FROM gold.dim_cd) - (SELECT count(*) FROM silver.cd))
  UNION ALL SELECT 'linhas: dim_municipio x silver.municipio', abs((SELECT count(*) FROM gold.dim_municipio) - (SELECT count(*) FROM silver.municipio))
  UNION ALL SELECT 'linhas: dim_fornecedor x silver.fornecedor', abs((SELECT count(*) FROM gold.dim_fornecedor) - (SELECT count(*) FROM silver.fornecedor))
  UNION ALL SELECT 'linhas: dim_cliente x silver.cliente', abs((SELECT count(*) FROM gold.dim_cliente) - (SELECT count(*) FROM silver.cliente))
  UNION ALL SELECT 'linhas: kpi_fornecedor x dim_fornecedor', abs((SELECT count(*) FROM gold.kpi_fornecedor) - (SELECT count(*) FROM gold.dim_fornecedor))
  UNION ALL SELECT 'linhas: dim_evento_regional cobre toda ocorrência de silver.evento_regional', CASE WHEN (SELECT count(DISTINCT struct(evento_codigo, ano)) FROM gold.dim_evento_regional) = (SELECT count(*) FROM silver.evento_regional) THEN 0 ELSE 1 END
),
regras_risco AS (
  SELECT r.*,
         CASE
           WHEN demanda_91d <= 0 THEN 'SEM GIRO'
           WHEN (estoque_disponivel <= 0 AND demanda_28d > 0) OR dias_ate_ruptura <= 7 THEN 'CRÍTICO'
           WHEN dias_ate_ruptura BETWEEN 8 AND 21 THEN 'ALTO'
           WHEN dias_ate_ruptura BETWEEN 22 AND 28 OR (tem_regra_reposicao AND estoque_disponivel < ponto_pedido_erp AND qtd_a_receber <= 0) THEN 'MÉDIO'
           ELSE 'BAIXO'
         END AS classe_recalculada
  FROM gold.risco_ruptura r
),
confirmacao AS (
  SELECT uf, categoria_id, evento_codigo,
         count(DISTINCT efeito_confirmado) AS valores_confirmado,
         first(efeito_confirmado) AS confirmado
  FROM gold.fator_sazonal
  GROUP BY uf, categoria_id, evento_codigo
),
ativacao AS (
  SELECT uf, evento_codigo,
         count(DISTINCT evento_ativo) AS valores_ativo,
         first(evento_ativo) AS ativo,
         count_if(confirmado) AS categorias_confirmadas
  FROM (
    SELECT f.uf, f.evento_codigo, f.evento_ativo, c.confirmado, f.categoria_id
    FROM (SELECT DISTINCT uf, evento_codigo, categoria_id, evento_ativo FROM gold.fator_sazonal) f
    JOIN confirmacao c ON f.uf = c.uf AND f.categoria_id = c.categoria_id AND f.evento_codigo = c.evento_codigo
  )
  GROUP BY uf, evento_codigo
),
regras AS (
  SELECT 'risco_ruptura: classe fora das cinco válidas' AS verificacao, count_if(classe_risco IS NULL OR classe_risco NOT IN ('SEM GIRO', 'CRÍTICO', 'ALTO', 'MÉDIO', 'BAIXO')) AS problemas FROM regras_risco
  UNION ALL SELECT 'risco_ruptura: disponível <= 0 com demanda em 28 dias que não é CRÍTICO', count_if(estoque_disponivel <= 0 AND demanda_28d > 0 AND classe_risco <> 'CRÍTICO') FROM regras_risco
  UNION ALL SELECT 'risco_ruptura: SEM GIRO com demanda em 91 dias', count_if(classe_risco = 'SEM GIRO' AND demanda_91d > 0) FROM regras_risco
  UNION ALL SELECT 'risco_ruptura: sem demanda em 91 dias e fora de SEM GIRO', count_if(classe_risco <> 'SEM GIRO' AND demanda_91d <= 0) FROM regras_risco
  UNION ALL SELECT 'risco_ruptura: classe diferente da recalculada pelos números da linha', count_if(classe_risco <> classe_recalculada) FROM regras_risco
  UNION ALL SELECT 'risco_ruptura: motivo_risco nulo fora de SEM GIRO', count_if(classe_risco <> 'SEM GIRO' AND motivo_risco IS NULL) FROM regras_risco
  UNION ALL SELECT 'risco_ruptura: dias_ate_ruptura diferente de data_prevista_ruptura menos a referência', count_if(data_prevista_ruptura IS NOT NULL AND dias_ate_ruptura <> datediff(data_prevista_ruptura, data_referencia)) FROM regras_risco
  UNION ALL SELECT 'risco_ruptura: ruptura prevista sem estoque projetado negativo, ou o contrário', count_if((data_prevista_ruptura IS NOT NULL) <> (min_estoque_projetado < 0)) FROM regras_risco
  UNION ALL SELECT 'risco_ruptura: qtd_faltante_28d diferente do oposto do menor estoque projetado', count_if(qtd_faltante_28d <> greatest(-min_estoque_projetado, 0)) FROM regras_risco
  UNION ALL SELECT 'risco_ruptura: quantidade ou valor negativo onde não pode', count_if(demanda_28d < 0 OR demanda_91d < 0 OR demanda_base_dia < 0 OR qtd_a_receber < 0 OR qtd_compra_atrasada < 0 OR qtd_faltante_28d < 0 OR valor_em_risco < 0 OR cobertura_dias < 0) FROM regras_risco
  UNION ALL SELECT 'risco_ruptura: fator semanal negativo ou nulo', count_if(least(fator_semana_1, fator_semana_2, fator_semana_3, fator_semana_4) < 0 OR fator_semana_1 IS NULL OR fator_semana_2 IS NULL OR fator_semana_3 IS NULL OR fator_semana_4 IS NULL) FROM regras_risco
  UNION ALL SELECT 'risco_ruptura: qtd_compra_atrasada maior que qtd_a_receber', count_if(qtd_compra_atrasada > qtd_a_receber) FROM regras_risco
  UNION ALL SELECT 'risco_ruptura: demanda_possivelmente_subestimada diferente de 7 ou mais dias sem estoque', count_if(demanda_possivelmente_subestimada <> (dias_sem_estoque_28d >= 7)) FROM regras_risco
  UNION ALL SELECT 'risco_ruptura: par fora de produto ativo, estocável e não serviço em CD ativo',
    count(*) FROM gold.risco_ruptura r
    LEFT ANTI JOIN (SELECT p.produto_id, c.cd_id FROM gold.dim_produto p CROSS JOIN gold.dim_cd c WHERE p.ativo AND p.controla_estoque AND NOT p.eh_servico AND c.ativo) e
      ON r.produto_id = e.produto_id AND r.cd_id = e.cd_id
  UNION ALL SELECT 'risco_ruptura: linhas diferentes de produtos elegíveis vezes CDs ativos',
    abs((SELECT count(*) FROM gold.risco_ruptura)
      - (SELECT count_if(p.ativo AND p.controla_estoque AND NOT p.eh_servico) FROM gold.dim_produto p) * (SELECT count_if(ativo) FROM gold.dim_cd))
  UNION ALL SELECT 'fato_estoque_diario e fato_vendas_diarias: linhas de serviço',
    (SELECT count(*) FROM pares_estoque e JOIN gold.dim_produto p ON e.produto_id = p.produto_id WHERE p.eh_servico)
    + (SELECT count(*) FROM gold.fato_vendas_diarias v JOIN gold.dim_produto p ON v.produto_id = p.produto_id WHERE p.eh_servico)
  UNION ALL SELECT 'fato_vendas_diarias: dia depois da data de referência', count_if(dia > data_referencia) FROM gold.fato_vendas_diarias
  UNION ALL SELECT 'fato_compras_abertas: quantidade pendente não positiva ou chegada esperada até a referência', count_if(qtd_pendente <= 0 OR chegada_esperada <= data_referencia) FROM gold.fato_compras_abertas
  UNION ALL SELECT 'fato_contas_pagar: situação inconsistente com saldo, vencimento ou faixa',
    count_if(situacao NOT IN ('paga', 'sem_vencimento', 'vencida', 'a_vencer')
      OR (situacao = 'paga' AND saldo_aberto > 0)
      OR (situacao <> 'paga' AND saldo_aberto <= 0)
      OR (situacao = 'vencida' AND (dias_vencidos IS NULL OR dias_vencidos <= 0))
      OR (situacao <> 'vencida' AND (dias_vencidos IS NOT NULL OR faixa_aging <> situacao))
      OR (situacao = 'vencida' AND faixa_aging NOT IN ('1-30', '31-60', '61-90', '90+')))
    FROM gold.fato_contas_pagar
  UNION ALL SELECT 'kpi_fornecedor: percentual fora de 0 a 100', count_if(pct_no_prazo NOT BETWEEN 0 AND 100 OR pct_parcial NOT BETWEEN 0 AND 100) FROM gold.kpi_fornecedor
  UNION ALL SELECT 'kpi_fornecedor: sem_historico diferente de zero linhas recebidas', count_if(sem_historico <> (linhas_recebidas = 0)) FROM gold.kpi_fornecedor
  UNION ALL SELECT 'fator_sazonal: fator nulo ou negativo', count_if(fator IS NULL OR fator < 0) FROM gold.fator_sazonal
  UNION ALL SELECT 'fator_sazonal: semana relativa fora de -3 a 1', count_if(semana_relativa NOT BETWEEN -3 AND 1) FROM gold.fator_sazonal
  UNION ALL SELECT 'fator_sazonal: efeito_confirmado varia dentro de uf, categoria e evento', count_if(valores_confirmado <> 1) FROM confirmacao
  UNION ALL SELECT 'fator_sazonal: evento_ativo varia dentro de uf e evento', count_if(valores_ativo <> 1) FROM ativacao
  UNION ALL SELECT 'fator_sazonal: evento_ativo diferente de 2 ou mais categorias confirmadas', count_if(ativo <> (categorias_confirmadas >= 2)) FROM ativacao
  UNION ALL SELECT 'dim_produto: modelo com fornecedor mas sem fornecedor principal', count_if(fornecedor_principal_id IS NULL AND modelo_id IN (SELECT modelo_id FROM silver.fornecedor_produto)) FROM gold.dim_produto
  UNION ALL SELECT 'dim_calendario: UF sem cobertura do horizonte', count_if(ultimo_dia_do_calendario < date_add(data_referencia, 28)) FROM gold.dim_calendario
  UNION ALL SELECT 'saude_dados: status fora das válidas', count_if(status NOT IN ('ok','falha','atencao','registrado')) FROM gold.saude_dados
  UNION ALL SELECT 'analise_evento_regional: status fora das válidas', count_if(status NOT IN ('efeito_confirmado','sem_efeito','historico_insuficiente')) FROM gold.analise_evento_regional
  UNION ALL SELECT 'perfil_evento_regional: semana_relativa fora de -3 a 1', count_if(semana_relativa NOT BETWEEN -3 AND 1) FROM gold.perfil_evento_regional
),
corte AS (
  SELECT 'dim_produto' AS tabela, count_if(t.data_referencia IS NULL OR t.data_referencia <> r.data_referencia) AS divergentes FROM gold.dim_produto t CROSS JOIN ref r
  UNION ALL SELECT 'dim_cd', count_if(t.data_referencia IS NULL OR t.data_referencia <> r.data_referencia) FROM gold.dim_cd t CROSS JOIN ref r
  UNION ALL SELECT 'dim_municipio', count_if(t.data_referencia IS NULL OR t.data_referencia <> r.data_referencia) FROM gold.dim_municipio t CROSS JOIN ref r
  UNION ALL SELECT 'dim_fornecedor', count_if(t.data_referencia IS NULL OR t.data_referencia <> r.data_referencia) FROM gold.dim_fornecedor t CROSS JOIN ref r
  UNION ALL SELECT 'dim_cliente', count_if(t.data_referencia IS NULL OR t.data_referencia <> r.data_referencia) FROM gold.dim_cliente t CROSS JOIN ref r
  UNION ALL SELECT 'dim_calendario', count_if(t.data_referencia IS NULL OR t.data_referencia <> r.data_referencia) FROM gold.dim_calendario t CROSS JOIN ref r
  UNION ALL SELECT 'dim_evento_regional', count_if(t.data_referencia IS NULL OR t.data_referencia <> r.data_referencia) FROM gold.dim_evento_regional t CROSS JOIN ref r
  UNION ALL SELECT 'fato_estoque_diario', count_if(t.data_referencia IS NULL OR t.data_referencia <> r.data_referencia) FROM gold.fato_estoque_diario t CROSS JOIN ref r
  UNION ALL SELECT 'fato_vendas_diarias', count_if(t.data_referencia IS NULL OR t.data_referencia <> r.data_referencia) FROM gold.fato_vendas_diarias t CROSS JOIN ref r
  UNION ALL SELECT 'fato_atendimento_cliente', count_if(t.data_referencia IS NULL OR t.data_referencia <> r.data_referencia) FROM gold.fato_atendimento_cliente t CROSS JOIN ref r
  UNION ALL SELECT 'fato_compras_abertas', count_if(t.data_referencia IS NULL OR t.data_referencia <> r.data_referencia) FROM gold.fato_compras_abertas t CROSS JOIN ref r
  UNION ALL SELECT 'fato_recebimento_fornecedor', count_if(t.data_referencia IS NULL OR t.data_referencia <> r.data_referencia) FROM gold.fato_recebimento_fornecedor t CROSS JOIN ref r
  UNION ALL SELECT 'fato_contas_pagar', count_if(t.data_referencia IS NULL OR t.data_referencia <> r.data_referencia) FROM gold.fato_contas_pagar t CROSS JOIN ref r
  UNION ALL SELECT 'kpi_fornecedor', count_if(t.data_referencia IS NULL OR t.data_referencia <> r.data_referencia) FROM gold.kpi_fornecedor t CROSS JOIN ref r
  UNION ALL SELECT 'fator_sazonal', count_if(t.data_referencia IS NULL OR t.data_referencia <> r.data_referencia) FROM gold.fator_sazonal t CROSS JOIN ref r
  UNION ALL SELECT 'risco_ruptura', count_if(t.data_referencia IS NULL OR t.data_referencia <> r.data_referencia) FROM gold.risco_ruptura t CROSS JOIN ref r
  UNION ALL SELECT 'saude_dados', count_if(t.data_referencia IS NULL OR t.data_referencia <> r.data_referencia) FROM gold.saude_dados t CROSS JOIN ref r
  UNION ALL SELECT 'analise_evento_regional', count_if(t.data_referencia IS NULL OR t.data_referencia <> r.data_referencia) FROM gold.analise_evento_regional t CROSS JOIN ref r
  UNION ALL SELECT 'perfil_evento_regional', count_if(t.data_referencia IS NULL OR t.data_referencia <> r.data_referencia) FROM gold.perfil_evento_regional t CROSS JOIN ref r
  UNION ALL SELECT 'serie_demanda_semanal', count_if(t.data_referencia IS NULL OR t.data_referencia <> r.data_referencia) FROM gold.serie_demanda_semanal t CROSS JOIN ref r
  UNION ALL SELECT 'risco_ruptura_historico', count_if(t.data_referencia IS NULL OR t.data_referencia <> r.data_referencia) FROM gold.risco_ruptura_historico t CROSS JOIN ref r
)
SELECT concat('grain: ', tabela) AS verificacao,
       CASE WHEN linhas = 0 THEN 1 ELSE (linhas - chaves_distintas) + chaves_nulas END AS problemas
FROM grain
UNION ALL SELECT concat('tabela da gold fora do teste de grain: ', t.table_name), 1
  FROM information_schema.tables t
  WHERE t.table_schema = 'gold'
    AND NOT startswith(t.table_name, '__materialization_')
    AND NOT startswith(t.table_name, 'event_log_')
    AND t.table_name NOT IN ('previsao_demanda', 'previsao_risco_ruptura')
    AND t.table_name NOT IN (SELECT tabela FROM grain)
UNION ALL SELECT concat('integridade: ', relacao), orfaos FROM orfaos
UNION ALL SELECT concat('reconciliação: ', verificacao), problemas FROM reconciliacao
UNION ALL SELECT concat('regra: ', verificacao), problemas FROM regras
UNION ALL SELECT concat('corte: data_referencia de ', tabela, ' diferente de silver.parametros_execucao'), divergentes FROM corte
UNION ALL SELECT concat('LGPD: coluna sensível em gold.', c.table_name, '.', c.column_name), 1
  FROM information_schema.columns c
  WHERE c.table_schema = 'gold'
    AND NOT startswith(c.table_name, '__materialization_')
    AND (c.column_name RLIKE '(?i)hash|e_?mail|telefone|celular|cpf|cnpj'
         OR (c.column_name RLIKE '(?i)documento' AND NOT (c.table_name = 'dim_fornecedor' AND c.column_name = 'documento_mascarado')))
UNION ALL SELECT 'LGPD: dim_fornecedor.documento_mascarado com mais de 2 dígitos à mostra',
  count_if(length(regexp_replace(documento_mascarado, '[^0-9]', '')) > 2) FROM gold.dim_fornecedor
UNION ALL SELECT 'LGPD: dim_cliente.vendedor fora do pseudônimo Usuário',
  count_if(vendedor IS NOT NULL AND NOT startswith(vendedor, 'Usuário ')) FROM gold.dim_cliente
UNION ALL SELECT 'LGPD: dim_cliente.nome_exibicao de pessoa física fora do pseudônimo Cliente PF',
  count_if(tipo_pessoa = 'PF' AND NOT startswith(nome_exibicao, 'Cliente PF ')) FROM gold.dim_cliente
UNION ALL SELECT concat('idempotencia: ', tabela), CASE WHEN igual_a_anterior THEN 0 ELSE 1 END FROM idempotencia_gold
UNION ALL SELECT verificacao, problemas FROM previsoes_gold;

SELECT * FROM invariantes_gold ORDER BY problemas = 0, verificacao;

SELECT assert_true(
  count_if(problemas <> 0) = 0,
  concat('Invariantes da gold violados em: ', array_join(collect_list(CASE WHEN problemas <> 0 THEN verificacao END), ', '))
) AS invariantes_ok
FROM invariantes_gold;
