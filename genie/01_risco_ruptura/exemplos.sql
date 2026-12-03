WITH ref AS (
  SELECT DISTINCT
    data_referencia,
    date_sub(data_referencia, pmod(dayofweek(data_referencia) + 5, 7)) AS semana_inicio,
    date_add(date_sub(data_referencia, pmod(dayofweek(data_referencia) + 5, 7)), 6) AS semana_fim
  FROM estoque.gold.risco_ruptura
)
SELECT
  r.codigo,
  r.produto,
  r.codigo_ambiguo,
  r.categoria,
  r.cd_sigla,
  r.classe_risco,
  r.estoque_disponivel,
  r.cobertura_dias,
  r.data_prevista_ruptura,
  r.dias_ate_ruptura,
  r.proxima_chegada_data,
  r.proxima_chegada_qtd,
  r.valor_em_risco,
  r.motivo_risco,
  ref.semana_inicio,
  ref.semana_fim
FROM estoque.gold.risco_ruptura r
CROSS JOIN ref
WHERE r.uf = 'PA'
  AND r.classe_risco <> 'SEM GIRO'
  AND (
    (r.estoque_disponivel <= 0 AND r.demanda_28d > 0)
    OR r.data_prevista_ruptura <= ref.semana_fim
  )
ORDER BY r.data_prevista_ruptura ASC NULLS FIRST, r.valor_em_risco DESC;


WITH ref AS (
  SELECT DISTINCT
    data_referencia,
    date_add(date_sub(data_referencia, pmod(dayofweek(data_referencia) + 5, 7)), 6) AS semana_fim
  FROM estoque.gold.risco_ruptura
),
em_risco_semana AS (
  SELECT r.*
  FROM estoque.gold.risco_ruptura r
  CROSS JOIN ref
  WHERE r.uf = 'PA'
    AND r.classe_risco <> 'SEM GIRO'
    AND (
      (r.estoque_disponivel <= 0 AND r.demanda_28d > 0)
      OR r.data_prevista_ruptura <= ref.semana_fim
    )
)
SELECT
  CASE WHEN grouping(cd_sigla) = 1 THEN 'TOTAL' ELSE cd_sigla END AS cd_ou_total,
  count(*) AS itens_produto_cd,
  count(DISTINCT produto_id) AS produtos_distintos,
  sum(CASE WHEN estoque_disponivel <= 0 AND demanda_28d > 0 THEN 1 ELSE 0 END) AS itens_ja_sem_estoque,
  sum(valor_em_risco) AS valor_em_risco_28d,
  grouping(cd_sigla) AS eh_total
FROM em_risco_semana
GROUP BY GROUPING SETS ((cd_sigla), ())
ORDER BY eh_total, itens_produto_cd DESC;


SELECT
  codigo,
  produto,
  codigo_ambiguo,
  cd_sigla,
  classe_risco,
  estoque_disponivel,
  data_prevista_ruptura,
  dias_ate_ruptura,
  valor_em_risco,
  motivo_risco
FROM estoque.gold.risco_ruptura
WHERE uf = 'PA'
  AND classe_risco <> 'SEM GIRO'
  AND (
    (estoque_disponivel <= 0 AND demanda_28d > 0)
    OR data_prevista_ruptura <= date_add(data_referencia, 7)
  )
ORDER BY data_prevista_ruptura ASC NULLS FIRST, valor_em_risco DESC;


SELECT
  codigo,
  produto,
  codigo_ambiguo,
  cd_sigla,
  CASE WHEN estoque_disponivel <= 0 THEN 'já sem estoque hoje' ELSE 'rompe amanhã' END AS situacao,
  estoque_disponivel,
  data_prevista_ruptura,
  proxima_chegada_data,
  proxima_chegada_qtd,
  valor_em_risco,
  motivo_risco
FROM estoque.gold.risco_ruptura
WHERE uf = 'PA'
  AND classe_risco <> 'SEM GIRO'
  AND data_prevista_ruptura = date_add(data_referencia, 1)
ORDER BY situacao, valor_em_risco DESC;


SELECT
  codigo,
  produto,
  codigo_ambiguo,
  categoria,
  cd_sigla,
  classe_risco,
  estoque_disponivel,
  cobertura_dias,
  data_prevista_ruptura,
  dias_ate_ruptura,
  valor_em_risco,
  motivo_risco
FROM estoque.gold.risco_ruptura
WHERE uf = 'PA'
  AND classe_risco IN ('CRÍTICO', 'ALTO')
ORDER BY
  CASE classe_risco WHEN 'CRÍTICO' THEN 1 WHEN 'ALTO' THEN 2 END,
  dias_ate_ruptura ASC NULLS LAST,
  valor_em_risco DESC;


SELECT
  categoria,
  count(*) AS itens_produto_cd,
  sum(CASE WHEN classe_risco = 'CRÍTICO' THEN 1 ELSE 0 END) AS itens_criticos,
  sum(CASE WHEN classe_risco = 'ALTO' THEN 1 ELSE 0 END) AS itens_alto,
  sum(CASE WHEN classe_risco = 'MÉDIO' THEN 1 ELSE 0 END) AS itens_medio,
  sum(valor_em_risco) AS valor_em_risco_28d
FROM estoque.gold.risco_ruptura
WHERE uf = 'PA'
  AND classe_risco IN ('CRÍTICO', 'ALTO', 'MÉDIO')
GROUP BY categoria
ORDER BY valor_em_risco_28d DESC;


SELECT
  produto_id,
  codigo,
  produto,
  codigo_ambiguo,
  categoria,
  cd_sigla,
  classe_risco,
  estoque_disponivel,
  cobertura_dias,
  demanda_28d,
  data_prevista_ruptura,
  proxima_chegada_data,
  proxima_chegada_qtd,
  qtd_compra_atrasada,
  fornecedor_principal,
  atraso_mediano_fornecedor_dias,
  evento_no_horizonte,
  demanda_possivelmente_subestimada,
  motivo_risco
FROM estoque.gold.risco_ruptura
WHERE uf = 'PA'
  AND (
    upper(codigo) = upper(:produto)
    OR lower(produto) LIKE concat('%', lower(:produto), '%')
  )
ORDER BY
  produto_id,
  CASE classe_risco WHEN 'CRÍTICO' THEN 1 WHEN 'ALTO' THEN 2 WHEN 'MÉDIO' THEN 3 WHEN 'BAIXO' THEN 4 ELSE 5 END,
  cd_sigla;


SELECT
  produto_id,
  codigo,
  produto,
  categoria,
  cd_sigla,
  classe_risco,
  estoque_disponivel,
  cobertura_dias,
  data_prevista_ruptura,
  motivo_risco
FROM estoque.gold.risco_ruptura
WHERE codigo = 'MER00033'
  AND uf = 'PA'
ORDER BY
  produto_id,
  CASE classe_risco WHEN 'CRÍTICO' THEN 1 WHEN 'ALTO' THEN 2 WHEN 'MÉDIO' THEN 3 WHEN 'BAIXO' THEN 4 ELSE 5 END,
  cd_sigla;


SELECT
  produto_id,
  codigo,
  produto,
  cd_sigla,
  classe_risco,
  motivo_risco
FROM estoque.gold.risco_ruptura
WHERE produto_id = 374
ORDER BY cd_sigla;


SELECT
  r.codigo,
  r.produto,
  r.codigo_ambiguo,
  r.categoria,
  r.classe_risco,
  r.estoque_disponivel,
  r.data_prevista_ruptura,
  r.evento_no_horizonte,
  r.data_evento_horizonte,
  r.fator_pico_horizonte,
  CASE WHEN r.fator_pico_horizonte < 1.1 THEN 'risco vem de outros motivos' ELSE 'evento pesa no risco' END AS efeito_do_evento,
  greatest(r.fator_semana_1, r.fator_semana_2, r.fator_semana_3, r.fator_semana_4) AS fator_maximo_semanal,
  r.fator_semana_1,
  r.fator_semana_2,
  r.fator_semana_3,
  r.fator_semana_4,
  r.qtd_faltante_28d,
  r.valor_em_risco,
  r.motivo_risco
FROM estoque.gold.risco_ruptura r
WHERE r.cd_sigla = 'BEL'
  AND r.classe_risco IN ('CRÍTICO', 'ALTO')
  AND r.evento_no_horizonte = 'Círio de Nazaré'
ORDER BY
  CASE r.classe_risco WHEN 'CRÍTICO' THEN 1 WHEN 'ALTO' THEN 2 END,
  r.fator_pico_horizonte DESC,
  r.valor_em_risco DESC;


SELECT
  d.codigo,
  d.produto,
  d.codigo_ambiguo,
  d.cd_sigla,
  d.classe_risco,
  r.probabilidade_ruptura_28d,
  r.faixa_probabilidade,
  r.principais_fatores,
  r.data_referencia AS data_referencia_previsao,
  d.data_referencia AS data_referencia_risco
FROM estoque.gold.previsao_risco_ruptura r
JOIN estoque.gold.risco_ruptura d
  ON d.produto_id = r.produto_id AND d.cd_id = r.cd_id
WHERE r.faixa_probabilidade = 'alta'
  AND d.classe_risco <> 'SEM GIRO'
  AND d.uf = 'PA'
ORDER BY r.probabilidade_ruptura_28d DESC;


SELECT
  d.codigo,
  d.produto,
  d.codigo_ambiguo,
  d.cd_sigla,
  d.classe_risco,
  r.probabilidade_ruptura_28d,
  r.faixa_probabilidade,
  r.principais_fatores,
  d.motivo_risco,
  r.data_referencia AS data_referencia_previsao,
  d.data_referencia AS data_referencia_risco,
  CASE
    WHEN r.faixa_probabilidade = 'alta' AND d.classe_risco = 'BAIXO' THEN 'modelo mais pessimista que a regra'
    ELSE 'regra mais pessimista que o modelo'
  END AS tipo_discordancia
FROM estoque.gold.previsao_risco_ruptura r
JOIN estoque.gold.risco_ruptura d
  ON d.produto_id = r.produto_id AND d.cd_id = r.cd_id
WHERE d.classe_risco <> 'SEM GIRO'
  AND d.uf = 'PA'
  AND (
    (r.faixa_probabilidade = 'alta' AND d.classe_risco = 'BAIXO')
    OR (r.faixa_probabilidade = 'baixa' AND d.classe_risco IN ('CRÍTICO', 'ALTO'))
  )
ORDER BY tipo_discordancia, r.probabilidade_ruptura_28d DESC;
