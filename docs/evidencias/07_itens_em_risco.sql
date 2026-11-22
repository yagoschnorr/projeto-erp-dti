WITH ref AS (SELECT data_referencia FROM estoque.silver.parametros_execucao),
proximo AS (
  SELECT e.cd_sigla, e.evento_codigo, e.data_central,
         row_number() OVER (PARTITION BY e.cd_sigla ORDER BY e.data_central) AS ordem
  FROM estoque.gold.dim_evento_regional e
  CROSS JOIN ref
  WHERE e.data_central > ref.data_referencia
),
categorias_evento AS (
  SELECT DISTINCT a.cd_sigla, a.evento_codigo, a.categoria_id, a.categoria
  FROM estoque.gold.analise_evento_regional a
  JOIN proximo p ON p.cd_sigla = a.cd_sigla AND p.evento_codigo = a.evento_codigo AND p.ordem = 1
  WHERE a.status = 'efeito_confirmado'
)
SELECT
  ce.cd_sigla,
  ce.evento_codigo,
  r.categoria,
  r.codigo,
  r.produto,
  r.classe_risco,
  r.estoque_disponivel,
  r.dias_ate_ruptura,
  r.valor_em_risco,
  r.evento_no_horizonte,
  r.fator_pico_horizonte
FROM categorias_evento ce
JOIN estoque.gold.risco_ruptura r
  ON r.cd_sigla = ce.cd_sigla AND r.categoria_id = ce.categoria_id
WHERE r.classe_risco IN ('CRÍTICO', 'ALTO')
ORDER BY ce.cd_sigla, r.classe_risco, r.dias_ate_ruptura
