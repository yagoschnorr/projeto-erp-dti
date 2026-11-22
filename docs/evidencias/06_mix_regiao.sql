WITH ref AS (SELECT data_referencia FROM estoque.silver.parametros_execucao),
receita_cd AS (
  SELECT v.cd_id, sum(v.valor_pedido) AS receita
  FROM estoque.gold.fato_vendas_diarias v
  CROSS JOIN ref
  WHERE v.dia BETWEEN add_months(ref.data_referencia, -12) AND ref.data_referencia
  GROUP BY v.cd_id
),
com_cd AS (
  SELECT r.cd_id, c.sigla AS cd_sigla, c.uf, r.receita
  FROM receita_cd r
  JOIN estoque.gold.dim_cd c ON c.cd_id = r.cd_id
),
total_uf AS (
  SELECT uf, sum(receita) AS receita_uf
  FROM com_cd
  GROUP BY uf
)
SELECT
  c.cd_sigla,
  c.uf,
  c.receita,
  t.receita_uf,
  c.receita * 100.0 / nullif(t.receita_uf, 0) AS pct_receita_vs_uf
FROM com_cd c
JOIN total_uf t ON t.uf = c.uf
ORDER BY c.uf, c.receita DESC
