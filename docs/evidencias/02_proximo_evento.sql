WITH ref AS (SELECT data_referencia FROM estoque.silver.parametros_execucao)
SELECT
  e.evento_codigo,
  e.nome,
  e.abrangencia,
  e.uf,
  e.cd_sigla,
  e.data_central,
  e.confianca_data,
  CASE WHEN e.confianca_data = 'a_confirmar' THEN 'data a confirmar' ELSE NULL END AS aviso_data,
  datediff(e.data_central, ref.data_referencia) AS dias_ate_evento,
  ref.data_referencia
FROM estoque.gold.dim_evento_regional e
CROSS JOIN ref
WHERE e.data_central > ref.data_referencia
ORDER BY e.data_central
