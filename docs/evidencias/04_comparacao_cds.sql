WITH eventos_ativos AS (
  SELECT evento_codigo, count(*) AS cds_confirmados
  FROM (
    SELECT DISTINCT evento_codigo, cd_sigla
    FROM estoque.gold.analise_evento_regional
    WHERE status = 'efeito_confirmado'
  )
  GROUP BY evento_codigo
)
SELECT
  a.evento_codigo,
  a.cd_sigla,
  a.uf,
  avg(a.indice_14d) AS indice_medio,
  avg(a.indice_vs_outros_cds) AS indice_vs_outros_cds_medio
FROM estoque.gold.analise_evento_regional a
JOIN eventos_ativos e ON e.evento_codigo = a.evento_codigo
WHERE e.cds_confirmados >= 2
GROUP BY a.evento_codigo, a.cd_sigla, a.uf
