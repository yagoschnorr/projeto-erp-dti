SELECT
  a.evento_codigo,
  e.nome,
  a.cd_sigla,
  a.uf,
  a.categoria,
  max(a.status) AS status,
  max(e.confianca_data) AS confianca_data,
  CASE WHEN max(e.confianca_data) = 'a_confirmar' THEN 'data a confirmar' ELSE NULL END AS aviso_data,
  CASE WHEN max(a.status) = 'sem_efeito' THEN 'monitorado, sem efeito detectado' ELSE NULL END AS aviso_status,
  max(e.data_central) AS data_central_mais_recente
FROM estoque.gold.analise_evento_regional a
JOIN estoque.gold.dim_evento_regional e
  ON e.evento_codigo = a.evento_codigo AND e.cd_sigla = a.cd_sigla
WHERE e.alvo_tipo = 'cd'
GROUP BY a.evento_codigo, e.nome, a.cd_sigla, a.uf, a.categoria
ORDER BY a.cd_sigla, a.evento_codigo, a.categoria
