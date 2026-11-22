SELECT
  evento_codigo,
  cd_sigla,
  uf,
  categoria,
  categoria_id,
  semana_relativa,
  avg(qtd_media_dia) AS qtd_media_dia,
  avg(fator) AS fator,
  sum(ocorrencias) AS ocorrencias
FROM estoque.gold.perfil_evento_regional
GROUP BY evento_codigo, cd_sigla, uf, categoria, categoria_id, semana_relativa
ORDER BY evento_codigo, cd_sigla, categoria, semana_relativa
