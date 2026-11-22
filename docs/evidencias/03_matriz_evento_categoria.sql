SELECT
  evento_codigo,
  cd_sigla,
  uf,
  categoria,
  categoria_id,
  avg(indice_14d) AS indice_medio,
  avg(qtd_media_dia_base) AS qtd_media_dia_base_media,
  max(status) AS status_mais_recente,
  count(*) AS ocorrencias
FROM estoque.gold.analise_evento_regional
GROUP BY evento_codigo, cd_sigla, uf, categoria, categoria_id
