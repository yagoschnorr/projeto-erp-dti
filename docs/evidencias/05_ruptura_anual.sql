SELECT
  evento_codigo,
  cd_sigla,
  uf,
  year(data_central) AS ano,
  sum(dias_ruptura_janela) * 100.0 / nullif(sum(dias_par_janela), 0) AS pct_ruptura_janela_ano,
  sum(dias_ruptura_base) * 100.0 / nullif(sum(dias_par_base), 0) AS pct_ruptura_base_ano,
  sum(dias_ruptura_depois) * 100.0 / nullif(sum(dias_par_depois), 0) AS pct_ruptura_depois_ano
FROM estoque.gold.analise_evento_regional
GROUP BY evento_codigo, cd_sigla, uf, year(data_central)
ORDER BY evento_codigo, cd_sigla, ano
