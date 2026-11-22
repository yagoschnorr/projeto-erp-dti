SELECT
  evento_codigo,
  nome,
  tipo,
  abrangencia,
  uf,
  cd_sigla,
  data_central,
  inicio_janela,
  fim_janela,
  confianca_data,
  CASE WHEN confianca_data = 'a_confirmar' THEN 'data a confirmar' ELSE NULL END AS aviso_data
FROM estoque.gold.dim_evento_regional
ORDER BY data_central
