WITH proximas AS (
  SELECT
    nome,
    evento_codigo,
    abrangencia,
    cd_sigla,
    data_central,
    datediff(data_central, data_referencia) AS dias_ate_evento,
    confianca_data,
    row_number() OVER (PARTITION BY evento_codigo, cd_sigla ORDER BY data_central) AS ordem
  FROM estoque.gold.dim_evento_regional
  WHERE uf = 'PA'
    AND data_central > data_referencia
)
SELECT
  nome,
  evento_codigo,
  abrangencia,
  cd_sigla,
  data_central,
  dias_ate_evento,
  confianca_data
FROM proximas
WHERE ordem = 1
ORDER BY data_central, nome;


SELECT
  categoria,
  efeito_confirmado,
  evento_ativo,
  indice_14d_medio,
  max(CASE WHEN semana_relativa = -3 THEN fator END) AS fator_semana_menos_3,
  max(CASE WHEN semana_relativa = -2 THEN fator END) AS fator_semana_menos_2,
  max(CASE WHEN semana_relativa = -1 THEN fator END) AS fator_semana_menos_1,
  max(CASE WHEN semana_relativa = 0 THEN fator END) AS fator_semana_0,
  max(CASE WHEN semana_relativa = 1 THEN fator END) AS fator_semana_mais_1,
  max(fator) AS fator_pico
FROM estoque.gold.fator_sazonal
WHERE uf = 'PA'
  AND evento_codigo = 'cirio'
GROUP BY categoria, efeito_confirmado, evento_ativo, indice_14d_medio
ORDER BY fator_pico DESC;


SELECT
  cd_sigla,
  count(DISTINCT year(data_central)) AS anos_avaliados,
  sum(dias_ruptura_base) * 100.0 / nullif(sum(dias_par_base), 0) AS pct_ruptura_base,
  sum(dias_ruptura_janela) * 100.0 / nullif(sum(dias_par_janela), 0) AS pct_ruptura_janela,
  sum(dias_ruptura_janela) AS dias_ruptura_janela,
  sum(dias_par_janela) AS dias_par_janela
FROM estoque.gold.analise_evento_regional
WHERE evento_codigo = 'semana_santa'
  AND uf = 'PA'
GROUP BY cd_sigla
ORDER BY pct_ruptura_janela DESC;


SELECT
  cd_sigla,
  categoria,
  status,
  count(*) AS ocorrencias,
  avg(indice_14d) AS indice_14d_medio,
  min(indice_14d) AS indice_14d_minimo,
  avg(indice_vs_outros_cds) AS indice_vs_outros_cds_medio
FROM estoque.gold.analise_evento_regional
WHERE evento_codigo = 'cirio'
  AND uf = 'PA'
GROUP BY cd_sigla, categoria, status
ORDER BY
  CASE status WHEN 'efeito_confirmado' THEN 1 WHEN 'sem_efeito' THEN 2 WHEN 'historico_insuficiente' THEN 3 END,
  cd_sigla,
  indice_14d_medio DESC;


SELECT
  cd_sigla,
  categoria,
  semana_relativa,
  fator,
  qtd_media_dia,
  ocorrencias
FROM estoque.gold.perfil_evento_regional
WHERE evento_codigo = 'cirio'
  AND lower(categoria) LIKE '%tempero%'
ORDER BY cd_sigla, semana_relativa;


WITH categorias AS (
  SELECT DISTINCT categoria_id, categoria
  FROM estoque.gold.fator_sazonal
)
SELECT
  c.sigla AS cd_sigla,
  cat.categoria,
  p.semana_inicio,
  p.qtd_prevista,
  p.qtd_prevista_inferior,
  p.qtd_prevista_superior,
  p.metodo,
  p.origem_treino
FROM estoque.gold.previsao_demanda p
JOIN estoque.gold.dim_cd c ON c.cd_id = p.cd_id
LEFT JOIN categorias cat ON cat.categoria_id = p.categoria_id
ORDER BY c.sigla, cat.categoria, p.semana_inicio;
