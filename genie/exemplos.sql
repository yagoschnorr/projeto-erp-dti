SELECT
  codigo,
  produto,
  categoria,
  cd_sigla,
  classe_risco,
  estoque_disponivel,
  dias_ate_ruptura,
  data_prevista_ruptura,
  motivo_risco
FROM estoque.gold.risco_ruptura
WHERE classe_risco <> 'SEM GIRO'
  AND (
    (estoque_disponivel <= 0 AND demanda_28d > 0)
    OR data_prevista_ruptura <= (
      SELECT date_add(date_sub(data_referencia, pmod(dayofweek(data_referencia) + 5, 7)), 6)
      FROM estoque.silver.parametros_execucao
    )
  )
ORDER BY classe_risco, dias_ate_ruptura ASC NULLS LAST;


SELECT
  f.fornecedor_id,
  d.nome AS fornecedor,
  count(DISTINCT f.pedido_compra_id) AS pedidos_atrasados,
  sum(f.qtd_pendente) AS qtd_pendente_atrasada,
  sum(f.valor_pendente) AS valor_pendente_atrasado
FROM estoque.gold.fato_compras_abertas f
JOIN estoque.gold.dim_fornecedor d ON d.fornecedor_id = f.fornecedor_id
WHERE f.esta_atrasada
GROUP BY f.fornecedor_id, d.nome
ORDER BY pedidos_atrasados DESC;


SELECT
  codigo,
  produto,
  cd_sigla,
  classe_risco,
  motivo_risco
FROM estoque.gold.risco_ruptura
WHERE codigo = 'MER00033'
  AND NOT codigo_ambiguo;


SELECT
  codigo,
  produto,
  cd_sigla,
  classe_risco,
  motivo_risco
FROM estoque.gold.risco_ruptura
WHERE produto_id = 374;


SELECT
  e.evento_codigo,
  e.nome,
  e.data_central,
  e.confianca_data,
  a.categoria,
  a.indice_14d,
  a.status
FROM estoque.gold.dim_evento_regional e
JOIN estoque.gold.analise_evento_regional a
  ON a.evento_codigo = e.evento_codigo
CROSS JOIN estoque.silver.parametros_execucao ref
WHERE e.evento_codigo = 'cirio'
  AND a.cd_sigla = 'BEL'
  AND e.data_central > ref.data_referencia
ORDER BY a.indice_14d DESC;


SELECT
  cd_sigla,
  uf,
  year(data_central) AS ano,
  sum(dias_ruptura_janela) * 100.0 / nullif(sum(dias_par_janela), 0) AS pct_ruptura_janela
FROM estoque.gold.analise_evento_regional
WHERE evento_codigo = 'semana_santa'
GROUP BY cd_sigla, uf, year(data_central)
ORDER BY pct_ruptura_janela DESC;


SELECT
  d.segmento,
  d.cidade,
  d.uf,
  count(DISTINCT CASE WHEN f.linhas_com_falta > 0 THEN f.cliente_id END) AS clientes_afetados,
  sum(f.qtd_nao_atendida) AS qtd_nao_atendida
FROM estoque.gold.fato_atendimento_cliente f
JOIN estoque.gold.dim_cliente d ON d.cliente_id = f.cliente_id
WHERE f.mes_completo
  AND f.mes = (SELECT max(mes) FROM estoque.gold.fato_atendimento_cliente WHERE mes_completo)
GROUP BY d.segmento, d.cidade, d.uf
ORDER BY clientes_afetados DESC;


SELECT
  d.codigo,
  d.produto,
  d.cd_sigla,
  d.classe_risco,
  r.probabilidade_ruptura_28d,
  r.faixa_probabilidade,
  r.principais_fatores
FROM estoque.gold.previsao_risco_ruptura r
JOIN estoque.gold.risco_ruptura d
  ON d.produto_id = r.produto_id AND d.cd_id = r.cd_id
WHERE r.faixa_probabilidade = 'alta'
  AND d.classe_risco <> 'SEM GIRO'
ORDER BY r.probabilidade_ruptura_28d DESC;


SELECT
  categoria_id,
  cd_id,
  semana_inicio,
  qtd_prevista,
  qtd_prevista_inferior,
  qtd_prevista_superior
FROM estoque.gold.previsao_demanda
ORDER BY categoria_id, cd_id, semana_inicio;

