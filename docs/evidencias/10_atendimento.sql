SELECT
  f.cd_id,
  d.segmento,
  d.regiao,
  count(DISTINCT CASE WHEN f.linhas_com_falta > 0 THEN f.cliente_id END) AS clientes_afetados,
  count(DISTINCT f.cliente_id) AS clientes_atendidos,
  sum(f.qtd_nao_atendida) AS qtd_nao_atendida,
  sum(f.pedidos) AS pedidos,
  max(f.mes) AS ultimo_mes
FROM estoque.gold.fato_atendimento_cliente f
JOIN estoque.gold.dim_cliente d ON d.cliente_id = f.cliente_id
WHERE f.mes_completo
GROUP BY f.cd_id, d.segmento, d.regiao
