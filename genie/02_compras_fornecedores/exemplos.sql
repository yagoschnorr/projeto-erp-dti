SELECT
  d.fornecedor_id,
  d.nome AS fornecedor,
  d.cidade,
  d.uf,
  count(DISTINCT f.pedido_compra_id) AS pedidos_atrasados,
  count(*) AS linhas_atrasadas,
  sum(f.qtd_pendente) AS qtd_pendente_atrasada,
  sum(f.valor_pendente) AS valor_pendente_atrasado,
  max(f.dias_atraso) AS maior_atraso_dias
FROM estoque.gold.fato_compras_abertas f
JOIN estoque.gold.dim_fornecedor d ON d.fornecedor_id = f.fornecedor_id
WHERE f.esta_atrasada
GROUP BY d.fornecedor_id, d.nome, d.cidade, d.uf
ORDER BY pedidos_atrasados DESC, valor_pendente_atrasado DESC;


SELECT
  count(*) AS linhas_abertas,
  count(DISTINCT pedido_compra_id) AS pedidos_abertos,
  count(DISTINCT fornecedor_id) AS fornecedores_com_compra_aberta,
  sum(qtd_pendente) AS qtd_pendente,
  sum(valor_pendente) AS valor_pendente,
  sum(CASE WHEN esta_atrasada THEN 1 ELSE 0 END) AS linhas_atrasadas,
  count(DISTINCT CASE WHEN esta_atrasada THEN pedido_compra_id END) AS pedidos_atrasados,
  count(DISTINCT CASE WHEN esta_atrasada THEN fornecedor_id END) AS fornecedores_com_atraso,
  sum(CASE WHEN esta_atrasada THEN qtd_pendente ELSE 0 END) AS qtd_pendente_atrasada,
  sum(CASE WHEN esta_atrasada THEN valor_pendente ELSE 0 END) AS valor_pendente_atrasado
FROM estoque.gold.fato_compras_abertas;


SELECT
  d.fornecedor_id,
  d.nome AS fornecedor,
  d.cidade,
  d.uf,
  d.documento_mascarado,
  f.pedido_compra_id,
  p.codigo,
  p.produto,
  p.codigo_ambiguo,
  c.sigla AS cd_sigla,
  f.dia_previsto,
  f.dias_atraso,
  f.chegada_esperada,
  f.qtd_pendente,
  f.valor_pendente
FROM estoque.gold.fato_compras_abertas f
JOIN estoque.gold.dim_fornecedor d ON d.fornecedor_id = f.fornecedor_id
JOIN estoque.gold.dim_produto p ON p.produto_id = f.produto_id
JOIN estoque.gold.dim_cd c ON c.cd_id = f.cd_id
WHERE f.esta_atrasada
  AND lower(d.nome) LIKE concat('%', lower(:fornecedor), '%')
ORDER BY d.fornecedor_id, f.dias_atraso DESC, f.pedido_compra_id;


SELECT
  p.produto_id,
  p.codigo,
  p.produto,
  p.codigo_ambiguo,
  c.sigla AS cd_sigla,
  d.fornecedor_id,
  d.nome AS fornecedor,
  d.cidade,
  count(DISTINCT f.pedido_compra_id) AS pedidos_atrasados,
  sum(f.qtd_pendente) AS qtd_pendente_atrasada,
  sum(f.valor_pendente) AS valor_pendente_atrasado,
  max(f.dias_atraso) AS maior_atraso_dias,
  min(f.chegada_esperada) AS proxima_chegada_esperada
FROM estoque.gold.fato_compras_abertas f
JOIN estoque.gold.dim_produto p ON p.produto_id = f.produto_id
JOIN estoque.gold.dim_cd c ON c.cd_id = f.cd_id
JOIN estoque.gold.dim_fornecedor d ON d.fornecedor_id = f.fornecedor_id
WHERE f.esta_atrasada
  AND c.sigla = upper(:cd_sigla)
GROUP BY p.produto_id, p.codigo, p.produto, p.codigo_ambiguo, c.sigla, d.fornecedor_id, d.nome, d.cidade
ORDER BY maior_atraso_dias DESC, valor_pendente_atrasado DESC;


SELECT
  d.fornecedor_id,
  d.nome AS fornecedor,
  d.cidade,
  d.uf,
  k.pct_no_prazo,
  k.atraso_mediano_dias,
  k.atraso_medio_dias,
  k.pct_parcial,
  k.lead_time_p50_dias,
  k.prazo_prometido_medio_dias,
  k.lead_time_p50_menos_prometido_dias,
  k.lead_time_p90_menos_prometido_dias,
  k.linhas_recebidas
FROM estoque.gold.kpi_fornecedor k
JOIN estoque.gold.dim_fornecedor d ON d.fornecedor_id = k.fornecedor_id
WHERE NOT k.sem_historico
ORDER BY k.pct_no_prazo ASC, k.atraso_mediano_dias DESC;


SELECT
  faixa_aging,
  count(*) AS parcelas,
  sum(saldo_aberto) AS saldo_aberto
FROM estoque.gold.fato_contas_pagar
WHERE saldo_aberto > 0
GROUP BY faixa_aging
ORDER BY
  CASE faixa_aging
    WHEN 'a_vencer' THEN 1
    WHEN '1-30' THEN 2
    WHEN '31-60' THEN 3
    WHEN '61-90' THEN 4
    WHEN '90+' THEN 5
    WHEN 'sem_vencimento' THEN 6
  END;


SELECT
  d.fornecedor_id,
  d.nome AS fornecedor,
  d.cidade,
  d.uf,
  count(*) AS parcelas_vencidas,
  sum(c.saldo_aberto) AS saldo_vencido,
  max(c.dias_vencidos) AS maior_atraso_dias,
  min(c.data_vencimento) AS vencimento_mais_antigo
FROM estoque.gold.fato_contas_pagar c
JOIN estoque.gold.dim_fornecedor d ON d.fornecedor_id = c.fornecedor_id
WHERE c.situacao = 'vencida'
GROUP BY d.fornecedor_id, d.nome, d.cidade, d.uf
ORDER BY saldo_vencido DESC;
