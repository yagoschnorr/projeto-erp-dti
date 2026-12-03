WITH ultimo_mes AS (
  SELECT max(mes) AS mes
  FROM estoque.gold.fato_atendimento_cliente
  WHERE mes_completo
)
SELECT
  d.cliente_id,
  CASE
    WHEN d.tipo_pessoa = 'PF' AND NOT d.nome_exibicao RLIKE '^(Cliente PF|Pessoa|Contato|Usuário) [0-9]+$'
      THEN concat('Cliente ', d.cliente_id, ' (cadastro a revisar)')
    ELSE d.nome_exibicao
  END AS nome_exibicao,
  d.segmento,
  d.cidade,
  d.uf,
  c.sigla AS cd_sigla,
  f.mes,
  sum(f.qtd_pedida) AS qtd_pedida,
  sum(f.qtd_nao_atendida) AS qtd_nao_atendida,
  sum(f.qtd_nao_atendida) * 100.0 / nullif(sum(f.qtd_pedida), 0) AS pct_nao_atendido,
  sum(f.linhas_com_falta) AS linhas_com_falta
FROM estoque.gold.fato_atendimento_cliente f
JOIN ultimo_mes u ON f.mes = u.mes
JOIN estoque.gold.dim_cliente d ON d.cliente_id = f.cliente_id
JOIN estoque.gold.dim_cd c ON c.cd_id = f.cd_id
WHERE f.mes_completo
  AND c.uf = 'PA'
GROUP BY d.cliente_id, d.tipo_pessoa, d.nome_exibicao, d.segmento, d.cidade, d.uf, c.sigla, f.mes
HAVING sum(f.linhas_com_falta) > 0
ORDER BY qtd_nao_atendida DESC, pct_nao_atendido DESC;


SELECT
  f.mes,
  count(DISTINCT f.cliente_id) AS clientes_com_pedido,
  count(DISTINCT CASE WHEN f.linhas_com_falta > 0 THEN f.cliente_id END) AS clientes_afetados,
  count(DISTINCT CASE WHEN f.linhas_com_falta > 0 THEN f.cliente_id END) * 100.0
    / nullif(count(DISTINCT f.cliente_id), 0) AS pct_clientes_afetados,
  sum(f.qtd_nao_atendida) AS qtd_nao_atendida,
  sum(f.qtd_nao_atendida) * 100.0 / nullif(sum(f.qtd_pedida), 0) AS pct_nao_atendido
FROM estoque.gold.fato_atendimento_cliente f
JOIN estoque.gold.dim_cd c ON c.cd_id = f.cd_id
WHERE f.mes_completo
  AND c.uf = 'PA'
GROUP BY f.mes
ORDER BY f.mes DESC;


WITH ultimo_mes AS (
  SELECT max(mes) AS mes
  FROM estoque.gold.fato_atendimento_cliente
  WHERE mes_completo
)
SELECT
  d.segmento,
  count(DISTINCT f.cliente_id) AS clientes_com_pedido,
  count(DISTINCT CASE WHEN f.linhas_com_falta > 0 THEN f.cliente_id END) AS clientes_afetados,
  sum(f.qtd_pedida) AS qtd_pedida,
  sum(f.qtd_nao_atendida) AS qtd_nao_atendida,
  sum(f.qtd_nao_atendida) * 100.0 / nullif(sum(f.qtd_pedida), 0) AS pct_nao_atendido
FROM estoque.gold.fato_atendimento_cliente f
JOIN ultimo_mes u ON f.mes = u.mes
JOIN estoque.gold.dim_cliente d ON d.cliente_id = f.cliente_id
JOIN estoque.gold.dim_cd c ON c.cd_id = f.cd_id
WHERE f.mes_completo
  AND c.uf = 'PA'
GROUP BY d.segmento
ORDER BY clientes_afetados DESC, qtd_nao_atendida DESC;


WITH ultimo_mes AS (
  SELECT max(mes) AS mes
  FROM estoque.gold.fato_atendimento_cliente
  WHERE mes_completo
)
SELECT
  c.sigla AS cd_sigla,
  count(DISTINCT f.cliente_id) AS clientes_com_pedido,
  count(DISTINCT CASE WHEN f.linhas_com_falta > 0 THEN f.cliente_id END) AS clientes_afetados,
  count(DISTINCT CASE WHEN f.linhas_com_falta > 0 THEN f.cliente_id END) * 100.0
    / nullif(count(DISTINCT f.cliente_id), 0) AS pct_clientes_afetados,
  sum(f.qtd_nao_atendida) AS qtd_nao_atendida,
  sum(f.qtd_nao_atendida) * 100.0 / nullif(sum(f.qtd_pedida), 0) AS pct_nao_atendido
FROM estoque.gold.fato_atendimento_cliente f
JOIN ultimo_mes u ON f.mes = u.mes
JOIN estoque.gold.dim_cd c ON c.cd_id = f.cd_id
WHERE f.mes_completo
  AND c.uf = 'PA'
GROUP BY c.sigla
ORDER BY pct_clientes_afetados DESC;


WITH ultimo_mes AS (
  SELECT max(mes) AS mes
  FROM estoque.gold.fato_atendimento_cliente
  WHERE mes_completo
),
categorias AS (
  SELECT DISTINCT categoria_id, categoria
  FROM estoque.gold.dim_produto
)
SELECT
  cat.categoria,
  count(DISTINCT CASE WHEN f.linhas_com_falta > 0 THEN f.cliente_id END) AS clientes_afetados,
  sum(f.linhas_com_falta) AS linhas_com_falta,
  sum(f.qtd_nao_atendida) AS qtd_nao_atendida,
  sum(f.qtd_nao_atendida) * 100.0 / nullif(sum(f.qtd_pedida), 0) AS pct_nao_atendido
FROM estoque.gold.fato_atendimento_cliente f
JOIN ultimo_mes u ON f.mes = u.mes
JOIN estoque.gold.dim_cd c ON c.cd_id = f.cd_id
LEFT JOIN categorias cat ON cat.categoria_id = f.categoria_id
WHERE f.mes_completo
  AND c.uf = 'PA'
GROUP BY cat.categoria
ORDER BY qtd_nao_atendida DESC;


WITH categorias AS (
  SELECT DISTINCT categoria_id, categoria
  FROM estoque.gold.dim_produto
)
SELECT
  d.cliente_id,
  d.nome_exibicao,
  d.segmento,
  d.cidade,
  c.sigla AS cd_sigla,
  f.mes,
  cat.categoria,
  f.qtd_pedida,
  f.qtd_entregue,
  f.qtd_nao_atendida,
  f.linhas_com_falta
FROM estoque.gold.fato_atendimento_cliente f
JOIN estoque.gold.dim_cliente d ON d.cliente_id = f.cliente_id
JOIN estoque.gold.dim_cd c ON c.cd_id = f.cd_id
LEFT JOIN categorias cat ON cat.categoria_id = f.categoria_id
WHERE f.mes_completo
  AND f.linhas_com_falta > 0
  AND lower(d.nome_exibicao) LIKE concat('%', lower(:cliente), '%')
  AND NOT (d.tipo_pessoa = 'PF' AND NOT d.nome_exibicao RLIKE '^(Cliente PF|Pessoa|Contato|Usuário) [0-9]+$')
ORDER BY d.cliente_id, f.mes DESC, f.qtd_nao_atendida DESC;
