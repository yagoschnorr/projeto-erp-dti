CREATE OR REPLACE TEMPORARY VIEW aceite_bronze AS
WITH esperado(tabela, linhas_esperadas) AS (VALUES
  ('res_partner', 9767),
  ('res_users', 29),
  ('res_country_state', 27),
  ('product_category', 18),
  ('product_template', 669),
  ('product_product', 678),
  ('product_supplierinfo', 819),
  ('uom_uom', 6),
  ('purchase_order', 54246),
  ('purchase_order_line', 145997),
  ('stock_warehouse', 4),
  ('stock_location', 15),
  ('stock_picking_type', 12),
  ('stock_warehouse_orderpoint', 2011),
  ('stock_quant', 1919),
  ('stock_move', 1718091),
  ('sale_order', 248073),
  ('sale_order_line', 1565341),
  ('account_move', 227422),
  ('account_move_line', 267769),
  ('account_payment_term', 9)
),
obtido AS (
  SELECT 'res_partner' AS tabela, count(*) AS linhas_obtidas FROM estoque.bronze.res_partner WHERE _extracao = '2026-09-30'
  UNION ALL
  SELECT 'res_users' AS tabela, count(*) AS linhas_obtidas FROM estoque.bronze.res_users WHERE _extracao = '2026-09-30'
  UNION ALL
  SELECT 'res_country_state' AS tabela, count(*) AS linhas_obtidas FROM estoque.bronze.res_country_state WHERE _extracao = '2026-09-30'
  UNION ALL
  SELECT 'product_category' AS tabela, count(*) AS linhas_obtidas FROM estoque.bronze.product_category WHERE _extracao = '2026-09-30'
  UNION ALL
  SELECT 'product_template' AS tabela, count(*) AS linhas_obtidas FROM estoque.bronze.product_template WHERE _extracao = '2026-09-30'
  UNION ALL
  SELECT 'product_product' AS tabela, count(*) AS linhas_obtidas FROM estoque.bronze.product_product WHERE _extracao = '2026-09-30'
  UNION ALL
  SELECT 'product_supplierinfo' AS tabela, count(*) AS linhas_obtidas FROM estoque.bronze.product_supplierinfo WHERE _extracao = '2026-09-30'
  UNION ALL
  SELECT 'uom_uom' AS tabela, count(*) AS linhas_obtidas FROM estoque.bronze.uom_uom WHERE _extracao = '2026-09-30'
  UNION ALL
  SELECT 'purchase_order' AS tabela, count(*) AS linhas_obtidas FROM estoque.bronze.purchase_order WHERE _extracao = '2026-09-30'
  UNION ALL
  SELECT 'purchase_order_line' AS tabela, count(*) AS linhas_obtidas FROM estoque.bronze.purchase_order_line WHERE _extracao = '2026-09-30'
  UNION ALL
  SELECT 'stock_warehouse' AS tabela, count(*) AS linhas_obtidas FROM estoque.bronze.stock_warehouse WHERE _extracao = '2026-09-30'
  UNION ALL
  SELECT 'stock_location' AS tabela, count(*) AS linhas_obtidas FROM estoque.bronze.stock_location WHERE _extracao = '2026-09-30'
  UNION ALL
  SELECT 'stock_picking_type' AS tabela, count(*) AS linhas_obtidas FROM estoque.bronze.stock_picking_type WHERE _extracao = '2026-09-30'
  UNION ALL
  SELECT 'stock_warehouse_orderpoint' AS tabela, count(*) AS linhas_obtidas FROM estoque.bronze.stock_warehouse_orderpoint WHERE _extracao = '2026-09-30'
  UNION ALL
  SELECT 'stock_quant' AS tabela, count(*) AS linhas_obtidas FROM estoque.bronze.stock_quant WHERE _extracao = '2026-09-30'
  UNION ALL
  SELECT 'stock_move' AS tabela, count(*) AS linhas_obtidas FROM estoque.bronze.stock_move WHERE _extracao = '2026-09-30'
  UNION ALL
  SELECT 'sale_order' AS tabela, count(*) AS linhas_obtidas FROM estoque.bronze.sale_order WHERE _extracao = '2026-09-30'
  UNION ALL
  SELECT 'sale_order_line' AS tabela, count(*) AS linhas_obtidas FROM estoque.bronze.sale_order_line WHERE _extracao = '2026-09-30'
  UNION ALL
  SELECT 'account_move' AS tabela, count(*) AS linhas_obtidas FROM estoque.bronze.account_move WHERE _extracao = '2026-09-30'
  UNION ALL
  SELECT 'account_move_line' AS tabela, count(*) AS linhas_obtidas FROM estoque.bronze.account_move_line WHERE _extracao = '2026-09-30'
  UNION ALL
  SELECT 'account_payment_term' AS tabela, count(*) AS linhas_obtidas FROM estoque.bronze.account_payment_term WHERE _extracao = '2026-09-30'
)
SELECT e.tabela,
       e.linhas_esperadas,
       coalesce(o.linhas_obtidas, 0) AS linhas_obtidas,
       coalesce(o.linhas_obtidas, 0) - e.linhas_esperadas AS diferenca,
       CASE WHEN coalesce(o.linhas_obtidas, 0) = e.linhas_esperadas THEN 'ok' ELSE 'DIVERGENTE' END AS status
FROM esperado e LEFT JOIN obtido o USING (tabela);

SELECT * FROM aceite_bronze ORDER BY status = 'ok', tabela;

SELECT assert_true(
  count_if(status <> 'ok') = 0,
  concat('Bronze divergente em: ', array_join(collect_list(CASE WHEN status <> 'ok' THEN tabela END), ', '))
) AS bronze_ok
FROM aceite_bronze;