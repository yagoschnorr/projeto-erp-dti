CONTRATOS = {
    "res_partner": (
        "id INT, "
        "name STRING, "
        "complete_name STRING, "
        "type STRING, "
        "parent_id INT, "
        "is_company BOOLEAN, "
        "vat STRING, "
        "email STRING, "
        "phone STRING, "
        "street STRING, "
        "street2 STRING, "
        "city STRING, "
        "state_id INT, "
        "zip STRING, "
        "country_id INT, "
        "function STRING, "
        "ref STRING, "
        "lang STRING, "
        "customer_rank INT, "
        "supplier_rank INT, "
        "user_id INT, "
        "x_studio_segmento STRING, "
        "active BOOLEAN, "
        "create_date TIMESTAMP_NTZ, "
        "write_date TIMESTAMP_NTZ"
    ),
    "res_users": (
        "id INT, "
        "login STRING, "
        "partner_id INT, "
        "active BOOLEAN, "
        "share BOOLEAN, "
        "create_date TIMESTAMP_NTZ"
    ),
    "res_country_state": (
        "id INT, "
        "country_id INT, "
        "name STRING, "
        "code STRING"
    ),
    "product_category": (
        "id INT, "
        "name STRING, "
        "complete_name STRING, "
        "parent_id INT, "
        "parent_path STRING"
    ),
    "product_template": (
        "id INT, "
        "name STRING, "
        "categ_id INT, "
        "type STRING, "
        "is_storable BOOLEAN, "
        "list_price DOUBLE, "
        "uom_id INT, "
        "sale_ok BOOLEAN, "
        "purchase_ok BOOLEAN, "
        "active BOOLEAN, "
        "x_studio_marca STRING, "
        "x_studio_validade_dias INT, "
        "create_date TIMESTAMP_NTZ, "
        "write_date TIMESTAMP_NTZ"
    ),
    "product_product": (
        "id INT, "
        "product_tmpl_id INT, "
        "default_code STRING, "
        "barcode STRING, "
        "standard_price STRING, "
        "active BOOLEAN, "
        "create_date TIMESTAMP_NTZ, "
        "write_date TIMESTAMP_NTZ"
    ),
    "product_supplierinfo": (
        "id INT, "
        "partner_id INT, "
        "product_tmpl_id INT, "
        "product_id INT, "
        "product_code STRING, "
        "price DOUBLE, "
        "min_qty DOUBLE, "
        "delay INT, "
        "sequence INT, "
        "date_start DATE, "
        "date_end DATE, "
        "create_date TIMESTAMP_NTZ, "
        "write_date TIMESTAMP_NTZ"
    ),
    "uom_uom": (
        "id INT, "
        "name STRING, "
        "rounding DOUBLE, "
        "relative_factor DOUBLE, "
        "active BOOLEAN"
    ),
    "purchase_order": (
        "id INT, "
        "name STRING, "
        "partner_id INT, "
        "partner_ref STRING, "
        "state STRING, "
        "date_order TIMESTAMP_NTZ, "
        "date_approve TIMESTAMP_NTZ, "
        "date_planned TIMESTAMP_NTZ, "
        "user_id INT, "
        "picking_type_id INT, "
        "payment_term_id INT, "
        "origin STRING, "
        "notes STRING, "
        "amount_untaxed DOUBLE, "
        "amount_tax DOUBLE, "
        "amount_total DOUBLE, "
        "receipt_status STRING, "
        "invoice_status STRING, "
        "create_date TIMESTAMP_NTZ, "
        "write_date TIMESTAMP_NTZ"
    ),
    "purchase_order_line": (
        "id INT, "
        "order_id INT, "
        "sequence INT, "
        "product_id INT, "
        "name STRING, "
        "product_qty DOUBLE, "
        "product_uom INT, "
        "qty_received DOUBLE, "
        "qty_invoiced DOUBLE, "
        "price_unit DOUBLE, "
        "price_subtotal DOUBLE, "
        "price_tax DOUBLE, "
        "price_total DOUBLE, "
        "date_planned TIMESTAMP_NTZ, "
        "orderpoint_id INT, "
        "state STRING, "
        "display_type STRING, "
        "create_date TIMESTAMP_NTZ, "
        "write_date TIMESTAMP_NTZ"
    ),
    "stock_warehouse": (
        "id INT, "
        "name STRING, "
        "code STRING, "
        "lot_stock_id INT, "
        "view_location_id INT, "
        "partner_id INT, "
        "reception_steps STRING, "
        "delivery_steps STRING, "
        "active BOOLEAN"
    ),
    "stock_location": (
        "id INT, "
        "name STRING, "
        "complete_name STRING, "
        "usage STRING, "
        "location_id INT, "
        "warehouse_id INT, "
        "active BOOLEAN"
    ),
    "stock_picking_type": (
        "id INT, "
        "name STRING, "
        "code STRING, "
        "sequence_code STRING, "
        "warehouse_id INT, "
        "default_location_src_id INT, "
        "default_location_dest_id INT, "
        "active BOOLEAN"
    ),
    "stock_warehouse_orderpoint": (
        "id INT, "
        "name STRING, "
        "product_id INT, "
        "warehouse_id INT, "
        "location_id INT, "
        "product_min_qty DOUBLE, "
        "product_max_qty DOUBLE, "
        "qty_multiple DOUBLE, "
        "trigger STRING, "
        "active BOOLEAN, "
        "create_date TIMESTAMP_NTZ, "
        "write_date TIMESTAMP_NTZ"
    ),
    "stock_quant": (
        "id INT, "
        "product_id INT, "
        "location_id INT, "
        "quantity DOUBLE, "
        "reserved_quantity DOUBLE, "
        "in_date TIMESTAMP_NTZ, "
        "inventory_date DATE, "
        "write_date TIMESTAMP_NTZ"
    ),
    "stock_move": (
        "id INT, "
        "name STRING, "
        "reference STRING, "
        "origin STRING, "
        "product_id INT, "
        "product_uom_qty DOUBLE, "
        "quantity DOUBLE, "
        "product_uom INT, "
        "location_id INT, "
        "location_dest_id INT, "
        "picking_type_id INT, "
        "state STRING, "
        "date TIMESTAMP_NTZ, "
        "date_deadline TIMESTAMP_NTZ, "
        "purchase_line_id INT, "
        "sale_line_id INT, "
        "warehouse_id INT, "
        "price_unit DOUBLE, "
        "is_inventory BOOLEAN, "
        "create_date TIMESTAMP_NTZ, "
        "write_date TIMESTAMP_NTZ"
    ),
    "sale_order": (
        "id INT, "
        "name STRING, "
        "partner_id INT, "
        "state STRING, "
        "date_order TIMESTAMP_NTZ, "
        "user_id INT, "
        "warehouse_id INT, "
        "amount_untaxed DOUBLE, "
        "amount_tax DOUBLE, "
        "amount_total DOUBLE, "
        "invoice_status STRING, "
        "delivery_status STRING, "
        "commitment_date TIMESTAMP_NTZ, "
        "client_order_ref STRING, "
        "x_studio_canal_venda STRING, "
        "create_date TIMESTAMP_NTZ, "
        "write_date TIMESTAMP_NTZ"
    ),
    "sale_order_line": (
        "id INT, "
        "order_id INT, "
        "sequence INT, "
        "product_id INT, "
        "name STRING, "
        "display_type STRING, "
        "product_uom_qty DOUBLE, "
        "qty_delivered DOUBLE, "
        "qty_invoiced DOUBLE, "
        "product_uom INT, "
        "price_unit DOUBLE, "
        "discount DOUBLE, "
        "price_subtotal DOUBLE, "
        "price_tax DOUBLE, "
        "price_total DOUBLE, "
        "state STRING, "
        "create_date TIMESTAMP_NTZ, "
        "write_date TIMESTAMP_NTZ"
    ),
    "account_move": (
        "id INT, "
        "name STRING, "
        "move_type STRING, "
        "state STRING, "
        "partner_id INT, "
        "ref STRING, "
        "date DATE, "
        "invoice_date DATE, "
        "invoice_date_due DATE, "
        "invoice_origin STRING, "
        "invoice_payment_term_id INT, "
        "amount_untaxed DOUBLE, "
        "amount_tax DOUBLE, "
        "amount_total DOUBLE, "
        "amount_residual DOUBLE, "
        "payment_state STRING, "
        "create_date TIMESTAMP_NTZ, "
        "write_date TIMESTAMP_NTZ"
    ),
    "account_move_line": (
        "id INT, "
        "move_id INT, "
        "move_name STRING, "
        "partner_id INT, "
        "account_type STRING, "
        "name STRING, "
        "date DATE, "
        "date_maturity DATE, "
        "debit DOUBLE, "
        "credit DOUBLE, "
        "balance DOUBLE, "
        "amount_residual DOUBLE, "
        "reconciled BOOLEAN, "
        "matching_number STRING, "
        "parent_state STRING, "
        "create_date TIMESTAMP_NTZ"
    ),
    "account_payment_term": (
        "id INT, "
        "name STRING, "
        "active BOOLEAN, "
        "note STRING"
    ),
}

LINHAS_EXTRACAO_2026_09_30 = {
    "res_partner": 9767,
    "res_users": 29,
    "res_country_state": 27,
    "product_category": 18,
    "product_template": 669,
    "product_product": 678,
    "product_supplierinfo": 819,
    "uom_uom": 6,
    "purchase_order": 54246,
    "purchase_order_line": 145997,
    "stock_warehouse": 4,
    "stock_location": 15,
    "stock_picking_type": 12,
    "stock_warehouse_orderpoint": 2011,
    "stock_quant": 1919,
    "stock_move": 1718091,
    "sale_order": 248073,
    "sale_order_line": 1565341,
    "account_move": 227422,
    "account_move_line": 267769,
    "account_payment_term": 9,
}