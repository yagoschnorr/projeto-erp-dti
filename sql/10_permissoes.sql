GRANT ALL PRIVILEGES ON CATALOG estoque TO `equipe_projeto_erp_dti`;
GRANT ALL PRIVILEGES ON CATALOG estoque_teste TO `equipe_projeto_erp_dti`;

GRANT USE CATALOG ON CATALOG estoque TO `consumidores_projeto_erp_dti`;
GRANT USE SCHEMA, SELECT ON SCHEMA estoque.gold TO `consumidores_projeto_erp_dti`;

SHOW GRANTS ON CATALOG estoque;
SHOW GRANTS ON SCHEMA estoque.gold;
