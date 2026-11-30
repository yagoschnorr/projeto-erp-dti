CREATE CATALOG IF NOT EXISTS estoque COMMENT 'Dados de um ERP de distribuição atacadista com 4 centros de distribuição: cadastros de produtos e parceiros, movimentações e saldos de estoque, pedidos de compra e de venda e contas a pagar. Organizado em camadas bronze (bruto), silver (limpo) e gold (consumo).';

CREATE SCHEMA IF NOT EXISTS estoque.bronze COMMENT 'Dados brutos do ERP, exatamente como extraídos. Contém dados pessoais: acesso restrito ao grupo.';
CREATE SCHEMA IF NOT EXISTS estoque.silver COMMENT 'Dados limpos, tipados e com dados pessoais mascarados.';
CREATE SCHEMA IF NOT EXISTS estoque.gold COMMENT 'Tabelas de consumo para o painel e o Genie: dimensões, fatos e o mart de risco de ruptura.';

CREATE VOLUME IF NOT EXISTS estoque.bronze.erp_raw COMMENT 'Arquivos da extração do ERP (zips e parquets descompactados).';

CREATE SCHEMA IF NOT EXISTS estoque.ops COMMENT 'Controle da pipeline: registros barrados pela limpeza (quarantine), checagens de qualidade e configuração de segurança.';

CREATE SCHEMA IF NOT EXISTS estoque.models COMMENT 'Modelos de ML registrados no Unity Catalog (previsão de demanda).';

CREATE VOLUME IF NOT EXISTS estoque.bronze.referencias COMMENT 'Dados públicos de referência que não vêm do ERP, como a lista de municípios do IBGE. Uma pasta por versão.';

CREATE TABLE IF NOT EXISTS estoque.ops.config_seguranca COMMENT 'Salt usado nos hashes de dados pessoais. Acesso restrito ao dono do catálogo.' AS SELECT sha2(concat(uuid(), uuid()), 256) AS salt;

SHOW SCHEMAS IN estoque;