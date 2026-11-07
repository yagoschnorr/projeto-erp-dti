CREATE CATALOG IF NOT EXISTS estoque_teste COMMENT 'Catálogo descartável da prova de escalabilidade: mesma estrutura do estoque, recebe a entrega de 30/09 e uma entrega incremental simulada (notebooks/90_simular_entrega_incremental). Nada aqui alimenta o painel.';

CREATE SCHEMA IF NOT EXISTS estoque_teste.bronze COMMENT 'Dados brutos do ERP no catálogo de teste. Contém dados pessoais: acesso restrito ao grupo.';
CREATE SCHEMA IF NOT EXISTS estoque_teste.silver COMMENT 'Dados limpos, tipados e com dados pessoais mascarados, no catálogo de teste.';
CREATE SCHEMA IF NOT EXISTS estoque_teste.gold COMMENT 'Tabelas de consumo no catálogo de teste.';
CREATE SCHEMA IF NOT EXISTS estoque_teste.ops COMMENT 'Controle da pipeline no catálogo de teste: quarantine, checagens de qualidade e configuração de segurança.';

CREATE VOLUME IF NOT EXISTS estoque_teste.bronze.erp_raw COMMENT 'Entregas do ERP no catálogo de teste (zips recebidos e pastas extracao=AAAA-MM-DD).';
CREATE VOLUME IF NOT EXISTS estoque_teste.bronze.referencias COMMENT 'Dados públicos de referência no catálogo de teste, como a lista de municípios do IBGE.';

CREATE TABLE IF NOT EXISTS estoque_teste.ops.config_seguranca COMMENT 'Salt dos hashes de dados pessoais do catálogo de teste. Diferente do salt do estoque.' AS SELECT sha2(concat(uuid(), uuid()), 256) AS salt;

SHOW SCHEMAS IN estoque_teste;
