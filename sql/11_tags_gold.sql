-- Tags das tabelas gold criadas nas Etapas 11 a 13 (Integrante 4).
-- Convenção do projeto: toda tabela gold declara camada, dominio e contem_pii.
-- A série semanal e a foto histórica já nascem com as tags na definição da pipeline
-- (transformations/gold/historico.py); materialized views de pipeline não aceitam
-- ALTER ... SET TBLPROPERTIES, então não há nada a rodar para elas aqui.
-- As previsões são tabelas comuns, gravadas pelos notebooks 20 e 21, e recebem as tags aqui.
USE CATALOG estoque;

ALTER TABLE gold.previsao_demanda SET TBLPROPERTIES ('camada' = 'gold', 'dominio' = 'demanda', 'contem_pii' = 'nao');
ALTER TABLE gold.previsao_risco_ruptura SET TBLPROPERTIES ('camada' = 'gold', 'dominio' = 'risco', 'contem_pii' = 'nao');


