USE CATALOG estoque;

SELECT current_catalog() AS catalogo;

CREATE OR REPLACE TEMPORARY VIEW acerto_regra_risco AS
SELECT year(data_foto) AS ano,
       count(*) AS observacoes,
       count_if(rompe_28d) AS rupturas,
       avg(CAST(rompe_28d AS double)) AS taxa_ruptura,
       count_if(classe_risco IN ('CRÍTICO', 'ALTO', 'MÉDIO')) AS alertas,
       count_if(classe_risco IN ('CRÍTICO', 'ALTO', 'MÉDIO') AND rompe_28d) AS acertos,
       count_if(classe_risco IN ('CRÍTICO', 'ALTO', 'MÉDIO') AND rompe_28d)
         / nullif(count_if(classe_risco IN ('CRÍTICO', 'ALTO', 'MÉDIO')), 0) AS precisao,
       count_if(classe_risco IN ('CRÍTICO', 'ALTO', 'MÉDIO') AND rompe_28d)
         / nullif(count_if(rompe_28d), 0) AS recall,
       count_if(classe_risco IN ('CRÍTICO', 'ALTO', 'MÉDIO')) / count(*) AS pct_alertas
FROM gold.risco_ruptura_historico
WHERE janela_completa
GROUP BY year(data_foto);

SELECT * FROM acerto_regra_risco ORDER BY ano;

SELECT round(avg(precisao), 4) AS precisao_media,
       round(avg(recall), 4) AS recall_media,
       round(avg(pct_alertas), 4) AS pct_alertas_medio,
       count(*) AS anos
FROM acerto_regra_risco;
