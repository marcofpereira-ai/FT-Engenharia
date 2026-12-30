-- ============================================================
-- Validacao 01 - Contagens por camada
-- Leitura apenas. Execute no SQL Editor com o warehouse 5501c13ea10c94cd.
-- Valores de referencia em 30/12/2026 (4 extracoes): Bronze 72/72,
-- Silver 18/126, Gold 18/7/126/12.
-- ============================================================

USE CATALOG workspace;
USE SCHEMA pipeline_medallion;

SELECT 'bronze_localidades' AS tabela, COUNT(*) AS linhas
FROM workspace.pipeline_medallion.bronze_localidades
UNION ALL
SELECT 'bronze_clima_diario', COUNT(*)
FROM workspace.pipeline_medallion.bronze_clima_diario
UNION ALL
SELECT 'silver_localidades', COUNT(*)
FROM workspace.pipeline_medallion.silver_localidades
UNION ALL
SELECT 'silver_clima_diario', COUNT(*)
FROM workspace.pipeline_medallion.silver_clima_diario
UNION ALL
SELECT 'gold_dim_localidade', COUNT(*)
FROM workspace.pipeline_medallion.gold_dim_localidade
UNION ALL
SELECT 'gold_dim_tempo', COUNT(*)
FROM workspace.pipeline_medallion.gold_dim_tempo
UNION ALL
SELECT 'gold_fato_clima_diario', COUNT(*)
FROM workspace.pipeline_medallion.gold_fato_clima_diario
UNION ALL
SELECT 'gold_resumo_meteorologico', COUNT(*)
FROM workspace.pipeline_medallion.gold_resumo_meteorologico
UNION ALL
SELECT 'extra_parquet_staging_clima_diario', COUNT(*)
FROM workspace.pipeline_medallion.extra_parquet_staging_clima_diario;

-- Uma extracao por execucao da ingestao; a Bronze cresce com novas extracoes.
SELECT id_execucao, COUNT(*) AS linhas
FROM workspace.pipeline_medallion.bronze_clima_diario
GROUP BY id_execucao
ORDER BY id_execucao;
