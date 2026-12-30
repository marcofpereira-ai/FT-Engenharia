-- ============================================================
-- Validacao 06 - Extra opcional: Parquet staging/exportacao
-- Leitura apenas. Este extra nao faz parte do DAG oficial.
-- ============================================================

-- Parquet tabular da Bronze (particionado por ano/mes)
SELECT COUNT(*) AS linhas_staging_parquet
FROM parquet.`/Volumes/workspace/pipeline_medallion/landing_raw_volume/parquet_staging/clima_diario/`;

-- Tabela Delta opcional criada a partir do Parquet
SELECT COUNT(*) AS linhas_delta_staging
FROM workspace.pipeline_medallion.extra_parquet_staging_clima_diario;

DESCRIBE DETAIL workspace.pipeline_medallion.extra_parquet_staging_clima_diario;

-- Export das tabelas Gold para Parquet
SELECT 'gold_dim_localidade' AS tabela, COUNT(*) AS linhas
FROM parquet.`/Volumes/workspace/pipeline_medallion/landing_raw_volume/parquet_export/gold_dim_localidade/`
UNION ALL
SELECT 'gold_dim_tempo', COUNT(*)
FROM parquet.`/Volumes/workspace/pipeline_medallion/landing_raw_volume/parquet_export/gold_dim_tempo/`
UNION ALL
SELECT 'gold_fato_clima_diario', COUNT(*)
FROM parquet.`/Volumes/workspace/pipeline_medallion/landing_raw_volume/parquet_export/gold_fato_clima_diario/`
UNION ALL
SELECT 'gold_resumo_meteorologico', COUNT(*)
FROM parquet.`/Volumes/workspace/pipeline_medallion/landing_raw_volume/parquet_export/gold_resumo_meteorologico/`;

