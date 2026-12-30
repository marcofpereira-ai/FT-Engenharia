-- ============================================================
-- Validacao 04 - Governanca e comentarios no Unity Catalog
-- Leitura apenas.
-- ============================================================

USE CATALOG workspace;

SELECT table_name, table_type, comment
FROM workspace.information_schema.tables
WHERE table_schema = 'pipeline_medallion'
ORDER BY table_name;

SELECT table_name,
       COUNT(*) AS colunas,
       SUM(CASE WHEN comment IS NOT NULL AND comment <> '' THEN 1 ELSE 0 END) AS comentadas
FROM workspace.information_schema.columns
WHERE table_schema = 'pipeline_medallion'
GROUP BY table_name
ORDER BY table_name;

DESCRIBE TABLE EXTENDED workspace.pipeline_medallion.gold_resumo_meteorologico;

