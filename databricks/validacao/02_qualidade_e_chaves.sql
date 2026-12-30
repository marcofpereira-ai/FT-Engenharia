-- ============================================================
-- Validacao 02 - Chaves, nulos, duplicidade e constraints
-- Leitura apenas. A Silver mantem uma linha por chave natural.
-- ============================================================

USE CATALOG workspace;
USE SCHEMA pipeline_medallion;

SELECT 'silver_localidades' AS tabela,
       COUNT(*) AS total,
       SUM(CASE WHEN id_localidade IS NULL THEN 1 ELSE 0 END) AS chaves_nulas
FROM workspace.pipeline_medallion.silver_localidades
UNION ALL
SELECT 'silver_clima_diario',
       COUNT(*),
       SUM(CASE WHEN id_localidade IS NULL OR data IS NULL THEN 1 ELSE 0 END)
FROM workspace.pipeline_medallion.silver_clima_diario;

SELECT 'silver_localidades' AS tabela,
       COUNT(*) AS total,
       COUNT(DISTINCT id_localidade) AS chaves_distintas
FROM workspace.pipeline_medallion.silver_localidades
UNION ALL
SELECT 'silver_clima_diario',
       COUNT(*),
       COUNT(DISTINCT CONCAT_WS('|', CAST(id_localidade AS STRING), CAST(data AS STRING)))
FROM workspace.pipeline_medallion.silver_clima_diario;

-- As constraints CHECK aparecem nas propriedades delta.constraints.*
SHOW TBLPROPERTIES workspace.pipeline_medallion.silver_localidades;
SHOW TBLPROPERTIES workspace.pipeline_medallion.silver_clima_diario;

-- Faixa temporal e volume de dados tratados
SELECT MIN(data) AS data_min, MAX(data) AS data_max, COUNT(*) AS linhas
FROM workspace.pipeline_medallion.silver_clima_diario;
