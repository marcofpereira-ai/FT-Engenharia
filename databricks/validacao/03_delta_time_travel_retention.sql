-- ============================================================
-- Validacao 03 - Delta Lake: historico, Time Travel e retencao
-- Leitura apenas; nao executa VACUUM.
-- Em 30/12/2026, a versao 22 de silver_clima_diario tinha 126 linhas.
-- Se a retencao ja tiver removido essa versao, escolha outra versao
-- retornada por DESCRIBE HISTORY e ajuste a consulta.
-- ============================================================

USE CATALOG workspace;
USE SCHEMA pipeline_medallion;

SELECT version, timestamp, operation
FROM (DESCRIBE HISTORY workspace.pipeline_medallion.silver_clima_diario)
ORDER BY version DESC
LIMIT 10;

SELECT COUNT(*) AS linhas_version_22
FROM workspace.pipeline_medallion.silver_clima_diario VERSION AS OF 22;

-- Propriedades de retencao e compactacao
SHOW TBLPROPERTIES workspace.pipeline_medallion.gold_fato_clima_diario;
DESCRIBE DETAIL workspace.pipeline_medallion.gold_fato_clima_diario;

-- Operacoes de manutencao registradas no historico Delta
SELECT version, timestamp, operation
FROM (DESCRIBE HISTORY workspace.pipeline_medallion.gold_fato_clima_diario)
WHERE operation IN ('OPTIMIZE', 'VACUUM START', 'VACUUM END')
ORDER BY version DESC
LIMIT 10;
