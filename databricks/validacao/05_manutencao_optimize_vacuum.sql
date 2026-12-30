-- ============================================================
-- Validacao 05 - Manutencao Delta (leitura + comandos opcionais)
-- Os comandos OPTIMIZE/VACUUM alteram o estado fisico da tabela.
-- Execute-os somente se necessario e preserve a janela de Time Travel.
-- ============================================================

USE CATALOG workspace;
USE SCHEMA pipeline_medallion;

-- Estado atual (leitura)
DESCRIBE DETAIL workspace.pipeline_medallion.gold_fato_clima_diario;
DESCRIBE DETAIL workspace.pipeline_medallion.gold_resumo_meteorologico;

SELECT version, timestamp, operation
FROM (DESCRIBE HISTORY workspace.pipeline_medallion.gold_fato_clima_diario)
WHERE operation IN ('OPTIMIZE', 'VACUUM START', 'VACUUM END')
ORDER BY version DESC
LIMIT 10;

-- Manutencao opcional: descomente conscientemente.
-- O pipeline oficial ja executa OPTIMIZE na Gold quando
-- executar_manutencao=true e mantem executar_vacuum=false por default.
--
-- OPTIMIZE workspace.pipeline_medallion.gold_fato_clima_diario
--   ZORDER BY (fuso_horario, data);
-- OPTIMIZE workspace.pipeline_medallion.gold_resumo_meteorologico
--   ZORDER BY (ano, mes, fuso_horario);
--
-- VACUUM workspace.pipeline_medallion.silver_localidades RETAIN 168 HOURS;
-- VACUUM workspace.pipeline_medallion.silver_clima_diario RETAIN 168 HOURS;
-- VACUUM workspace.pipeline_medallion.gold_dim_localidade RETAIN 168 HOURS;
-- VACUUM workspace.pipeline_medallion.gold_dim_tempo RETAIN 168 HOURS;
-- VACUUM workspace.pipeline_medallion.gold_fato_clima_diario RETAIN 168 HOURS;
-- VACUUM workspace.pipeline_medallion.gold_resumo_meteorologico RETAIN 168 HOURS;
