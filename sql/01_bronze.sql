-- ============================================================================
-- 01_bronze.sql  —  Bronze (Raw Layer) — setup + nota
-- ----------------------------------------------------------------------------
-- A ingestao da Bronze envolve IO de arquivo (download/unzip/leitura de CSV
-- com schema STRING explicito), que NAO e bem expresso em SQL puro - por isso
-- a Bronze e implementada em PySpark no notebook 01_bronze.py. Esta e a
-- aplicacao consciente da regra "ferramenta certa para cada tarefa": Bronze e
-- procedural (IO), Silver/Gold sao declarativas (SQL).
--
-- Este arquivo documenta apenas a parte declarativa: criacao de schemas.
-- O Volume e o upload do ZIP sao feitos via Catalog UI (egress de rede
-- restrito no serverless impede download pelo cluster).
-- Substitua act_digital pelo seu catalogo, se diferente.
-- ============================================================================

CREATE SCHEMA IF NOT EXISTS act_digital.bronze;
CREATE SCHEMA IF NOT EXISTS act_digital.silver;
CREATE SCHEMA IF NOT EXISTS act_digital.gold;
CREATE VOLUME IF NOT EXISTS act_digital.bronze.raw;

-- Apos rodar 01_bronze.py, a tabela bronze existe. Verificacao:
SELECT COUNT(*) AS bronze_rows FROM act_digital.bronze.beneficiarios_sp;
SELECT * FROM act_digital.bronze.beneficiarios_sp LIMIT 3;

-- A leitura do CSV (schema STRING, header, delimitador ';', UTF-8) e a
-- materializacao Delta estao em notebooks/01_bronze.py.
