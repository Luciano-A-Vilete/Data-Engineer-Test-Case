-- ============================================================================
-- 03_gold.sql  —  Gold (Curated Layer)
-- ----------------------------------------------------------------------------
-- Fato curado + 3 marts. Marts derivam do FATO (nao da Silver): dependencia
-- numa so direcao.
--
-- Performance:
--   * NAO particionamos por municipio: Sao Paulo=9.819.893 vs menor=53 sobre
--     646 municipios criaria 646 particoes enviesadas (anti-padrao small
--     files). Usamos Liquid Clustering (CLUSTER BY).
--   * Agregacoes (3 marts) sao a principal alavanca: consulta le dezenas de
--     linhas, nao 4,8M.
--   * OPTIMIZE compacta; ANALYZE atualiza estatisticas.
--   * CACHE TABLE omitido de proposito: nao suportado em serverless e
--     desnecessario (cache de resultado automatico; marts minusculos).
-- Substitua act_digital pelo seu catalogo, se diferente.
-- ============================================================================

-- Fato curado (sem metadados de pipeline) -----------------------------------
CREATE OR REPLACE TABLE act_digital.gold.fato_beneficiarios
USING DELTA
CLUSTER BY (cd_operadora, cd_municipio)
COMMENT 'Gold - fato curado de beneficiarios ativos SP. Base para os marts.'
AS
SELECT
  dt_competencia,
  cd_operadora, nm_operadora, modalidade_operadora,
  sg_uf, cd_municipio, nm_municipio,
  tp_sexo, de_faixa_etaria,
  cd_plano, de_segmentacao_plano, de_abrg_geografica_plano, tipo_vinculo,
  qt_beneficiario_ativo,
  qt_beneficiario_aderido,
  qt_beneficiario_cancelado
FROM act_digital.silver.beneficiarios_sp;

OPTIMIZE act_digital.gold.fato_beneficiarios;
ANALYZE TABLE act_digital.gold.fato_beneficiarios COMPUTE STATISTICS FOR ALL COLUMNS;

-- Mart Q-a: Top 5 operadoras ------------------------------------------------
-- Agrupa por cd_operadora (PK estavel); MAX(nome) evita que variantes de
-- grafia dividam uma operadora em duas linhas.
CREATE OR REPLACE TABLE act_digital.gold.top5_operadoras
USING DELTA
COMMENT 'Q-a: 5 operadoras com maior numero de beneficiarios ativos.'
AS
SELECT cd_operadora,
       MAX(nm_operadora)          AS nm_operadora,
       SUM(qt_beneficiario_ativo) AS qt_beneficiarios_ativos
FROM act_digital.gold.fato_beneficiarios
GROUP BY cd_operadora
ORDER BY qt_beneficiarios_ativos DESC
LIMIT 5;

-- Mart Q-b: Ranking de faixa etaria -----------------------------------------
-- "Informada Incorr" (190) e mantido: nao afeta o maximo e remove-lo
-- tornaria a Gold nao-reconciliavel com a fonte.
CREATE OR REPLACE TABLE act_digital.gold.faixa_etaria_ranking
USING DELTA
COMMENT 'Q-b: ranking de faixas etarias por beneficiarios ativos.'
AS
SELECT de_faixa_etaria,
       SUM(qt_beneficiario_ativo) AS qt_beneficiarios_ativos
FROM act_digital.gold.fato_beneficiarios
GROUP BY de_faixa_etaria
ORDER BY qt_beneficiarios_ativos DESC;

-- Mart Q-c: Beneficiarios por municipio -------------------------------------
CREATE OR REPLACE TABLE act_digital.gold.beneficiarios_por_municipio
USING DELTA
COMMENT 'Q-c: beneficiarios ativos por municipio (decrescente).'
AS
SELECT cd_municipio,
       MAX(nm_municipio)          AS nm_municipio,
       SUM(qt_beneficiario_ativo) AS qt_beneficiarios_ativos
FROM act_digital.gold.fato_beneficiarios
GROUP BY cd_municipio
ORDER BY qt_beneficiarios_ativos DESC;

-- Reconciliacao -------------------------------------------------------------
-- Os quatro totais devem ser identicos (== 29.894.300).
SELECT 'silver'      AS origem, SUM(qt_beneficiario_ativo)  AS total FROM act_digital.silver.beneficiarios_sp
UNION ALL SELECT 'fato',        SUM(qt_beneficiario_ativo)         FROM act_digital.gold.fato_beneficiarios
UNION ALL SELECT 'mart_faixa',  SUM(qt_beneficiarios_ativos)       FROM act_digital.gold.faixa_etaria_ranking
UNION ALL SELECT 'mart_munic',  SUM(qt_beneficiarios_ativos)       FROM act_digital.gold.beneficiarios_por_municipio;
