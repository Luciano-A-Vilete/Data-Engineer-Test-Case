-- ============================================================================
-- 02_silver.sql  —  Silver (Refined Layer)
-- ----------------------------------------------------------------------------
-- Converte a Bronze (tudo STRING) para tabela tipada, normalizada e lossless.
--
-- Decisoes:
--   * Identificadores (cd_operadora, nr_cnpj, cd_municipio, cd_plano) ficam
--     STRING de proposito: cast numerico destruiria zeros a esquerda.
--   * Quantidades -> BIGINT (sao numeros que serao somados).
--   * Competencia "2025-08" -> DATE (1o dia do mes).
--   * Sem mascaramento: a fonte nao tem PII (dados agregados em nivel de
--     operadora, informacao publica regulada). Avaliacao consciente.
--   * snake_case minusculo: Silver e a 1a camada "propriedade do projeto".
-- Substitua act_digital pelo seu catalogo, se diferente.
-- ============================================================================

CREATE OR REPLACE TABLE act_digital.silver.beneficiarios_sp
USING DELTA
COMMENT 'Beneficiarios ativos de planos de saude em SP - camada Silver: tipada, normalizada, lossless. Fonte: ANS PDA-024-ICB.'
AS
SELECT
  to_date(concat(ID_CMPT_MOVEL, '-01'), 'yyyy-MM-dd')    AS dt_competencia,

  CD_OPERADORA                                            AS cd_operadora,
  trim(NM_RAZAO_SOCIAL)                                   AS nm_operadora,
  NR_CNPJ                                                 AS nr_cnpj,
  trim(MODALIDADE_OPERADORA)                              AS modalidade_operadora,

  SG_UF                                                   AS sg_uf,
  CD_MUNICIPIO                                            AS cd_municipio,
  trim(NM_MUNICIPIO)                                      AS nm_municipio,

  TP_SEXO                                                 AS tp_sexo,
  trim(DE_FAIXA_ETARIA)                                   AS de_faixa_etaria,
  trim(DE_FAIXA_ETARIA_REAJ)                              AS de_faixa_etaria_reaj,

  CD_PLANO                                                AS cd_plano,
  TP_VIGENCIA_PLANO                                       AS tp_vigencia_plano,
  trim(DE_CONTRATACAO_PLANO)                              AS de_contratacao_plano,
  trim(DE_SEGMENTACAO_PLANO)                              AS de_segmentacao_plano,
  trim(DE_ABRG_GEOGRAFICA_PLANO)                          AS de_abrg_geografica_plano,
  trim(COBERTURA_ASSIST_PLAN)                             AS cobertura_assist_plano,
  trim(TIPO_VINCULO)                                      AS tipo_vinculo,

  CAST(QT_BENEFICIARIO_ATIVO     AS BIGINT)               AS qt_beneficiario_ativo,
  CAST(QT_BENEFICIARIO_ADERIDO   AS BIGINT)               AS qt_beneficiario_aderido,
  CAST(QT_BENEFICIARIO_CANCELADO AS BIGINT)               AS qt_beneficiario_cancelado,

  CAST(DT_CARGA AS DATE)                                  AS dt_carga,
  _ingested_at                                            AS _ingested_at,
  _source_file                                            AS _source_file
FROM act_digital.bronze.beneficiarios_sp;

-- Portoes de qualidade ------------------------------------------------------
-- Contagem deve bater com a Bronze (lossless):
SELECT
  (SELECT COUNT(*) FROM act_digital.bronze.beneficiarios_sp) AS bronze_rows,
  (SELECT COUNT(*) FROM act_digital.silver.beneficiarios_sp) AS silver_rows;

-- Nenhuma falha silenciosa de cast:
SELECT
  SUM(CASE WHEN qt_beneficiario_ativo IS NULL THEN 1 ELSE 0 END) AS nulls_ativo,
  SUM(CASE WHEN dt_competencia        IS NULL THEN 1 ELSE 0 END) AS nulls_competencia
FROM act_digital.silver.beneficiarios_sp;

-- Sanidade: UF unica e competencia unica:
SELECT DISTINCT sg_uf          FROM act_digital.silver.beneficiarios_sp;
SELECT DISTINCT dt_competencia FROM act_digital.silver.beneficiarios_sp;
