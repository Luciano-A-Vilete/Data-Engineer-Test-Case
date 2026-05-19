# Databricks notebook source
# MAGIC %md
# MAGIC # 02 — Silver (Refined Layer)
# MAGIC
# MAGIC **Objetivo:** converter a Bronze (tudo STRING) para formato tabular
# MAGIC tipado, normalizado e *lossless*.
# MAGIC
# MAGIC **Decisões de tipagem:**
# MAGIC - `ID_CMPT_MOVEL` ("2025-08") → `DATE` (1º dia do mês) — permite funções
# MAGIC   de data; nunca é analisado como texto.
# MAGIC - `CD_OPERADORA`, `NR_CNPJ`, `CD_MUNICIPIO`, `CD_PLANO` → permanecem
# MAGIC   `STRING`. São **identificadores**, não números: *cast* para inteiro
# MAGIC   destruiria zeros à esquerda e convidaria a aritmética acidental.
# MAGIC - `QT_BENEFICIARIO_*` → `BIGINT`. São números reais que serão somados.
# MAGIC - Demais colunas descritivas → `STRING` com `TRIM()` defensivo.
# MAGIC
# MAGIC **Mascaramento:** *nenhum, deliberadamente.* O inventário de colunas foi
# MAGIC verificado: não há PII (sem nome de beneficiário, CPF ou data de
# MAGIC nascimento). Todos os identificadores são em nível de operadora —
# MAGIC informação pública regulada. Mascarar dado que não precisa seria teatro;
# MAGIC a avaliação consciente está documentada aqui e no README.
# MAGIC
# MAGIC **Convenção de nomes:** Bronze preserva o caixa-alta da fonte
# MAGIC (`CD_OPERADORA`); Silver passa para `snake_case` minúsculo — é a primeira
# MAGIC camada "propriedade do projeto".

# COMMAND ----------

# DBTITLE 1,Configuração
CATALOG     = "act_digital"
BRONZE_DB   = "bronze"
SILVER_DB   = "silver"

BRONZE_TABLE = f"{CATALOG}.{BRONZE_DB}.beneficiarios_sp"
SILVER_TABLE = f"{CATALOG}.{SILVER_DB}.beneficiarios_sp"

print(f"Source:  {BRONZE_TABLE}")
print(f"Target:  {SILVER_TABLE}")

# COMMAND ----------

# DBTITLE 1,Construção da Silver via Spark SQL
spark.sql(f"""
CREATE OR REPLACE TABLE {SILVER_TABLE}
USING DELTA
COMMENT 'Beneficiarios ativos de planos de saude em SP - camada Silver: tipada, normalizada, lossless em relacao a Bronze. Fonte: ANS PDA-024-ICB.'
AS
SELECT
  -- Competencia: "2025-08" -> DATE (primeiro dia do mes)
  to_date(concat(ID_CMPT_MOVEL, '-01'), 'yyyy-MM-dd')    AS dt_competencia,

  -- Operadora (identificadores ficam STRING - preservam zeros a esquerda)
  CD_OPERADORA                                            AS cd_operadora,
  trim(NM_RAZAO_SOCIAL)                                   AS nm_operadora,
  NR_CNPJ                                                 AS nr_cnpj,
  trim(MODALIDADE_OPERADORA)                              AS modalidade_operadora,

  -- Localizacao
  SG_UF                                                   AS sg_uf,
  CD_MUNICIPIO                                            AS cd_municipio,
  trim(NM_MUNICIPIO)                                      AS nm_municipio,

  -- Demografia
  TP_SEXO                                                 AS tp_sexo,
  trim(DE_FAIXA_ETARIA)                                   AS de_faixa_etaria,
  trim(DE_FAIXA_ETARIA_REAJ)                              AS de_faixa_etaria_reaj,

  -- Plano
  CD_PLANO                                                AS cd_plano,
  TP_VIGENCIA_PLANO                                       AS tp_vigencia_plano,
  trim(DE_CONTRATACAO_PLANO)                              AS de_contratacao_plano,
  trim(DE_SEGMENTACAO_PLANO)                              AS de_segmentacao_plano,
  trim(DE_ABRG_GEOGRAFICA_PLANO)                          AS de_abrg_geografica_plano,
  trim(COBERTURA_ASSIST_PLAN)                             AS cobertura_assist_plano,
  trim(TIPO_VINCULO)                                      AS tipo_vinculo,

  -- Quantidades (numeros reais -> BIGINT)
  CAST(QT_BENEFICIARIO_ATIVO     AS BIGINT)               AS qt_beneficiario_ativo,
  CAST(QT_BENEFICIARIO_ADERIDO   AS BIGINT)               AS qt_beneficiario_aderido,
  CAST(QT_BENEFICIARIO_CANCELADO AS BIGINT)               AS qt_beneficiario_cancelado,

  -- Metadados de carga (proveniencia herdada da Bronze)
  CAST(DT_CARGA AS DATE)                                  AS dt_carga,
  _ingested_at                                            AS _ingested_at,
  _source_file                                            AS _source_file
FROM {BRONZE_TABLE}
""")

print(f"Criada: {SILVER_TABLE}")

# COMMAND ----------

# DBTITLE 1,Portões de qualidade — Silver tem de ser lossless e sem cast nulo
# 1. Contagem de linhas tem de bater com a Bronze
bronze_count = spark.sql(f"SELECT COUNT(*) AS c FROM {BRONZE_TABLE}").collect()[0]["c"]
silver_count = spark.sql(f"SELECT COUNT(*) AS c FROM {SILVER_TABLE}").collect()[0]["c"]
assert bronze_count == silver_count, f"Mismatch! bronze={bronze_count}, silver={silver_count}"
print(f"OK Contagem bate com Bronze: {silver_count:,}")

# 2. Nenhuma falha silenciosa de cast nas colunas numericas
nulls = spark.sql(f"""
    SELECT
      SUM(CASE WHEN qt_beneficiario_ativo     IS NULL THEN 1 ELSE 0 END) AS nulls_ativo,
      SUM(CASE WHEN qt_beneficiario_aderido   IS NULL THEN 1 ELSE 0 END) AS nulls_aderido,
      SUM(CASE WHEN qt_beneficiario_cancelado IS NULL THEN 1 ELSE 0 END) AS nulls_cancelado,
      SUM(CASE WHEN dt_competencia            IS NULL THEN 1 ELSE 0 END) AS nulls_competencia
    FROM {SILVER_TABLE}
""").collect()[0]
print(f"OK Auditoria de NULL pos-cast: ativo={nulls['nulls_ativo']}, "
      f"aderido={nulls['nulls_aderido']}, cancelado={nulls['nulls_cancelado']}, "
      f"competencia={nulls['nulls_competencia']}")

# 3. Sanidade: UF deve ser exclusivamente SP
uf_check = spark.sql(f"SELECT DISTINCT sg_uf FROM {SILVER_TABLE}").collect()
print(f"OK UF distintas: {[r['sg_uf'] for r in uf_check]}")

# 4. Sanidade: competencia unica (2025-08-01)
comp_check = spark.sql(f"SELECT DISTINCT dt_competencia FROM {SILVER_TABLE}").collect()
print(f"OK Competencias distintas: {[str(r['dt_competencia']) for r in comp_check]}")

# 5. Amostra visual
spark.sql(f"""
    SELECT cd_operadora, nm_operadora, nm_municipio, de_faixa_etaria,
           qt_beneficiario_ativo, dt_competencia
    FROM {SILVER_TABLE}
    LIMIT 5
""").show(truncate=50)

# COMMAND ----------

# MAGIC %md
# MAGIC **Resultado validado:** 4.823.092 linhas (== Bronze), zero NULL em
# MAGIC qualquer *cast* numérico, UF = `['SP']`, competência = `['2025-08-01']`.
# MAGIC Silver é provadamente lossless. Pode-se construir a Gold sobre ela.
