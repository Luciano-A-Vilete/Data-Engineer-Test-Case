# Databricks notebook source
# MAGIC %md
# MAGIC # 03 — Gold (Curated Layer)
# MAGIC
# MAGIC **Objetivo:** otimizar os dados para consumo analítico.
# MAGIC
# MAGIC **Estrutura escolhida — fato curado + 3 marts:**
# MAGIC - `gold.fato_beneficiarios` — fato curado e otimizado (base flexível).
# MAGIC - `gold.top5_operadoras` — responde Q-a.
# MAGIC - `gold.faixa_etaria_ranking` — responde Q-b.
# MAGIC - `gold.beneficiarios_por_municipio` — responde Q-c.
# MAGIC
# MAGIC Os marts são derivados **do fato**, não recomputados da Silver — a
# MAGIC dependência aponta numa só direção (Silver → Gold fato → marts), que é o
# MAGIC que distingue Medallion real de "três pastas".
# MAGIC
# MAGIC **Decisão de performance — por que NÃO particionar por município:**
# MAGIC perfilamento da fonte mostra São Paulo com 9.819.893 beneficiários ativos
# MAGIC e o menor município (Barão de Antonina) com 53 — razão de ~185.000:1
# MAGIC sobre 646 municípios. `PARTITION BY cd_municipio` criaria 646 diretórios,
# MAGIC um com gigabytes e centenas com poucos KB: o anti-padrão clássico de
# MAGIC *small files / skew* que torna a leitura **mais lenta**. Usamos
# MAGIC **Liquid Clustering** (`CLUSTER BY`), que co-localiza dados relacionados
# MAGIC sem o risco de partições enviesadas.
# MAGIC
# MAGIC **Mapa de alavancas de performance:**
# MAGIC - *Agregações:* 3 marts pré-agregados (consulta lê dezenas/centenas de
# MAGIC   linhas, não 4,8M) — esta é a história principal de performance.
# MAGIC - *Clustering:* `CLUSTER BY (cd_operadora, cd_municipio)` no fato.
# MAGIC - *Compactação:* `OPTIMIZE` colapsa arquivos pequenos.
# MAGIC - *Estatísticas:* `ANALYZE` melhora as escolhas do planejador.
# MAGIC - *Caching:* `CACHE TABLE` é **intencionalmente omitido** — não suportado
# MAGIC   no serverless e desnecessário (serverless faz cache de resultado
# MAGIC   automático; os marts já são minúsculos).

# COMMAND ----------

# DBTITLE 1,Configuração
CATALOG    = "act_digital"
SILVER_DB  = "silver"
GOLD_DB    = "gold"

SILVER_TABLE = f"{CATALOG}.{SILVER_DB}.beneficiarios_sp"
FATO         = f"{CATALOG}.{GOLD_DB}.fato_beneficiarios"
MART_OPER    = f"{CATALOG}.{GOLD_DB}.top5_operadoras"
MART_FAIXA   = f"{CATALOG}.{GOLD_DB}.faixa_etaria_ranking"
MART_MUNIC   = f"{CATALOG}.{GOLD_DB}.beneficiarios_por_municipio"

print(f"Source (Silver): {SILVER_TABLE}")
print(f"Gold fact:       {FATO}")

# COMMAND ----------

# DBTITLE 1,Fato curado com Liquid Clustering (sem metadados de pipeline)
spark.sql(f"""
CREATE OR REPLACE TABLE {FATO}
USING DELTA
CLUSTER BY (cd_operadora, cd_municipio)
COMMENT 'Gold - fato curado de beneficiarios ativos SP (ANS PDA-024-ICB, competencia 2025-08). Base para os marts analiticos.'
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
FROM {SILVER_TABLE}
""")

print(f"Criada: {FATO}")
spark.sql(f"SELECT COUNT(*) AS rows FROM {FATO}").show()

# COMMAND ----------

# DBTITLE 1,Compactação + estatísticas (passo concreto de performance)
spark.sql(f"OPTIMIZE {FATO}")
print(f"Otimizada: {FATO}")
spark.sql(f"ANALYZE TABLE {FATO} COMPUTE STATISTICS FOR ALL COLUMNS")
print("Estatísticas computadas")

# COMMAND ----------

# DBTITLE 1,Três marts analíticos (derivados do FATO)
# Q-a: agrupa por cd_operadora (PK estavel); MAX(nome) para exibir, evitando
# que variantes de grafia dividam uma operadora em duas linhas.
spark.sql(f"""
CREATE OR REPLACE TABLE {MART_OPER}
USING DELTA
COMMENT 'Q-a: 5 operadoras com maior numero de beneficiarios ativos.'
AS
SELECT cd_operadora,
       MAX(nm_operadora)          AS nm_operadora,
       SUM(qt_beneficiario_ativo) AS qt_beneficiarios_ativos
FROM {FATO}
GROUP BY cd_operadora
ORDER BY qt_beneficiarios_ativos DESC
LIMIT 5
""")

# Q-b: "Informada Incorr" (190 benef.) e MANTIDO de proposito - nao pode
# afetar o maximo e remove-lo tornaria a Gold nao-reconciliavel com a fonte.
spark.sql(f"""
CREATE OR REPLACE TABLE {MART_FAIXA}
USING DELTA
COMMENT 'Q-b: ranking de faixas etarias por beneficiarios ativos.'
AS
SELECT de_faixa_etaria,
       SUM(qt_beneficiario_ativo) AS qt_beneficiarios_ativos
FROM {FATO}
GROUP BY de_faixa_etaria
ORDER BY qt_beneficiarios_ativos DESC
""")

# Q-c: agrupa por cd_municipio (PK estavel), MAX(nome) para exibir.
spark.sql(f"""
CREATE OR REPLACE TABLE {MART_MUNIC}
USING DELTA
COMMENT 'Q-c: beneficiarios ativos por municipio (decrescente).'
AS
SELECT cd_municipio,
       MAX(nm_municipio)          AS nm_municipio,
       SUM(qt_beneficiario_ativo) AS qt_beneficiarios_ativos
FROM {FATO}
GROUP BY cd_municipio
ORDER BY qt_beneficiarios_ativos DESC
""")

print("Três marts criados.")

# COMMAND ----------

# DBTITLE 1,Portão de reconciliação — prova de correção ponta a ponta
# O total geral de beneficiarios ativos TEM de ser identico na Silver, no
# fato Gold e somado em cada grao de mart. Checksum independente: 29.894.300
EXPECTED = 29_894_300

t_silver = spark.sql(f"SELECT SUM(qt_beneficiario_ativo) s FROM {SILVER_TABLE}").collect()[0]['s']
t_fato   = spark.sql(f"SELECT SUM(qt_beneficiario_ativo) s FROM {FATO}").collect()[0]['s']
t_faixa  = spark.sql(f"SELECT SUM(qt_beneficiarios_ativos) s FROM {MART_FAIXA}").collect()[0]['s']
t_munic  = spark.sql(f"SELECT SUM(qt_beneficiarios_ativos) s FROM {MART_MUNIC}").collect()[0]['s']

print(f"Silver total          : {t_silver:,}")
print(f"Gold fact total       : {t_fato:,}")
print(f"Faixa-mart total      : {t_faixa:,}")
print(f"Municipio-mart total  : {t_munic:,}")

assert t_silver == t_fato == t_faixa == t_munic == EXPECTED, "RECONCILIATION FAILED"
print(f"\nOK Reconciliacao passou - todos iguais a {EXPECTED:,}")

# COMMAND ----------

# DBTITLE 1,As três respostas
print("=== Q-a) Top 5 operadoras por beneficiarios ativos ===")
spark.sql(f"SELECT * FROM {MART_OPER}").show(truncate=False)

print("=== Q-b) Faixa etaria com mais beneficiarios ===")
spark.sql(f"SELECT * FROM {MART_FAIXA} LIMIT 1").show(truncate=False)
print("(ranking completo:)")
spark.sql(f"SELECT * FROM {MART_FAIXA}").show(25, truncate=False)

print("=== Q-c) Beneficiarios por municipio (decrescente) ===")
spark.sql(f"SELECT * FROM {MART_MUNIC}").show(20, truncate=False)
print("(... 646 municipios no total)")
