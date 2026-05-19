# Databricks notebook source
# MAGIC %md
# MAGIC # 01 — Bronze (Raw Layer)
# MAGIC
# MAGIC **Objetivo:** ingerir o arquivo da ANS *as-is*, sem nenhuma transformação.
# MAGIC
# MAGIC **Regra da camada Bronze:** preservar a estrutura original. Todas as colunas
# MAGIC são lidas como `STRING` — não fazemos *cast* aqui de propósito. Se houver
# MAGIC erro de tipo, ele deve aparecer (e ser tratado) na Silver, onde é
# MAGIC recuperável, nunca silenciosamente na Bronze, onde seria permanente.
# MAGIC
# MAGIC **Fonte:** ANS PDA-024-ICB — Informações Consolidadas de Beneficiários,
# MAGIC estado de SP, competência 2025-08.

# COMMAND ----------

# DBTITLE 1,Configuração — fonte única de nomes e caminhos
CATALOG     = "act_digital"
BRONZE_DB   = "bronze"
SILVER_DB   = "silver"
GOLD_DB     = "gold"
VOLUME      = "raw"

ZIP_NAME    = "pda-024-icb-SP-2025_08.zip"
CSV_NAME    = "pda-024-icb-SP-2025_08.csv"

VOLUME_PATH = f"/Volumes/{CATALOG}/{BRONZE_DB}/{VOLUME}"
ZIP_PATH    = f"{VOLUME_PATH}/{ZIP_NAME}"
CSV_PATH    = f"{VOLUME_PATH}/{CSV_NAME}"

print(f"Catalog:  {CATALOG}")
print(f"Volume:   {VOLUME_PATH}")
print(f"Zip:      {ZIP_PATH}")
print(f"CSV:      {CSV_PATH}")

# COMMAND ----------

# DBTITLE 1,Criação dos schemas (Medallion = 1 schema por camada)
spark.sql(f"CREATE SCHEMA IF NOT EXISTS {CATALOG}.{BRONZE_DB}")
spark.sql(f"CREATE SCHEMA IF NOT EXISTS {CATALOG}.{SILVER_DB}")
spark.sql(f"CREATE SCHEMA IF NOT EXISTS {CATALOG}.{GOLD_DB}")
spark.sql(f"CREATE VOLUME IF NOT EXISTS {CATALOG}.{BRONZE_DB}.{VOLUME}")

print("Schemas in catalog:")
spark.sql(f"SHOW SCHEMAS IN {CATALOG}").show(truncate=False)

# COMMAND ----------

# DBTITLE 1,Verificação do arquivo + extração do ZIP
# O download direto da URL da ANS não funciona no serverless (egress de rede
# restrito). O ZIP é carregado manualmente no Volume via Catalog UI — padrão
# realista: em produção o arquivo bruto chega numa landing zone por outro
# processo e o notebook apenas o lê.
import os, zipfile

if not os.path.exists(ZIP_PATH):
    raise FileNotFoundError(
        f"ZIP esperado em {ZIP_PATH}. Faça upload de {ZIP_NAME} no Volume "
        f"{VOLUME_PATH} via Catalog UI e re-execute."
    )
print(f"ZIP encontrado: {os.path.getsize(ZIP_PATH) / 1e6:,.1f} MB")

if not os.path.exists(CSV_PATH):
    print(f"Extraindo {ZIP_NAME} ...")
    with zipfile.ZipFile(ZIP_PATH) as z:
        z.extractall(VOLUME_PATH)
    print(f"Extraído: {os.path.getsize(CSV_PATH) / 1e9:,.2f} GB")
else:
    print("CSV já extraído, pulando.")

print("\nConteúdo do Volume:")
for f in sorted(os.listdir(VOLUME_PATH)):
    size_mb = os.path.getsize(f"{VOLUME_PATH}/{f}") / 1e6
    print(f"  {f}  ({size_mb:,.1f} MB)")

# COMMAND ----------

# DBTITLE 1,Schema Bronze explícito — TODAS as colunas STRING (proposital)
from pyspark.sql.types import StructType, StructField, StringType

BRONZE_COLS = [
    "ID_CMPT_MOVEL", "CD_OPERADORA", "NM_RAZAO_SOCIAL", "NR_CNPJ",
    "MODALIDADE_OPERADORA", "SG_UF", "CD_MUNICIPIO", "NM_MUNICIPIO",
    "TP_SEXO", "DE_FAIXA_ETARIA", "DE_FAIXA_ETARIA_REAJ", "CD_PLANO",
    "TP_VIGENCIA_PLANO", "DE_CONTRATACAO_PLANO", "DE_SEGMENTACAO_PLANO",
    "DE_ABRG_GEOGRAFICA_PLANO", "COBERTURA_ASSIST_PLAN", "TIPO_VINCULO",
    "QT_BENEFICIARIO_ATIVO", "QT_BENEFICIARIO_ADERIDO",
    "QT_BENEFICIARIO_CANCELADO", "DT_CARGA",
]
bronze_schema = StructType([StructField(c, StringType(), True) for c in BRONZE_COLS])
print(f"Schema Bronze: {len(BRONZE_COLS)} colunas, todas STRING")

# COMMAND ----------

# DBTITLE 1,Materialização da tabela Bronze (Delta)
from pyspark.sql.functions import current_timestamp, lit

bronze_df = (
    spark.read
         .schema(bronze_schema)                   # schema STRING explícito
         .option("header", True)
         .option("delimiter", ";")
         .option("quote", '"')
         .option("encoding", "UTF-8")
         .csv(CSV_PATH)
         .withColumn("_ingested_at", current_timestamp())  # proveniência
         .withColumn("_source_file", lit(CSV_NAME))
)

bronze_table = f"{CATALOG}.{BRONZE_DB}.beneficiarios_sp"

(bronze_df.write
          .format("delta")
          .mode("overwrite")
          .option("overwriteSchema", "true")
          .saveAsTable(bronze_table))

print(f"Gravado: {bronze_table}")
spark.sql(f"SELECT COUNT(*) AS rows FROM {bronze_table}").show()
spark.sql(f"SELECT * FROM {bronze_table} LIMIT 3").show(truncate=80)

# COMMAND ----------

# MAGIC %md
# MAGIC **Resultado:** 4.823.092 linhas de dados, 22 colunas STRING + 2 de
# MAGIC proveniência (`_ingested_at`, `_source_file`). ZIP original preservado
# MAGIC no Volume. Nada foi transformado — Bronze cumprida.
