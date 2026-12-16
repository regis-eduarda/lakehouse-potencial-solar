# Databricks notebook source
# MAGIC %md
# MAGIC # 02 · Bronze parametrizada
# MAGIC
# MAGIC Um notebook só para todas as cidades: a **fatia é o widget `cidade`**. A pasta da landing e a tabela
# MAGIC saem do parâmetro, ninguém escolhe à mão.
# MAGIC
# MAGIC - Lê os JSON crus de `/Volumes/<catalogo>/bronze/landing/open_meteo/cidade=<cidade>/`.
# MAGIC - "Abre" os arrays paralelos de `daily` em **uma linha por dia**, sem limpar nem renomear (os nomes são os da API).
# MAGIC - Guarda metadados de linhagem: arquivo de origem, momento da extração (vem do nome do arquivo) e da ingestão.
# MAGIC - **Append-only e idempotente**: um arquivo que já está na Bronze não entra de novo (anti-join por `_arquivo_origem`).

# COMMAND ----------

dbutils.widgets.text("catalogo", "solar", "Catálogo")
dbutils.widgets.text("cidade", "fortaleza", "Cidade")

catalogo = dbutils.widgets.get("catalogo")
cidade = dbutils.widgets.get("cidade").strip().lower()

pasta_landing = f"/Volumes/{catalogo}/bronze/landing/open_meteo/cidade={cidade}"
tabela_bronze = f"{catalogo}.bronze.open_meteo_diario"
print(f"Landing: {pasta_landing}\nTabela:  {tabela_bronze}")

# COMMAND ----------

from pyspark.sql import functions as F
from pyspark.sql.types import StructType, StructField, StringType, DoubleType, ArrayType

# Schema de leitura fixo: evita que o Spark infira LONG num arquivo e DOUBLE em outro e quebre o append.
# É o formato da resposta da API, não uma limpeza.
schema_api = StructType([
    StructField("latitude", DoubleType()),
    StructField("longitude", DoubleType()),
    StructField("elevation", DoubleType()),
    StructField("timezone", StringType()),
    StructField("daily", StructType([
        StructField("time", ArrayType(StringType())),
        StructField("temperature_2m_max", ArrayType(DoubleType())),
        StructField("temperature_2m_min", ArrayType(DoubleType())),
        StructField("precipitation_sum", ArrayType(DoubleType())),
        StructField("shortwave_radiation_sum", ArrayType(DoubleType())),
        StructField("sunshine_duration", ArrayType(DoubleType())),
    ])),
])

arquivos = (
    spark.read.schema(schema_api).option("multiLine", True).json(pasta_landing)
    .withColumn("_arquivo_origem", F.col("_metadata.file_path"))
)

if spark.catalog.tableExists(tabela_bronze):
    ja_carregados = spark.table(tabela_bronze).select("_arquivo_origem").distinct()
    arquivos = arquivos.join(ja_carregados, "_arquivo_origem", "left_anti")

print(f"Arquivos novos para carregar: {arquivos.count()}")

# COMMAND ----------

linhas = (
    arquivos
    .select("*", F.posexplode("daily.time").alias("i", "time"))
    .select(
        F.lit(cidade).alias("cidade"),
        F.col("time"),
        F.expr("daily.temperature_2m_max[i]").alias("temperature_2m_max"),
        F.expr("daily.temperature_2m_min[i]").alias("temperature_2m_min"),
        F.expr("daily.precipitation_sum[i]").alias("precipitation_sum"),
        F.expr("daily.shortwave_radiation_sum[i]").alias("shortwave_radiation_sum"),
        F.expr("daily.sunshine_duration[i]").alias("sunshine_duration"),
        "latitude", "longitude", "elevation", "timezone",
        F.to_timestamp(
            F.regexp_extract("_arquivo_origem", r"extraido_(\d{8}T\d{6})", 1), "yyyyMMdd'T'HHmmss"
        ).alias("_extraido_em"),
        "_arquivo_origem",
        F.current_timestamp().alias("_ingerido_em"),
    )
)

# COMMAND ----------

# MAGIC %md
# MAGIC ### Conferência landing x Bronze
# MAGIC As linhas que vão entrar têm que ser exatamente a soma do tamanho dos arrays `daily.time` dos arquivos novos.

# COMMAND ----------

dias_nos_arquivos = arquivos.select(F.coalesce(F.sum(F.size("daily.time")), F.lit(0))).first()[0]
linhas_a_inserir = linhas.count()
print(f"Dias nos arquivos novos da landing: {dias_nos_arquivos}")
print(f"Linhas a inserir na Bronze:         {linhas_a_inserir}")
assert dias_nos_arquivos == linhas_a_inserir, "Bronze não bate com a landing"

if linhas_a_inserir > 0:
    linhas.write.mode("append").saveAsTable(tabela_bronze)
    spark.sql(f"COMMENT ON TABLE {tabela_bronze} IS 'Open-Meteo diário cru, 1 linha por cidade/dia/extração. Append-only; nomes de coluna iguais aos da API.'")
else:
    print("Nada novo na landing para esta cidade (re-execução): Bronze não muda.")

# COMMAND ----------

display(
    spark.table(tabela_bronze).where(F.col("cidade") == cidade)
    .groupBy("_arquivo_origem", "_extraido_em").agg(F.count("*").alias("linhas"), F.min("time").alias("de"), F.max("time").alias("ate"))
    .orderBy("_extraido_em")
)
