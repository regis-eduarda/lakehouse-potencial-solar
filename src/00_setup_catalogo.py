# Databricks notebook source
# MAGIC %md
# MAGIC # 00 · Setup do catálogo
# MAGIC
# MAGIC Cria o catálogo do projeto no Unity Catalog, os schemas `bronze`, `silver` e `gold`
# MAGIC e o volume `landing`, onde a extração grava os JSON crus da API.
# MAGIC
# MAGIC Tudo com `IF NOT EXISTS`: rodar de novo não muda nada (idempotente).

# COMMAND ----------

dbutils.widgets.text("catalogo", "solar", "Catálogo")
catalogo = dbutils.widgets.get("catalogo")

# COMMAND ----------

spark.sql(f"CREATE CATALOG IF NOT EXISTS {catalogo} COMMENT 'Lakehouse do projeto: potencial solar de cidades brasileiras (Open-Meteo)'")

schemas = {
    "bronze": "Dado cru da API, uma linha por cidade/dia/extração, sem limpeza",
    "silver": "Dado limpo, tipado, com contrato e regras de qualidade. Grão: cidade x dia",
    "gold": "Tabelas de negócio que respondem às perguntas do projeto",
}
for schema, comentario in schemas.items():
    spark.sql(f"CREATE SCHEMA IF NOT EXISTS {catalogo}.{schema} COMMENT '{comentario}'")

spark.sql(f"CREATE VOLUME IF NOT EXISTS {catalogo}.bronze.landing COMMENT 'Arquivos JSON crus devolvidos pela API Open-Meteo'")

# COMMAND ----------

display(spark.sql(f"SHOW SCHEMAS IN {catalogo}"))
display(spark.sql(f"SHOW VOLUMES IN {catalogo}.bronze"))
