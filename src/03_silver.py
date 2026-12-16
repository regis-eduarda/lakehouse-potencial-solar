# Databricks notebook source
# MAGIC %md
# MAGIC # 03 · Silver com contrato
# MAGIC
# MAGIC | Decisão | Escolha |
# MAGIC |---|---|
# MAGIC | **Grão** | 1 linha por **cidade x dia** |
# MAGIC | **Chave do MERGE** | `(cidade, data)` |
# MAGIC | **Versão** | A API não tem campo de "última atualização". A versão é o **momento da extração** (`_extraido_em` da Bronze): a extração mais nova vence. Para o MERGE não reescrever linhas iguais, só atualiza quando a versão é mais nova **e** o conteúdo mudou (`hash_conteudo`). |
# MAGIC | **Escopo** | Apenas dias entre `data_inicio` e `data_fim` (padrão: 2023-01-01 a 2025-12-31, três anos fechados, para que as médias anuais das cidades sejam comparáveis). |
# MAGIC | **Tipos** | `time` (string) → `data DATE`; radiação convertida de MJ/m² para kWh/m² (÷ 3,6); sol de segundos para horas (÷ 3600). |

# COMMAND ----------

dbutils.widgets.text("catalogo", "solar", "Catálogo")
dbutils.widgets.text("data_inicio", "2023-01-01", "Data início (escopo)")
dbutils.widgets.text("data_fim", "2025-12-31", "Data fim (escopo)")

catalogo = dbutils.widgets.get("catalogo")
data_inicio = dbutils.widgets.get("data_inicio")
data_fim = dbutils.widgets.get("data_fim")

tabela_bronze = f"{catalogo}.bronze.open_meteo_diario"
tabela_silver = f"{catalogo}.silver.clima_diario"

# COMMAND ----------

spark.sql(f"""
CREATE TABLE IF NOT EXISTS {tabela_silver} (
  cidade                  STRING    NOT NULL COMMENT 'Cidade (slug, ex.: sao_paulo). Parte da chave.',
  data                    DATE      NOT NULL COMMENT 'Dia local (America/Sao_Paulo). Parte da chave.',
  latitude                DOUBLE             COMMENT 'Latitude da célula do modelo usada pela API',
  longitude               DOUBLE             COMMENT 'Longitude da célula do modelo usada pela API',
  temp_max_c              DOUBLE             COMMENT 'Temperatura máxima a 2 m (°C)',
  temp_min_c              DOUBLE             COMMENT 'Temperatura mínima a 2 m (°C)',
  precipitacao_mm         DOUBLE             COMMENT 'Precipitação total do dia (mm)',
  radiacao_mj_m2          DOUBLE             COMMENT 'Radiação solar global (onda curta) acumulada no dia (MJ/m²), valor original da API',
  radiacao_kwh_m2         DOUBLE             COMMENT 'Radiação solar global do dia em kWh/m² (= MJ/m² / 3,6). Equivale às horas de sol pleno (HSP)',
  horas_sol               DOUBLE             COMMENT 'Horas de sol direto no dia (sunshine_duration / 3600)',
  fl_temperatura_suspeita BOOLEAN            COMMENT 'Regra R4: mínima > máxima ou temperatura fora de [-10, 50] °C',
  fl_sem_sol_direto       BOOLEAN            COMMENT 'Regra R5: dia sem nenhum segundo de sol direto (dado válido: dia encoberto)',
  versao                  TIMESTAMP          COMMENT 'Versão da linha = momento da extração na API (UTC)',
  hash_conteudo           STRING             COMMENT 'SHA-256 das medidas; o MERGE só atualiza se o conteúdo mudou',
  atualizado_em           TIMESTAMP          COMMENT 'Quando a linha foi gravada/atualizada na Silver'
)
COMMENT 'Clima diário por cidade (Open-Meteo), limpo e tipado. Grão: cidade x dia. Chave: (cidade, data).'
""")

# COMMAND ----------

from pyspark.sql import functions as F
from pyspark.sql.window import Window

bronze = spark.table(tabela_bronze)
no_escopo = bronze.where(F.col("time").between(data_inicio, data_fim))

# Versão mais recente de cada (cidade, dia)
janela = Window.partitionBy("cidade", "time").orderBy(F.col("_extraido_em").desc())
ultima_versao = no_escopo.withColumn("rn", F.row_number().over(janela)).where("rn = 1").drop("rn")

# COMMAND ----------

# MAGIC %md
# MAGIC ### Decisão de escopo, com a contagem de linhas

# COMMAND ----------

contagens = {
    "Bronze total (todas as extrações)": bronze.count(),
    f"Bronze dentro do escopo {data_inicio} a {data_fim}": no_escopo.count(),
    "Bronze fora do escopo (não vai para a Silver)": bronze.count() - no_escopo.count(),
    "Chaves (cidade, dia) distintas no escopo": no_escopo.select("cidade", "time").distinct().count(),
    "Linhas após ficar só com a versão mais nova": ultima_versao.count(),
}
display(spark.createDataFrame([(k, v) for k, v in contagens.items()], "etapa string, linhas long"))

# COMMAND ----------

tipada = ultima_versao.select(
    "cidade",
    F.to_date("time", "yyyy-MM-dd").alias("data"),
    "latitude",
    "longitude",
    F.col("temperature_2m_max").alias("temp_max_c"),
    F.col("temperature_2m_min").alias("temp_min_c"),
    F.col("precipitation_sum").alias("precipitacao_mm"),
    F.col("shortwave_radiation_sum").alias("radiacao_mj_m2"),
    (F.col("shortwave_radiation_sum") / 3.6).alias("radiacao_kwh_m2"),
    (F.col("sunshine_duration") / 3600).alias("horas_sol"),
    F.col("_extraido_em").alias("versao"),
)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Data quality
# MAGIC
# MAGIC Regras escritas **depois de olhar o dado** (perfil das 6 cidades em 2023–2025: radiação entre 0,9 e 32,5 MJ/m²,
# MAGIC máximas entre 9,4 e 39 °C, mínimas entre 1,4 e 28,6 °C, nenhum nulo, nenhuma mínima maior que a máxima,
# MAGIC e **85 dias com `sunshine_duration = 0`**).
# MAGIC
# MAGIC | Regra | Por quê | O que acontece |
# MAGIC |---|---|---|
# MAGIC | **R1** chave `(cidade, data)` nula ou repetida numa mesma extração | sem chave confiável o MERGE duplica ou perde linha | **o Job falha** |
# MAGIC | **R2** radiação nula, negativa ou acima de 45 MJ/m² | 45 MJ/m² é acima do teto físico (radiação no topo da atmosfera) para latitudes do Brasil; sem radiação a linha não responde a pergunta | **sai da Silver** |
# MAGIC | **R3** data no futuro | dado de arquivo histórico não pode ser de amanhã | **sai da Silver** |
# MAGIC | **R4** mínima > máxima, ou temperatura fora de [-10, 50] °C | inconsistência física / fora do que o Brasil já registrou | **fica, com marca** `fl_temperatura_suspeita` |
# MAGIC | **R5** `sunshine_duration = 0` | parece erro, mas **é dado bom**: a API só conta como "sol" o tempo com radiação direta > 120 W/m². Num dia muito nublado isso é zero, e a radiação difusa continua lá (ex.: Fortaleza 01/01/2024: 0 s de sol e 7,96 MJ/m²). Como a profundidade negativa da aula 3. | **fica, com marca** `fl_sem_sol_direto` (informativa) |

# COMMAND ----------

hoje = F.current_date()

r1_nula = tipada.where(F.col("cidade").isNull() | F.col("data").isNull()).count()
r1_repetida = (
    no_escopo.groupBy("cidade", "time", "_extraido_em").count().where("count > 1").count()
)
r2_cond = F.col("radiacao_mj_m2").isNull() | (F.col("radiacao_mj_m2") < 0) | (F.col("radiacao_mj_m2") > 45)
r3_cond = F.col("data") > hoje
r4_cond = (
    (F.col("temp_min_c") > F.col("temp_max_c"))
    | ~F.col("temp_max_c").between(-10, 50)
    | ~F.col("temp_min_c").between(-10, 50)
)
r5_cond = F.col("horas_sol") == 0

violacoes = [
    ("R1 chave nula ou repetida", r1_nula + r1_repetida, "Job falha"),
    ("R2 radiação nula ou fora de [0, 45] MJ/m²", tipada.where(r2_cond).count(), "sai da Silver"),
    ("R3 data no futuro", tipada.where(r3_cond).count(), "sai da Silver"),
    ("R4 temperatura inconsistente", tipada.where(r4_cond).count(), "fica com marca fl_temperatura_suspeita"),
    ("R5 dia sem sol direto (dado bom)", tipada.where(r5_cond).count(), "fica com marca fl_sem_sol_direto"),
]
display(spark.createDataFrame(violacoes, "regra string, linhas_que_violam long, acao string"))

if r1_nula + r1_repetida > 0:
    raise Exception(f"R1 violada: {r1_nula} chaves nulas e {r1_repetida} chaves repetidas. Job interrompido.")

# COMMAND ----------

colunas_medidas = ["latitude", "longitude", "temp_max_c", "temp_min_c", "precipitacao_mm", "radiacao_mj_m2", "horas_sol"]

fonte = (
    tipada
    .where(~r2_cond & ~r3_cond)
    .withColumn("fl_temperatura_suspeita", F.coalesce(r4_cond, F.lit(True)))
    .withColumn("fl_sem_sol_direto", F.coalesce(r5_cond, F.lit(False)))
    .withColumn("hash_conteudo", F.sha2(F.concat_ws("|", *[F.coalesce(F.col(c).cast("string"), F.lit("∅")) for c in colunas_medidas]), 256))
    .withColumn("atualizado_em", F.current_timestamp())
    .select(spark.table(tabela_silver).columns)
)
fonte.createOrReplaceTempView("fonte_silver")
linhas_removidas = tipada.count() - fonte.count()
print(f"Linhas removidas por R2/R3: {linhas_removidas}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## MERGE por chave com condição de versão

# COMMAND ----------

sql_merge = f"""
MERGE INTO {tabela_silver} AS t
USING fonte_silver AS s
  ON t.cidade = s.cidade AND t.data = s.data
WHEN MATCHED AND s.versao > t.versao AND s.hash_conteudo <> t.hash_conteudo THEN UPDATE SET *
WHEN NOT MATCHED THEN INSERT *
"""

primeiro = spark.sql(sql_merge)
display(primeiro)

# COMMAND ----------

# MAGIC %md
# MAGIC ### Idempotência: o segundo MERGE, com a mesma fonte, tem que mexer em 0 linhas

# COMMAND ----------

segundo = spark.sql(sql_merge)
display(segundo)
linhas_mexidas = segundo.first()["num_affected_rows"]
print(f"Segundo MERGE mexeu em {linhas_mexidas} linhas")
assert linhas_mexidas == 0, "MERGE não é idempotente"

# COMMAND ----------

# MAGIC %md
# MAGIC ## Conferência Silver x Bronze
# MAGIC Chaves distintas da Bronze no escopo − linhas removidas pelas regras = linhas da Silver no escopo.

# COMMAND ----------

chaves_bronze = contagens["Chaves (cidade, dia) distintas no escopo"]
silver_escopo = spark.table(tabela_silver).where(F.col("data").between(data_inicio, data_fim)).count()
print(f"Chaves distintas na Bronze (escopo): {chaves_bronze}")
print(f"Removidas pelas regras R2/R3:        {linhas_removidas}")
print(f"Linhas na Silver (escopo):           {silver_escopo}")
assert chaves_bronze - linhas_removidas == silver_escopo, "Silver não bate com a Bronze"

display(spark.table(tabela_silver).groupBy("cidade").agg(
    F.count("*").alias("dias"), F.min("data").alias("de"), F.max("data").alias("ate"),
    F.sum(F.col("fl_sem_sol_direto").cast("int")).alias("dias_sem_sol_direto"),
).orderBy("cidade"))
