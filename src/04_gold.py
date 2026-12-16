# Databricks notebook source
# MAGIC %md
# MAGIC # 04 · Gold
# MAGIC
# MAGIC **Pergunta de negócio:** *em qual cidade brasileira um sistema fotovoltaico gera mais energia, e como esse
# MAGIC potencial varia ao longo do ano?*
# MAGIC
# MAGIC | Tabela | Pergunta que responde | Grão |
# MAGIC |---|---|---|
# MAGIC | `gold.potencial_solar_mensal` | Como o potencial solar de cada cidade varia mês a mês? (sazonalidade, meses fracos) | cidade x ano x mês |
# MAGIC | `gold.ranking_potencial_solar` | Qual cidade tem o maior potencial e quanto 1 kWp instalado geraria por ano? | cidade x ano |
# MAGIC
# MAGIC A radiação diária em kWh/m² é igual às **horas de sol pleno (HSP)**. Geração estimada de 1 kWp no ano =
# MAGIC HSP média × dias × *performance ratio* (perdas do sistema; parâmetro da task, padrão 0,75).

# COMMAND ----------

dbutils.widgets.text("catalogo", "solar", "Catálogo")
dbutils.widgets.text("performance_ratio", "0.75", "Performance ratio")

catalogo = dbutils.widgets.get("catalogo")
performance_ratio = float(dbutils.widgets.get("performance_ratio"))
assert 0 < performance_ratio <= 1, "performance_ratio deve estar entre 0 e 1"

silver = f"{catalogo}.silver.clima_diario"
gold_mensal = f"{catalogo}.gold.potencial_solar_mensal"
gold_ranking = f"{catalogo}.gold.ranking_potencial_solar"

def comentar_colunas(tabela, comentarios):
    for coluna, texto in comentarios.items():
        spark.sql(f"ALTER TABLE {tabela} ALTER COLUMN {coluna} COMMENT '{texto}'")

# COMMAND ----------

spark.sql(f"""
CREATE OR REPLACE TABLE {gold_mensal}
COMMENT 'Potencial solar mensal por cidade (Open-Meteo). Grão: cidade x ano x mês. Responde: como o potencial varia ao longo do ano?'
AS
SELECT
  cidade,
  year(data)                               AS ano,
  month(data)                              AS mes,
  count(*)                                 AS dias,
  sum(radiacao_kwh_m2)                     AS radiacao_total_kwh_m2,
  round(avg(radiacao_kwh_m2), 3)           AS hsp_media_dia,
  round(avg(horas_sol), 2)                 AS horas_sol_media_dia,
  round(sum(precipitacao_mm), 1)           AS precipitacao_total_mm,
  sum(cast(fl_sem_sol_direto AS INT))      AS dias_sem_sol_direto
FROM {silver}
GROUP BY cidade, year(data), month(data)
""")

comentar_colunas(gold_mensal, {
    "cidade": "Cidade (slug)",
    "ano": "Ano",
    "mes": "Mês (1-12)",
    "dias": "Dias com dado no mês",
    "radiacao_total_kwh_m2": "Radiação solar global acumulada no mês (kWh/m²)",
    "hsp_media_dia": "Horas de sol pleno médias por dia (kWh/m²/dia)",
    "horas_sol_media_dia": "Horas de sol direto médias por dia",
    "precipitacao_total_mm": "Chuva acumulada no mês (mm)",
    "dias_sem_sol_direto": "Dias do mês sem nenhum sol direto (fl_sem_sol_direto)",
})

# COMMAND ----------

spark.sql(f"""
CREATE OR REPLACE TABLE {gold_ranking}
COMMENT 'Ranking anual de potencial solar por cidade, com geração estimada de 1 kWp. Grão: cidade x ano. Responde: qual cidade gera mais?'
AS
WITH anual AS (
  SELECT
    cidade,
    year(data)            AS ano,
    count(*)              AS dias,
    sum(radiacao_kwh_m2)  AS radiacao_total_kwh_m2,
    avg(radiacao_kwh_m2)  AS hsp_media_dia
  FROM {silver}
  GROUP BY cidade, year(data)
)
SELECT
  cidade,
  ano,
  dias,
  radiacao_total_kwh_m2,
  round(hsp_media_dia, 3)                                   AS hsp_media_dia,
  round(hsp_media_dia * dias * {performance_ratio}, 1)      AS geracao_estimada_kwh_por_kwp,
  {performance_ratio}                                       AS performance_ratio,
  rank() OVER (PARTITION BY ano ORDER BY hsp_media_dia DESC) AS posicao_no_ano
FROM anual
""")

comentar_colunas(gold_ranking, {
    "cidade": "Cidade (slug)",
    "ano": "Ano",
    "dias": "Dias com dado no ano",
    "radiacao_total_kwh_m2": "Radiação solar global acumulada no ano (kWh/m²)",
    "hsp_media_dia": "Horas de sol pleno médias por dia (kWh/m²/dia)",
    "geracao_estimada_kwh_por_kwp": "Energia estimada gerada por 1 kWp instalado no ano (kWh) = HSP x dias x performance ratio",
    "performance_ratio": "Fator de perdas do sistema usado na estimativa (parâmetro da task)",
    "posicao_no_ano": "Posição da cidade no ano (1 = maior potencial)",
})

# COMMAND ----------

# MAGIC %md
# MAGIC ## Conferência Gold x Silver
# MAGIC A soma da radiação e o número de dias das duas Gold têm que bater com a Silver.

# COMMAND ----------

def totais(tabela, coluna_radiacao, coluna_dias):
    linha = spark.sql(f"SELECT sum({coluna_radiacao}) AS radiacao, sum({coluna_dias}) AS dias FROM {tabela}").first()
    return float(linha["radiacao"]), int(linha["dias"])

rad_silver, dias_silver = totais(silver, "radiacao_kwh_m2", "1")
rad_mensal, dias_mensal = totais(gold_mensal, "radiacao_total_kwh_m2", "dias")
rad_ranking, dias_ranking = totais(gold_ranking, "radiacao_total_kwh_m2", "dias")

display(spark.createDataFrame([
    ("silver.clima_diario", rad_silver, dias_silver),
    ("gold.potencial_solar_mensal", rad_mensal, dias_mensal),
    ("gold.ranking_potencial_solar", rad_ranking, dias_ranking),
], "tabela string, radiacao_total_kwh_m2 double, dias long"))

assert dias_mensal == dias_silver and dias_ranking == dias_silver, "Contagem de dias da Gold não bate com a Silver"
assert abs(rad_mensal - rad_silver) < 0.01 and abs(rad_ranking - rad_silver) < 0.01, "Soma da radiação da Gold não bate com a Silver"
print("Gold confere com a Silver.")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Resposta

# COMMAND ----------

display(spark.sql(f"""
SELECT cidade,
       round(avg(hsp_media_dia), 2)                AS hsp_media_dia,
       round(avg(geracao_estimada_kwh_por_kwp), 0) AS geracao_media_kwh_por_kwp_ano
FROM {gold_ranking}
GROUP BY cidade
ORDER BY hsp_media_dia DESC
"""))

# COMMAND ----------

display(spark.sql(f"""
SELECT cidade, mes, round(avg(hsp_media_dia), 2) AS hsp_media_dia
FROM {gold_mensal}
GROUP BY cidade, mes
ORDER BY cidade, mes
"""))
