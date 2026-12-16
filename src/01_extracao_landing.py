# Databricks notebook source
# MAGIC %md
# MAGIC # 01 · Extração para a landing
# MAGIC
# MAGIC Chama a API **Open-Meteo Historical Weather** (`archive-api.open-meteo.com`, sem chave) para **uma cidade**
# MAGIC e grava a resposta JSON **crua, sem alteração** no volume `landing`, organizada em pastas por cidade:
# MAGIC
# MAGIC ```
# MAGIC /Volumes/<catalogo>/bronze/landing/open_meteo/cidade=<cidade>/<inicio>_<fim>_extraido_<yyyyMMddTHHmmss>.json
# MAGIC ```
# MAGIC
# MAGIC **O que li na documentação antes de escrever o código** (https://open-meteo.com/en/docs/historical-weather-api):
# MAGIC - Um pedido devolve o intervalo inteiro (`start_date` → `end_date`), **sem paginação**. Os dados diários vêm como
# MAGIC   arrays paralelos dentro de `daily` (`time`, `shortwave_radiation_sum`, ...).
# MAGIC - Datas no formato ISO `yyyy-MM-dd`; com `timezone=America/Sao_Paulo` o "dia" é o dia local.
# MAGIC - Limite de uso gratuito: 10.000 chamadas/dia. Este projeto faz 1 chamada por cidade por execução.
# MAGIC - A API não informa um "total" separado, então a **conferência** é: o número de dias que voltou tem que ser
# MAGIC   igual ao número de dias do intervalo pedido, sem datas repetidas.
# MAGIC
# MAGIC A fatia (`cidade`) vem do parâmetro. Lat/long ficam num dicionário fixo para a extração ser determinística.

# COMMAND ----------

dbutils.widgets.text("catalogo", "solar", "Catálogo")
dbutils.widgets.text("cidade", "fortaleza", "Cidade")
dbutils.widgets.text("data_inicio", "2023-01-01", "Data início")
dbutils.widgets.text("data_fim", "2025-12-31", "Data fim")

catalogo = dbutils.widgets.get("catalogo")
cidade = dbutils.widgets.get("cidade").strip().lower()
data_inicio = dbutils.widgets.get("data_inicio")
data_fim = dbutils.widgets.get("data_fim")

# COMMAND ----------

CIDADES = {
    "fortaleza":    {"latitude": -3.7319,  "longitude": -38.5267},
    "petrolina":    {"latitude": -9.3891,  "longitude": -40.5030},
    "brasilia":     {"latitude": -15.7939, "longitude": -47.8828},
    "sao_paulo":    {"latitude": -23.5505, "longitude": -46.6333},
    "porto_alegre": {"latitude": -30.0346, "longitude": -51.2177},
    "manaus":       {"latitude": -3.1190,  "longitude": -60.0217},
}
if cidade not in CIDADES:
    raise ValueError(f"Cidade '{cidade}' não cadastrada. Opções: {sorted(CIDADES)}")

VARIAVEIS_DIARIAS = [
    "temperature_2m_max",
    "temperature_2m_min",
    "precipitation_sum",
    "shortwave_radiation_sum",   # MJ/m² no dia -> base do potencial solar
    "sunshine_duration",         # segundos de sol direto no dia
]

# COMMAND ----------

import json, os, time
from datetime import date, datetime, timezone
import requests

params = {
    **CIDADES[cidade],
    "start_date": data_inicio,
    "end_date": data_fim,
    "daily": ",".join(VARIAVEIS_DIARIAS),
    "timezone": "America/Sao_Paulo",
}

resposta = None
for tentativa in range(1, 4):
    resposta = requests.get("https://archive-api.open-meteo.com/v1/archive", params=params, timeout=60)
    if resposta.status_code == 200:
        break
    print(f"Tentativa {tentativa}: HTTP {resposta.status_code} - {resposta.text[:200]}")
    time.sleep(5 * tentativa)
resposta.raise_for_status()
payload = resposta.json()

# COMMAND ----------

# MAGIC %md
# MAGIC ### Conferência landing x API
# MAGIC Dias esperados = dias do intervalo pedido. Dias recebidos = tamanho do array `daily.time`.

# COMMAND ----------

dias_esperados = (date.fromisoformat(data_fim) - date.fromisoformat(data_inicio)).days + 1
datas = payload["daily"]["time"]
dias_recebidos = len(datas)

print(f"Cidade: {cidade}")
print(f"Dias esperados (intervalo pedido): {dias_esperados}")
print(f"Dias recebidos da API:             {dias_recebidos}")
print(f"Datas distintas:                   {len(set(datas))}")

assert dias_recebidos == dias_esperados, "A API devolveu um número de dias diferente do intervalo pedido"
assert len(set(datas)) == dias_recebidos, "A API devolveu datas repetidas"
for variavel in VARIAVEIS_DIARIAS:
    assert len(payload["daily"][variavel]) == dias_recebidos, f"Array {variavel} com tamanho diferente de time"

# COMMAND ----------

extraido_em = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%S")
pasta = f"/Volumes/{catalogo}/bronze/landing/open_meteo/cidade={cidade}"
arquivo = f"{pasta}/{data_inicio}_{data_fim}_extraido_{extraido_em}.json"

os.makedirs(pasta, exist_ok=True)
with open(arquivo, "w", encoding="utf-8") as f:
    json.dump(payload, f, ensure_ascii=False)

# Conferência do que foi gravado: relê o arquivo e conta os dias de novo
with open(arquivo, encoding="utf-8") as f:
    dias_no_arquivo = len(json.load(f)["daily"]["time"])
assert dias_no_arquivo == dias_recebidos
print(f"Gravado: {arquivo} ({dias_no_arquivo} dias)")

# COMMAND ----------

display(dbutils.fs.ls(pasta))
