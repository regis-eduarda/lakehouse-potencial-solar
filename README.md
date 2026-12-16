# Lakehouse · Potencial solar de cidades brasileiras

Pipeline da API à Gold no **Databricks Free Edition**, com Unity Catalog, camadas bronze/silver/gold,
conferências entre camadas, MERGE idempotente e um Job descrito em `databricks.yml` (Databricks Asset Bundle).

## A API e a pergunta

- **API:** [Open-Meteo Historical Weather](https://open-meteo.com/en/docs/historical-weather-api) (`archive-api.open-meteo.com/v1/archive`), sem chave, resposta em JSON.
- **Pergunta de negócio:** *em qual cidade brasileira um sistema fotovoltaico gera mais energia, e como esse potencial varia ao longo do ano?*
- **Fatia (parâmetro da Bronze):** `cidade` — Fortaleza, Petrolina, Brasília, São Paulo, Porto Alegre e Manaus.
- **Volume:** 3 anos diários × 6 cidades = **6.576 linhas**, 6 chamadas por execução (limite gratuito: 10.000/dia).

O que a documentação da API diz e moldou o código: um pedido devolve o intervalo inteiro sem paginação;
os dados diários vêm como **arrays paralelos** dentro de `daily` (`time`, `shortwave_radiation_sum`, ...);
datas em ISO `yyyy-MM-dd`, no fuso pedido (`America/Sao_Paulo`). A API não informa um "total", então a
conferência da landing é a contagem do que veio contra o número de dias do intervalo pedido.

## Desenho das camadas

```
Open-Meteo API
   │  01_extracao_landing.py  (for_each por cidade)
   ▼
/Volumes/solar/bronze/landing/open_meteo/cidade=<cidade>/<inicio>_<fim>_extraido_<ts>.json   ← JSON cru
   │  02_bronze.py  (for_each por cidade, widget `cidade`)
   ▼
solar.bronze.open_meteo_diario      1 linha por cidade/dia/extração, nomes da API, append-only
   │  03_silver.py
   ▼
solar.silver.clima_diario           1 linha por cidade/dia, tipada, com contrato e data quality
   │  04_gold.py
   ▼
solar.gold.potencial_solar_mensal   cidade × ano × mês
solar.gold.ranking_potencial_solar  cidade × ano
```

| Notebook | O que faz |
|---|---|
| `src/00_setup_catalogo.py` | Catálogo `solar`, schemas `bronze`, `silver`, `gold` e volume `bronze.landing` |
| `src/01_extracao_landing.py` | Chama a API para uma cidade, confere os dias e grava o JSON cru numa pasta por cidade |
| `src/02_bronze.py` | Um notebook só, fatia `cidade` como widget; pasta e tabela saem do parâmetro. Só carrega arquivos que ainda não estão na Bronze |
| `src/03_silver.py` | `CREATE TABLE` com schema explícito e `COMMENT`, escopo, tipos, data quality, MERGE e conferência |
| `src/04_gold.py` | Duas Gold com `CREATE OR REPLACE` + `COMMENT`, e conferência da soma contra a Silver |

## Decisões

| Decisão | Escolha e porquê |
|---|---|
| **Grão da Silver** | 1 linha por **cidade × dia**. É o menor nível que a API entrega e o que a pergunta precisa. |
| **Chave** | `(cidade, data)`. A API não tem id; cidade + dia identifica a medição de forma estável. |
| **Versão** | A API **não tem campo de última atualização**. Critério: a versão é o **momento da extração** (`_extraido_em`, gravado no nome do arquivo da landing). A extração mais nova vence. O MERGE só atualiza quando a versão é mais nova **e** o conteúdo mudou (`hash_conteudo`, SHA-256 das medidas), para não reescrever 6.576 linhas iguais a cada execução — a Open-Meteo pode revisar dias recentes (reanálise ERA5), e aí o hash muda e a linha é atualizada. |
| **Escopo** | Só dias entre `data_inicio` e `data_fim` (padrão 2023-01-01 a 2025-12-31): três anos **fechados**, para que as médias anuais das cidades sejam comparáveis. O notebook mostra a contagem de linhas dentro e fora do escopo. |
| **Tipos** | `time` string → `data DATE`; radiação MJ/m² → kWh/m² (÷ 3,6), que é igual às horas de sol pleno (HSP); `sunshine_duration` segundos → horas. |
| **Bronze** | Append-only, um registro por cidade/dia/extração; idempotente por arquivo (anti-join em `_arquivo_origem`). Schema de leitura fixo para o Spark não inferir tipos diferentes entre arquivos. |

## Data quality (Silver)

Regras escritas depois de olhar o dado das 6 cidades (radiação entre 0,9 e 32,5 MJ/m², máximas entre 9,4 e 39 °C,
nenhum nulo, e 85 dias com `sunshine_duration = 0`).

| Regra | Ação | Linhas que violam |
|---|---|---|
| R1 chave `(cidade, data)` nula ou repetida numa mesma extração | **Job falha** | 0 |
| R2 radiação nula, negativa ou > 45 MJ/m² (acima do teto físico para o Brasil) | **sai da Silver** | 0 |
| R3 data no futuro | **sai da Silver** | 0 |
| R4 mínima > máxima ou temperatura fora de [-10, 50] °C | **fica com marca** `fl_temperatura_suspeita` | 0 |
| R5 dia sem nenhum sol direto (`sunshine_duration = 0`) | **fica com marca** `fl_sem_sol_direto` — é **dado bom**: a API só conta como sol o tempo com radiação direta > 120 W/m², e num dia encoberto ainda há radiação difusa (ex.: Fortaleza, 01/01/2024: 0 s de sol e 7,96 MJ/m²) | 85 |

Contagens do run de 15/12/2026. Os 85 dias da R5 por cidade: Porto Alegre 58, São Paulo 16, Fortaleza 5,
Manaus 3, Brasília 2, Petrolina 1 — as cidades do Sul/Sudeste concentram os dias totalmente encobertos.

## Conferências

| Onde | Conferência |
|---|---|
| Landing × API | dias recebidos (`len(daily.time)`) = dias do intervalo pedido, sem datas repetidas; o arquivo gravado é relido e recontado |
| Bronze × Landing | linhas inseridas = soma de `size(daily.time)` dos arquivos novos |
| Silver × Bronze | chaves distintas no escopo − removidas por R2/R3 = linhas da Silver no escopo |
| Gold × Silver | soma da radiação e número de dias das duas Gold = Silver |
| Idempotência | o notebook da Silver roda o MERGE **duas vezes**; o segundo tem que mexer em **0 linhas** (`assert`) |

## Resultado do run

Run `1016494751840143` (15/12/2026): 5 tasks com sucesso em 3m22s.

![Run do Job com todas as tasks verdes](docs/run_job.png)

| Conferência | Resultado |
|---|---|
| Landing × API | 1.096 dias esperados = 1.096 recebidos, em cada uma das 6 cidades |
| Bronze | 6.576 linhas, todas dentro do escopo, 0 fora |
| Silver × Bronze | 6.576 chaves distintas − 0 removidas = 6.576 linhas na Silver |
| 1º MERGE | 6.576 inseridas, 0 atualizadas |
| 2º MERGE | **0 linhas** mexidas |
| Gold × Silver | 36.035,2 kWh/m² e 6.576 dias nas três tabelas |

| Cidade | HSP média (kWh/m²/dia) | Geração estimada de 1 kWp (kWh/ano, PR 0,75) |
|---|---|---|
| Fortaleza | 6,11 | 1.675 |
| Petrolina | 5,93 | 1.625 |
| Brasília | 5,72 | 1.566 |
| Manaus | 5,38 | 1.474 |
| São Paulo | 5,08 | 1.391 |
| Porto Alegre | 4,66 | 1.277 |

**Resposta:** Fortaleza tem o maior potencial solar dos três anos — 1 kWp gera ~31% mais que em Porto Alegre.
O pico de Fortaleza é de setembro a novembro (6,8–6,9 kWh/m²/dia) e o vale de março a junho (~5,5), na estação de chuvas.

## O Job (`databricks.yml`)

- **Parâmetros do Job:** `catalogo`, `cidades` (lista JSON), `data_inicio`, `data_fim`.
- **Parâmetros de task:** `cidade: {{input}}` nas iterações de extração e Bronze; `performance_ratio` na Gold.
- **`depends_on`:** `setup_catalogo → extracao_landing → bronze → silver → gold`.
- Extração e Bronze usam `for_each_task` sobre `cidades`: o mesmo notebook roda uma vez por cidade.
- Sem cluster declarado: no Free Edition as tasks rodam em serverless.

### Como rodar

No workspace (Free Edition): abra a Git folder deste repositório → abra o `databricks.yml` → **Deploy** → **Run** no
job `pipeline_potencial_solar`.

Pela CLI:

```bash
databricks bundle validate
databricks bundle deploy -t dev
databricks bundle run -t dev pipeline_potencial_solar
```

## Segredos

A Open-Meteo não usa chave, então **não há nenhuma credencial neste repositório nem no histórico do git**.
O `.gitignore` bloqueia `.env`, `.databrickscfg` e a pasta `.databricks/` do bundle.

Pipeline executado no Databricks Free Edition (run 1016494751840143).

## Onde travou

- **Git no Windows:** o `git init` falhou na primeira pasta do projeto por causa do limite de tamanho de caminho do Windows (`Filename too long`). Resolvido com `core.longpaths = true`.
- **Login no Databricks Free Edition:** a primeira tentativa de login deu erro ("We've encountered an error logging you in"); funcionou na tentativa seguinte.
- **Commit pela Git folder:** para o Databricks conseguir fazer push no repositório, foi preciso instalar o app do Databricks no GitHub (Linked accounts → Configure in GitHub), liberando só este repositório.
