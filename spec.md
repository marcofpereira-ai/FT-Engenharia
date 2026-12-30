# Especificação Técnica de Arquitetura e Modelagem (Spec)

## 1. Visão geral

A solução de engenharia é um pipeline **medalhão** no Databricks, com:

- **Unity Catalog** para governança (catálogo → schema → volume/tabelas);
- **Delta Lake** para armazenamento transacional (ACID, time travel, `OPTIMIZE`);
- **Databricks Workflows** para orquestração das tarefas **Ingestão → Bronze → Silver → Gold**;
- **GitHub Actions** (ou execução local) como fallback externo quando a saída de internet
  do workspace for restrita; no workspace atual a Open-Meteo é acessível de dentro do
  Databricks (validado com HTTP 200) e a ingestão roda como notebook no próprio Workflow.

Defaults de destino:

```text
Catálogo : workspace
Schema   : pipeline_medallion
Volume   : landing_raw_volume
```

```text
+----------------------------------------------------------------------+
|                        UNITY CATALOG                                 |
|  workspace.pipeline_medallion                                        |
|    ├── Volume: landing_raw_volume                                    |
|    │      └── landing/entidade=<entidade>/ano=YYYY/mes=MM/dia=DD/    |
|    │                    extracao=<run_id>/<arquivo>.json             |
|    ├── Tabela Delta: bronze_localidades                              |
|    ├── Tabela Delta: bronze_clima_diario                             |
|    ├── Tabela Delta: silver_localidades                              |
|    ├── Tabela Delta: silver_clima_diario                             |
|    └── Tabela Delta: gold_resumo_meteorologico                       |
+----------------------------------------------------------------------+
```

> O agente Genie de Marketing é uma frente separada e consome as tabelas fornecidas
> pelo ambiente do curso em `workspace.subscription_demo` (ver seção 9).

---

## 2. Camada Landing (Volume do Unity Catalog)

- **Tecnologia:** Unity Catalog Volume (`landing_raw_volume`) com subdiretório
  `landing/`.
- **Formato:** JSON bruto (bytes exatamente como recebidos da API; sem reformatacão).
- **Entidades:** `localidades` (geocoding) e `clima_diario` (forecast), além de
  `_controle` (manifesto).
- **Estrutura de diretórios:**

```text
/Volumes/<catalogo>/<schema>/<volume>/landing/
  entidade=localidades/ano=YYYY/mes=MM/dia=DD/extracao=<run_id>/localidades_<slug>.json
  entidade=clima_diario/ano=YYYY/mes=MM/dia=DD/extracao=<run_id>/clima_<location_id>.json
  entidade=_controle/ano=YYYY/mes=MM/dia=DD/extracao=<run_id>/manifesto.json
```

- `ano/mes/dia` refere-se à data UTC da extração; `extracao=<run_id>` identifica a
  execução de ingestão.
- O nome do arquivo de forecast contém o `location_id` do geocoding
  (`clima_<location_id>.json`), que é extraído na Bronze para formar a chave
  estrangeira.
- O manifesto registra: `run_id`, período (`data_inicio`/`data_fim`), endpoints,
  variáveis diárias, totais (arquivos de localidades, arquivos de clima, bytes,
  falhas), lista de arquivos com `sha256`, tamanho, entidade, cidade solicitada/resolvida,
  `location_id`, fuso, status HTTP e lista de falhas.
- Em caso de falha em qualquer cidade, os arquivos já gravados são preservados, o
  manifesto registra as falhas e o Job **não** é disparado (exit code 1 no script).

### 2.1 Ingestão (`src/ingestao/00_landing_api_ingestion.py`)

- **Fonte:** Open-Meteo (sem chave de API).
  - Geocoding: `GET https://geocoding-api.open-meteo.com/v1/search`
    com `name`, `count=1`, `language=pt`, `format=json`, `countryCode=BR`.
  - Forecast: `GET https://api.open-meteo.com/v1/forecast` com coordenadas,
    `start_date`, `end_date`, `timezone` da cidade e as variáveis diárias
    `weather_code`, `temperature_2m_max`, `temperature_2m_min`,
    `temperature_2m_mean`, `precipitation_sum`, `rain_sum`,
    `precipitation_hours`, `wind_speed_10m_max`.
- **Resiliência:** timeout de conexão/leitura, sessão `requests` com `HTTPAdapter`
  e `urllib3.Retry` (total/connect/read/status = 5 por padrão, `backoff_factor=0.75`,
  status `429/500/502/503/504`, respeita `Retry-After`), validação de status HTTP,
  JSON, campos obrigatórios do geocoding e tamanho das séries diárias.
- **Recorte incremental:** janela de datas configurável (`--start-date/--end-date`;
  default últimos 7 dias completos) e lote de cidades (`--cities` ou
  `OPEN_METEO_CITIES`; default 18 cidades brasileiras). A API não possui paginação
  por cursor nesses endpoints.
- **Upload:** Files API (`PUT /api/2.0/fs/files/Volumes/...?overwrite=true`) com
  `Authorization: Bearer <PAT>`; modo local com `--local-dir` para testes.
- **Disparo do Job:** `POST /api/2.1/jobs/run-now` com `job_id`,
  `job_parameters={"run_id": "<run_id>"}` e `idempotency_token` derivado do `run_id`;
  só ocorre se o upload terminar sem falhas e `DATABRICKS_JOB_ID` estiver definido
  (e `--no-trigger` não for usado).

---

## 3. Camada Bronze (Delta Lake — ingestão fiel)

Implementada em `src/transformacao/01_bronze_layer.py`. Lê os JSONs novos do Volume
com `spark.read.option("multiLine", "true").schema(...)`, mantém a estrutura original
e adiciona metadados. O controle de idempotência é por `nome_arquivo_origem`.
As tabelas são criadas com `Delta` e recebem comentários no Unity Catalog.

### 3.1 `bronze_localidades`

- **Grão:** 1 linha por arquivo de resposta do geocoding (a resposta contém o array
  `results`).
- **Schema fiel:** `results` (array de structs) e `generationtime_ms`.

### 3.2 `bronze_clima_diario`

- **Grão:** 1 linha por arquivo de resposta do forecast.
- **Schema fiel:** campos de resposta (`latitude`, `longitude`, `generationtime_ms`,
  `utc_offset_seconds`, `timezone`, `timezone_abbreviation`, `elevation`,
  `daily_units`, `daily`) + `location_id` extraído do nome do arquivo.

### 3.3 Metadados de auditoria (ambas)

| Coluna | Tipo | Descrição |
|---|---|---|
| `nome_arquivo_origem` | `STRING` | Caminho normalizado do arquivo JSON no Volume. |
| `id_execucao` | `STRING` | Valor da partição `extracao=<run_id>`. |
| `data_extracao` | `DATE` | Data da partição `ano/mes/dia` da extração. |
| `data_carga_bronze` | `TIMESTAMP` | Timestamp UTC da gravação na Bronze. |

**Idempotência:** `MERGE INTO bronze_* USING staging ON nome_arquivo_origem ... WHEN NOT MATCHED THEN INSERT`. Arquivos já presentes não são reinseridos.

---

## 4. Camada Silver (Delta Lake — qualidade e upsert incremental)

Implementada em `src/transformacao/02_silver_layer.py`. Cada execução pode filtrar a
Bronze por `run_id` (widget `run_id`); sem `run_id`, processa toda a Bronze. O staging
é construído em SQL (views temporárias) e aplicado por `MERGE` nas tabelas Delta.

### 4.1 `silver_localidades`

- **Grão / chave:** `id_localidade` (PK).
- **Transformações:**
  - `LATERAL VIEW explode(results)` para transformar o array em linhas;
  - padronização de nomes/tipos: `id_localidade` BIGINT, latitude/longitude/elevação
    DOUBLE, população BIGINT, strings para nome/pais/UF/fuso;
  - filtro de nulos em `id`, `latitude`, `longitude`, `timezone`;
  - deduplicação por `ROW_NUMBER() OVER (PARTITION BY id_localidade ORDER BY data_carga_bronze DESC, data_extracao DESC, nome_arquivo_origem DESC)`;
  - `MERGE` por `id_localidade` (UPDATE SET todos os campos; INSERT quando novo);
  - `atualizado_em` = `current_timestamp()`.

### 4.2 `silver_clima_diario`

- **Grão / chave composta:** (`id_localidade`, `data`).
- **Transformações:**
  - `LATERAL VIEW posexplode(daily.time) t AS pos, data` para explodir a série diária;
  - acesso às demais séries por `element_at(<array>, t.pos + 1)` (1-based);
  - tipagem explícita: `data` DATE, `weather_code` INT, temperaturas/precipitação/
    horas/vento DOUBLE;
  - filtro de `location_id` nulo e `data` nula;
  - deduplicação por (`id_localidade`, `data`) com `ROW_NUMBER()` pela carga mais
    recente;
  - `MERGE` por `id_localidade` + `data` (UPDATE/INSERT);
  - `atualizado_em` = `current_timestamp()`.

> Valores ausentes de medição são preservados como `NULL` (não são convertidos em
> zero), evitando distorção de médias na Gold.

### 4.3 Qualidade, constraints e Time Travel

- **Constraints Delta (`CHECK`)** após o MERGE:
  - `silver_localidades`: latitude entre -90 e 90; longitude entre -180 e 180.
  - `silver_clima_diario`: coordenadas de grade dentro dos limites; precipitação não
    negativa; horas de precipitação entre 0 e 24; temperaturas entre -90 e 70 °C.
- **Validação de unicidade:** contagem de chaves duplicadas após o MERGE; se maior que
  zero, o pipeline falha explicitamente.
- **Time Travel:** `DESCRIBE HISTORY` e `SELECT ... VERSION AS OF <versão anterior>`
  demonstrados no notebook após as operações de atualização.
- **Parâmetros:** `run_id` (extração específica) e `modo_carga`
  (`incremental`/`completo`); no modo `completo` o filtro por `run_id` é ignorado.

---

## 5. Camada Gold (Delta Lake — modelo dimensional, métricas e governança)

Implementada em `src/transformacao/03_gold_layer.py`. A camada evolui para um modelo
dimensional em estrela + mart analítico:

| Tabela | Papel | Grão / chave |
|---|---|---|
| `gold_dim_localidade` | Dimensão | `id_localidade` |
| `gold_dim_tempo` | Dimensão de calendário contínuo | `data` |
| `gold_fato_clima_diario` | Fato diário | `id_localidade`, `data` |
| `gold_resumo_meteorologico` | Mart agregado mensal | `fuso_horario`, `ano`, `mes` |

### 5.1 Métricas e perguntas de negócio

O mart `gold_resumo_meteorologico` agrega a Silver por fuso/ano/mês e adiciona:

- `amplitude_termica_c` = maior máxima menos a menor mínima do grupo;
- `precipitacao_acumulada_ano_mm` = soma acumulada mensal no ano por fuso (window);
- `temperatura_media_movel_3m_c` = média móvel de 3 meses por fuso;
- `rank_precipitacao_mes` e `rank_temperatura_media_mes` = rankings entre fusos no
  mesmo ano/mês;
- `precipitacao_total_mm`, `precipitacao_media_diaria_mm`,
  `velocidade_media_vento_kmh`, `latitude_media`, `longitude_media`,
  `data_ultima_observacao`, `ultima_atualizacao`.

**Quatro perguntas de negócio atendidas:**

1. Quais fusos horários apresentam maior precipitação total e média diária em cada mês?
2. Como a temperatura média, máxima e mínima evolui por fuso ao longo dos meses?
3. Quais fusos/localidades têm maior amplitude térmica e vento médio?
4. Quais meses/fusos concentram mais precipitação acumulada no ano e mais horas de
   precipitação (via `gold_fato_clima_diario`)?

### 5.2 Governança, manutenção e Time Travel

- **Idempotência:** as quatro tabelas são recalculadas a partir da Silver
  (`CREATE OR REPLACE TABLE`), sem duplicar dados.
- **Delta Lake:** `OPTIMIZE` nas tabelas fato/resumo (widget
  `executar_manutencao`, default `true`); `VACUUM ... RETAIN 168 HOURS` é opt-in
  (`executar_vacuum`, default `false`); propriedades de retenção
  (`delta.deletedFileRetentionDuration=7 days`,
  `delta.logRetentionDuration=30 days`) são configuradas por tabela.
- **Time Travel:** os notebooks Silver e Gold executam `DESCRIBE HISTORY` e
  consultam `VERSION AS OF` a versão anterior quando existe; o histórico fica
  disponível para auditoria.
- **Governança:** `COMMENT` em todas as tabelas e colunas principais via
  `ALTER TABLE ... ALTER COLUMN ... COMMENT` no Unity Catalog.

---

## 6. Ingestão no Workflow e fallback externo

### 6.1 Modo oficial: notebook Python como primeira tarefa

`src/ingestao/00_landing_api_ingestion.py` é um notebook Python parametrizado por
widgets (`catalogo`, `schema`, `volume`, `landing_prefix`, `cities`, `start_date`,
`end_date`, `run_id`, `executar_ingestao`). No Job `FT03_Pipeline_Medallion_OpenMeteo`, a tarefa
`00_Landing_Ingestion` consulta a Open-Meteo via HTTPS, grava o JSON bruto e o
manifesto diretamente no Volume UC (`dbutils.fs.put`, com fallback de escrita Python)
e retorna sucesso antes de `01_Bronze_Layer`. DAG validado em 30/12/2026:
`00_Landing_Ingestion → 01_Bronze_Layer → 02_Silver_Layer → 03_Gold_Layer`
(run `654808806491368`, `SUCCESS`; também acionado pelo GitHub Actions no run
`864764909286386`, `SUCCESS`).

Com `executar_ingestao=false`, o notebook valida os parâmetros e retorna sem gravar
dados; esse modo é usado quando a Landing já foi enviada pelo fallback externo.

### 6.2 Agendamento no GitHub Actions e fallback Files API

O workflow `.github/workflows/ingestao_api.yml` é o agendador externo do pipeline:

1. **Gatilhos:** `schedule` diário (`0 9 * * *`, 09:00 UTC) e `workflow_dispatch`
   com `mode`, `start_date`, `end_date` e `trigger_job`.
2. **`mode=trigger` (padrão e agendado):** executa
   `scripts/trigger_databricks_job.py`, que chama `POST /api/2.1/jobs/run-now` no Job
   oficial com `run_id = gh-<GITHUB_RUN_ID>-<GITHUB_RUN_ATTEMPT>` e aguarda o run
   terminar. Nenhuma ingestão ocorre no runner; a tarefa 00 executa a ingestão no
   Databricks.
3. **`mode=external` (fallback manual):** o runner executa o script de ingestão com
   `--no-trigger`, envia arquivos e manifesto ao Volume via Files API, depois dispara
   o Job com `--executar-ingestao false --wait`; a tarefa 00 valida e retorna.
4. **Segredos:** `DATABRICKS_HOST`, `DATABRICKS_TOKEN` e `DATABRICKS_JOB_ID` em
   GitHub Secrets; catálogo/schema/volume podem ser definidos em GitHub Variables.
   Nenhum segredo é escrito em log ou no repositório.

Validado em 30/12/2026: `mode=trigger` (GitHub run `52838322853` → Databricks
`864764909286386`) e `mode=external` (GitHub run `52839978481` → Databricks
`567045615662366`, com `executar_ingestao=false`), ambos `SUCCESS` nas 4 tarefas.
Cada execução adiciona uma extração na Landing/Bronze; Silver faz `MERGE` por chave
natural (18/126) e Gold recalcula (18/7/126/12). Use o fallback somente se o workspace
bloquear a saída HTTPS para a API.

---

## 7. Orquestração e parametrização (Databricks Workflows)

- **Job sugerido:** `FT03_Pipeline_Medallion_OpenMeteo`.
- **Parâmetros de Job:** `run_id` (default vazio) e `executar_ingestao` (default `true`).
- **Tarefas (serverless):**

| Tarefa | Notebook | Depende de | Base parameters |
|---|---|---|---|
| `00_Landing_Ingestion` | `src/ingestao/00_landing_api_ingestion.py` | — | `run_id={{job.parameters.run_id}}`, `executar_ingestao={{job.parameters.executar_ingestao}}`, `catalogo/schema/volume` |
| `01_Bronze_Layer` | `src/transformacao/01_bronze_layer.py` | `00_Landing_Ingestion` | `run_id={{job.parameters.run_id}}` |
| `02_Silver_Layer` | `src/transformacao/02_silver_layer.py` | `01_Bronze_Layer` | `run_id={{job.parameters.run_id}}` |
| `03_Gold_Layer` | `src/transformacao/03_gold_layer.py` | `02_Silver_Layer` | — |

- **Widgets aceitos pelos notebooks:** `catalogo` (default `workspace`),
  `schema` (default `pipeline_medallion`), `volume` (default `landing_raw_volume`),
  `run_id` (default vazio), `landing_base_path` (default
  `/Volumes/<catalogo>/<schema>/<volume>/landing`), `modo_carga`
  (`incremental`/`completo`), `executar_manutencao` (`true`/`false`) e
  `executar_vacuum` (`true`/`false`), além de `executar_ingestao` (`true`/`false`) no
  notebook de Landing.
- **Reprocessamento:** rode o Job com `run_id` específico para reprocessar apenas uma
  extração, ou vazio para considerar todos os arquivos novos/toda a Bronze. Como
  Silver e Bronze usam `MERGE` por chave/arquivo, reexecuções são seguras.
- **Fallback local:** os notebooks detectam ausência de `dbutils`/`spark` e criam uma
  `SparkSession` local com extensão Delta; widgets caem para variáveis de ambiente
  (`DATABRICKS_CATALOG`, `DATABRICKS_SCHEMA`, `DATABRICKS_VOLUME`, `RUN_ID`,
  `LANDING_BASE_PATH`).

---

## 8. Dicionário de dados

### 8.1 Bronze — metadados comuns

| Coluna | Tipo | Descrição |
|---|---|---|
| `nome_arquivo_origem` | STRING | Caminho do arquivo JSON bruto. |
| `id_execucao` | STRING | Identificador da execução (`extracao=<run_id>`). |
| `data_extracao` | DATE | Data da partição de extração. |
| `data_carga_bronze` | TIMESTAMP | Timestamp UTC de gravação na Bronze. |

### 8.2 Silver `silver_localidades`

| Coluna | Tipo | Descrição |
|---|---|---|
| `id_localidade` | BIGINT | PK; id da localidade no geocoding Open-Meteo. |
| `nome_localidade` | STRING | Nome da localidade. |
| `pais` | STRING | Nome do país. |
| `sigla_pais` | STRING | Sigla ISO do país. |
| `estado_uf` | STRING | UF/região administrativa (`admin1`). |
| `latitude` | DOUBLE | Latitude em graus decimais. |
| `longitude` | DOUBLE | Longitude em graus decimais. |
| `elevacao_m` | DOUBLE | Elevação em metros. |
| `fuso_horario` | STRING | Fuso horário IANA. |
| `populacao` | BIGINT | População estimada pela fonte. |
| `id_execucao` | STRING | Execução que originou o registro atual. |
| `data_extracao` | DATE | Data da partição de extração. |
| `data_carga_bronze` | TIMESTAMP | Timestamp da carga na Bronze. |
| `nome_arquivo_origem` | STRING | Arquivo de origem. |
| `atualizado_em` | TIMESTAMP | Timestamp UTC do último MERGE. |

### 8.3 Silver `silver_clima_diario`

| Coluna | Tipo | Descrição |
|---|---|---|
| `id_localidade` | BIGINT | FK para `silver_localidades`; chave composta com `data`. |
| `data` | DATE | Data local da observação/previsão. |
| `fuso_horario` | STRING | Fuso horário IANA retornado pelo forecast. |
| `latitude_grade` | DOUBLE | Latitude do centroide da grade do modelo. |
| `longitude_grade` | DOUBLE | Longitude do centroide da grade do modelo. |
| `codigo_tempo` | INT | Código WMO do tempo (`weather_code`). |
| `temperatura_maxima_c` | DOUBLE | Temperatura máxima diária (°C). |
| `temperatura_minima_c` | DOUBLE | Temperatura mínima diária (°C). |
| `temperatura_media_c` | DOUBLE | Temperatura média diária (°C). |
| `precipitacao_total_mm` | DOUBLE | Precipitação total diária (mm). |
| `chuva_mm` | DOUBLE | Chuva diária (mm). |
| `horas_precipitacao` | DOUBLE | Horas com precipitação no dia. |
| `velocidade_vento_max_kmh` | DOUBLE | Velocidade máxima do vento a 10 m (km/h). |
| `id_execucao` | STRING | Execução que originou o registro atual. |
| `data_extracao` | DATE | Data da partição de extração. |
| `data_carga_bronze` | TIMESTAMP | Timestamp da carga na Bronze. |
| `nome_arquivo_origem` | STRING | Arquivo de origem. |
| `atualizado_em` | TIMESTAMP | Timestamp UTC do último MERGE. |

### 8.4 Gold `gold_resumo_meteorologico`

| Coluna | Tipo | Descrição |
|---|---|---|
| `fuso_horario` | STRING | Fuso horário IANA agregado. |
| `ano` | INT | Ano da observação. |
| `mes` | INT | Mês da observação (1–12). |
| `total_registros` | BIGINT | Quantidade de registros diários agregados. |
| `qtd_localidades` | BIGINT | Quantidade de localidades distintas no grupo. |
| `temperatura_media_c` | DOUBLE | Média das temperaturas médias diárias (°C). |
| `temperatura_maxima_c` | DOUBLE | Maior temperatura máxima diária (°C). |
| `temperatura_minima_c` | DOUBLE | Menor temperatura mínima diária (°C). |
| `amplitude_termica_c` | DOUBLE | Amplitude entre a maior máxima e a menor mínima do grupo (°C). |
| `precipitacao_total_mm` | DOUBLE | Soma da precipitação diária (mm). |
| `precipitacao_media_diaria_mm` | DOUBLE | Média diária de precipitação (mm). |
| `velocidade_media_vento_kmh` | DOUBLE | Média das velocidades máximas diárias do vento (km/h). |
| `latitude_media` | DOUBLE | Média das latitudes das localidades do grupo. |
| `longitude_media` | DOUBLE | Média das longitudes das localidades do grupo. |
| `data_ultima_observacao` | DATE | Data mais recente do grupo. |
| `ultima_atualizacao` | TIMESTAMP | Último processamento Silver que originou o grupo. |
| `precipitacao_acumulada_ano_mm` | DOUBLE | Soma acumulada mensal da precipitação no ano, por fuso. |
| `temperatura_media_movel_3m_c` | DOUBLE | Média móvel de 3 meses da temperatura média mensal, por fuso. |
| `rank_precipitacao_mes` | BIGINT | Ranking (1 = maior) da precipitação mensal entre fusos no ano/mês. |
| `rank_temperatura_media_mes` | BIGINT | Ranking (1 = maior) da temperatura média mensal entre fusos no ano/mês. |
| `atualizado_em` | TIMESTAMP | Timestamp UTC do recálculo da Gold. |

### 8.5 Gold `gold_dim_localidade`

Colunas: `id_localidade` (PK), `nome_localidade`, `pais`, `sigla_pais`, `estado_uf`,
`latitude`, `longitude`, `elevacao_m`, `fuso_horario`, `populacao`, `atualizado_em`.

### 8.6 Gold `gold_dim_tempo`

Colunas: `data` (PK), `ano`, `mes`, `dia`, `trimestre`, `semana_ano`, `dia_semana`.
O calendário é contínuo entre a menor e a maior data observada na Silver.

### 8.7 Gold `gold_fato_clima_diario`

Colunas: `id_localidade` (FK `gold_dim_localidade`), `data` (FK `gold_dim_tempo`),
`fuso_horario`, `codigo_tempo`, `temperatura_maxima_c`, `temperatura_minima_c`,
`temperatura_media_c`, `amplitude_termica_c`, `precipitacao_total_mm`, `chuva_mm`,
`horas_precipitacao`, `velocidade_vento_max_kmh`, `atualizado_em`.

---

## 9. Ativos do Agente Genie (frente Marketing)

- Tabelas fornecidas pelo ambiente: `workspace.subscription_demo.campaigns`,
  `campaign_spend`, `customers_clean`, `subscriptions`, `invoices_clean`.
- Regras de negócio e instruções: `agents.md` e
  `prompts/marketing_genie_prompts.md` (data limite `2025-12-31`, clientes orgânicos,
  CAC, Return on Spend, Churn, CPL, agregação prévia antes do JOIN).
- Joins: `customers_clean/campaign_spend → campaigns` (N:1),
  `subscriptions → customers_clean` (1:1), `invoices_clean → customers_clean` (N:1).
- Trusted Asset: `src/app/04_marketing_agent_trusted_assets.sql` com CTEs
  `spend`, `acquired` e `revenue` agregadas por `campaign_id` antes do JOIN final.
- Benchmark e gabaritos das 5 perguntas: seção 7 de `prompts/marketing_genie_prompts.md`
  e tabela do README.

---

## 10. Segurança, qualidade e operação

- **Segredos:** PAT somente em GitHub Secrets/ambiente local (`.env` ignorado);
  nunca em código, notebooks ou logs. O script não imprime o token.
- **Governança:** nomenclatura `catalogo.schema.tabela` (Unity Catalog); tabelas e
  colunas principais comentadas; Volume organizado por entidade + partição temporal.
- **Confiabilidade:** retry/backoff, validação de payload, manifesto com hashes,
  falhas explícitas (exit 1 / Job não disparado), idempotência via MERGE.
- **Qualidade:** filtros de nulos nas chaves, deduplicação determinística, tipagem
  explícita, medidas numéricas com arredondamento na Gold.
- **Custos/performance:** compute serverless; `OPTIMIZE` na Gold; filtro por
  `run_id` evita reprocessar toda a Bronze/Silver a cada execução.
- **Limitações conhecidas:** Free Edition restringe rede/compute; Open-Meteo
  possui limites de uso e janela do forecast; `COMMENT ON TABLE` exige Unity Catalog
  (em execução local o script usa fallback quando possível).

---

## 11. Extras opcionais com dados da API (não exigidos pelo FT03)

- **Genie "Clima Brasil — Open-Meteo"** (Space ID
  `01f204922fb81dabbe2b268a0f07f171`): consome as quatro tabelas Gold
  (`gold_dim_localidade`, `gold_dim_tempo`, `gold_fato_clima_diario`,
  `gold_resumo_meteorologico`), com descrições/sinônimos, joins, instruções de período
  (`DATE'2026-12-29'`, sem `CURRENT_DATE`/`NOW`), medidas SQL e Trusted Asset. Benchmark
  de 5 perguntas executado em conversas novas e conferido por SQL na Gold; evidências em
  `docs/evidence/climate_genie_*`.
- **Dashboard AI/BI "Clima Brasil — Open-Meteo (Gold)"** (ID
  `01f204925e351cc4a89c7cb1c47bc8e5`): criado via Lakeview API sobre as tabelas Gold;
  4 datasets e 8 widgets (3 contadores, barras, linha, tabela de ranking e textos).
  `GET` confirma `lifecycle_state = ACTIVE`; a rota de publish retornou
  `404 ENDPOINT_NOT_FOUND` neste workspace. Evidências em
  `docs/evidence/climate_dashboard_*.json`.
- Ambos foram sugeridos na conversa de referência com o agente de IA (arquivo local em
  `.document/`, ignorado pelo Git) e são extras sobre os dados da API; não substituem
  os entregáveis oficiais do FT03.
- **Parquet staging/exportação** (`src/extras/05_parquet_staging_export.py`): notebook
  opcional fora do DAG oficial. `staging_clima` grava Parquet tabular da Bronze em
  `/Volumes/.../parquet_staging/clima_diario/` e pode registrar a Delta opcional
  `extra_parquet_staging_clima_diario`; `export_gold` exporta as quatro tabelas Gold
  para `/Volumes/.../parquet_export/<tabela>/`. Validado em 30/12/2026 nos runs
  `134678561362069` e `1071669251988702` (126 linhas no staging e export Gold 18/7/126/12).
