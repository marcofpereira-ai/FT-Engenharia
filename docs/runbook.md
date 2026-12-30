# Pipeline de Engenharia de Dados Databricks & Agente Genie | Marketing Performance

> **Guia detalhado de execução e operação.** Para a visão geral do projeto, resultados,
> arquitetura e quick start, consulte o [`README.md`](../README.md).
> Para a comprovação passo a passo no Databricks, consulte o
> [`databricks/README.md`](../databricks/README.md).
> O bloco Marketing Genie é um **extra opcional** baseado em materiais complementares;
> os requisitos oficiais do FT03 são o pipeline medalhão, o Workflow e as evidências.

Documentação técnica completa e guia de execução da entrega **FT03 - Engenharia de Dados
no Databricks**. O repositório contempla duas frentes independentes:

1. **Pipeline Medalhão Meteorológico (API REST → Unity Catalog → Delta Lake):**
   ingestão da API pública **Open-Meteo** (geocoding + forecast diário), com Landing
   bruta em Volume do Unity Catalog, Bronze fiel com metadados, Silver tratada com
   `MERGE` incremental e Gold analítica documentada no Unity Catalog.
2. **Agente de IA Databricks Genie (Marketing Performance):** configuração e governança
   do agente que responde perguntas da equipe de marketing da Harbourlight usando as
   tabelas fornecidas em `workspace.subscription_demo` (`campaigns`,
   `campaign_spend`, `customers_clean`, `subscriptions` e `invoices_clean`).

> O pipeline meteorológico e o Genie de Marketing são frentes distintas: as cinco
> tabelas de marketing em `workspace.subscription_demo` já existem no ambiente do
> curso. O pipeline não as popula; ele constrói o case de engenharia de dados
> (FT03). A consulta de referência do Genie está em
> [`src/app/04_marketing_agent_trusted_assets.sql`](../src/app/04_marketing_agent_trusted_assets.sql).

---

## 1. Arquitetura

```mermaid
flowchart LR
  A["API Open-Meteo<br/>Geocoding + Forecast"] -->|"Notebook Python no Job<br/>(ou GitHub Actions fallback)"| B["Unity Catalog Volume<br/>Landing JSON bruto"]
  B --> C["Landing<br/>JSON bruto por entidade/ano/mês/dia/extração"]
  C --> D["Bronze Delta<br/>bronze_localidades + bronze_clima_diario"]
  D --> E["Silver Delta<br/>silver_localidades + silver_clima_diario<br/>(MERGE incremental)"]
  E --> F["Gold Delta<br/>gold_resumo_meteorologico<br/>comentários no Unity Catalog"]
  F --> G["BI / consumo analítico"]

  H["workspace.subscription_demo<br/>(tabelas do curso)"] --> I["Genie Agent<br/>Marketing Performance"]
  J["prompts/ + trusted asset SQL"] --> I
```

**Como a ingestão roda?** A Open-Meteo foi validada com HTTP 200 de dentro da
computação serverless deste workspace. A ingestão é um notebook Python parametrizado e
é a primeira tarefa do **Databricks Workflow** (`00_Landing_Ingestion`), gravando o JSON
bruto diretamente no Volume UC. O **GitHub Actions** (ou execução local) permanece como
agendador diário do Job oficial (`mode=trigger`) e mantém o fallback externo
(`mode=external`): envia os arquivos pela **Files API** e dispara o Job via
`POST /api/2.1/jobs/run-now`.

### Fluxo resumido

1. `00_landing_api_ingestion.py` consulta o geocoding e o forecast da Open-Meteo para
   cada cidade, grava o **payload bruto** (sem reescrever o JSON) em partições
   `entidade=.../ano=YYYY/mes=MM/dia=DD/extracao=<run_id>/` e gera um manifesto com
   hash SHA-256, tamanho, status HTTP e contagem de arquivos.
2. O volume é montado em
   `/Volumes/<catalogo>/<schema>/<volume>/landing/...` (defaults:
   `workspace.pipeline_medallion.landing_raw_volume`).
3. `01_bronze_layer.py` lê os arquivos novos (controle por `nome_arquivo_origem`),
   mantém o schema fiel da API e adiciona metadados de auditoria.
4. `02_silver_layer.py` explode arrays, tipa/limpa, remove duplicatas e aplica `MERGE`
   incremental por chave (`id_localidade` e `id_localidade + data`).
5. `03_gold_layer.py` constrói o modelo dimensional Gold (`gold_dim_localidade`,
   `gold_dim_tempo`, `gold_fato_clima_diario`) e o mart `gold_resumo_meteorologico`
   com métricas derivadas/rankings, documenta tudo no Unity Catalog, executa `OPTIMIZE`
   e demonstra Time Travel/retention.

---

## 2. Estrutura do repositório

```text
.
├── README.md                      # Documentação técnica completa e guia de execução
├── prd.md                         # Requisitos de Produto e Objetivos do Desafio
├── spec.md                        # Especificação Técnica de Arquitetura e Modelagem
├── agents.md                      # Governança e regras do Agente Genie
├── requirements.txt               # Dependências Python para execução local/CI-CD
├── requirements-dev.txt           # Qualidade/testes rápidos (pyflakes, pytest, sqlglot)
├── .gitignore                     # Filtro de arquivos temporários e credenciais
├── .env.example                   # Exemplo de variáveis de ambiente (sem segredos)
├── prompts/
│   └── marketing_genie_prompts.md # Prompts, regras de negócio, medidas e Trusted Asset
├── src/
│   ├── ingestao/
│   │   └── 00_landing_api_ingestion.py  # API REST -> Volume do Unity Catalog
│   ├── transformacao/
│   │   ├── 01_bronze_layer.py           # Ingestão fiel em Delta + metadados
│   │   ├── 02_silver_layer.py           # Limpeza, tipagem e MERGE incremental
│   │   └── 03_gold_layer.py             # Modelagem analítica Gold + comentários UC
│   └── app/
│       └── 04_marketing_agent_trusted_assets.sql  # Trusted Asset do Genie
├── .github/
│   └── workflows/
│       ├── ingestao_api.yml       # Carga agendada/Manual via GitHub Actions
│       └── ci.yml                 # Lint + testes rápidos em push/PR
└── tests/
    ├── test_landing.py             # Testes unitários/mocks da ingestão
    └── test_assets.py              # Layout, SQL, YAML e compilação
```

A pasta `.document/` é destinada aos PDFs e transcrições usados como base do desafio,
mas é **local e ignorada pelo Git**. O repositório versiona apenas o modelo
[`.document.exemplo/`](../.document.exemplo/README.md), sem conteúdo real.

---

## 3. Fonte de dados e modelagem

### 3.1 API escolhida: Open-Meteo

- **Geocoding:** `https://geocoding-api.open-meteo.com/v1/search`
  (`name`, `count=1`, `language=pt`, `countryCode=BR`). Resolve a cidade para
  `id`, latitude, longitude e fuso horário IANA.
- **Forecast diário:** `https://api.open-meteo.com/v1/forecast` com
  `start_date`, `end_date`, `timezone=<fuso da cidade>` e as variáveis:
  `weather_code`, `temperature_2m_max`, `temperature_2m_min`,
  `temperature_2m_mean`, `precipitation_sum`, `rain_sum`, `precipitation_hours`
  e `wind_speed_10m_max`.
- **Sem chave de API** e com múltiplas entidades/endpoints relacionados
  (localidade 1:N clima diário), atendendo ao requisito do desafio.
- **Cidades padrão:** 18 cidades brasileiras cobrindo os fusos usados no país
  (`America/Sao_Paulo`, `America/Bahia`, `America/Fortaleza`, `America/Recife`,
  `America/Belem`, `America/Manaus`, `America/Cuiaba`, `America/Campo_Grande`,
  `America/Rio_Branco`, `America/Boa_Vista`, `America/Porto_Velho`,
  `America/Noronha`).
- **Janela padrão:** últimos 7 dias completos (`end_date = ontem UTC`,
  `start_date = end_date - 6 dias`), configurável por `--start-date`/`--end-date`
  ou pelos inputs do `workflow_dispatch`.
- A API Open-Meteo não usa paginação por cursor nesses endpoints: o "recorte"
  incremental é feito pela **janela de datas** e pelo **lote de cidades**, e as
  séries diárias retornam completas em arrays.

### 3.2 Tabelas e grão

| Camada | Tabela | Grão / chave | Descrição |
|---|---|---|---|
| Landing | Volume (`landing/entidade=.../ano=.../mes=.../dia=.../extracao=<run_id>/`) | arquivo JSON | Resposta bruta de cada endpoint, preservada byte a byte. |
| Bronze | `bronze_localidades` | 1 linha por arquivo de geocoding | `results` (array) + `generationtime_ms` + metadados. |
| Bronze | `bronze_clima_diario` | 1 linha por arquivo de forecast | `daily` (arrays), `daily_units`, `timezone`, `location_id` + metadados. |
| Silver | `silver_localidades` | `id_localidade` (PK) | 1 linha por cidade/resultado do geocoding; dimensão limpa. |
| Silver | `silver_clima_diario` | `id_localidade`, `data` (PK composta) | 1 linha por cidade e dia; fato com métricas climáticas. |
| Gold | `gold_dim_localidade` | `id_localidade` | Dimensão de localidades (atributos geográficos e fuso). |
| Gold | `gold_dim_tempo` | `data` | Calendário contínuo no intervalo observado (ano/mês/dia/trimestre/semana). |
| Gold | `gold_fato_clima_diario` | `id_localidade`, `data` | Fato diário com amplitude térmica e métricas climáticas. |
| Gold | `gold_resumo_meteorologico` | `fuso_horario`, `ano`, `mes` | Mart mensal com métricas derivadas, acumulados e rankings. |

**Metadados de auditoria** (Bronze): `nome_arquivo_origem`, `id_execucao`,
`data_extracao`, `data_carga_bronze`. Na Silver é adicionado `atualizado_em`; na Gold
também há `atualizado_em`.

**Estratégia de idempotência:**

- Landing: cada execução tem um `run_id` único (`extracao=<run_id>`); o manifesto lista
  os arquivos e seus hashes.
- Bronze: `MERGE` por `nome_arquivo_origem` com `WHEN NOT MATCHED THEN INSERT` — um
  mesmo arquivo nunca é carregado duas vezes.
- Silver: `MERGE` por chave (`id_localidade`; `id_localidade + data`), com
  `ROW_NUMBER()` para manter o registro mais recente por `data_carga_bronze`.
- Gold: `CREATE OR REPLACE TABLE` a partir da Silver, recalculando os agregados de
  forma determinística.

### 3.3 Perguntas de negócio respondidas pela Gold

1. **Quais fusos horários apresentam maior precipitação total e média diária em cada
   mês?** → `precipitacao_total_mm`, `precipitacao_media_diaria_mm`,
   `rank_precipitacao_mes`.
2. **Como a temperatura média, máxima e mínima evolui por fuso ao longo dos meses?**
   → `temperatura_media_c`, `temperatura_maxima_c`, `temperatura_minima_c`,
   `temperatura_media_movel_3m_c`.
3. **Quais fusos/localidades têm maior amplitude térmica e vento médio?** →
   `amplitude_termica_c`, `velocidade_media_vento_kmh`.
4. **Quais meses/fusos concentram mais precipitação acumulada no ano e mais horas de
   precipitação?** → `precipitacao_acumulada_ano_mm` e `horas_precipitacao` no fato.

Além das métricas no mart, o fato + dimensões (`gold_fato_clima_diario`,
`gold_dim_localidade`, `gold_dim_tempo`) permitem análises por cidade, data e fuso.

O dicionário completo de colunas está em [`spec.md`](../spec.md).

---

## 4. Guia de execução

### 4.1 Pré-requisitos

- Workspace Databricks (Free Edition atende) com Unity Catalog.
- PyPI/internet local para instalar `requests` (ingestão) e, opcionalmente,
  `pyspark`/`delta-spark` para validação local.
- Para automação: repositório no GitHub e um **Personal Access Token (PAT)** do
  Databricks.

### 4.2 Criar schema e Volume no Unity Catalog

Execute no SQL Editor ou em um notebook do Databricks:

```sql
USE CATALOG workspace;

CREATE SCHEMA IF NOT EXISTS pipeline_medallion
  COMMENT 'Pipeline Medalhao Open-Meteo (FT03)';

CREATE VOLUME IF NOT EXISTS workspace.pipeline_medallion.landing_raw_volume
  COMMENT 'Landing de arquivos JSON brutos da API Open-Meteo';
```

> Os defaults do código são `workspace`, `pipeline_medallion` e
> `landing_raw_volume`. Para usar outro catálogo/schema/volume, informe
> `--catalog/--schema/--volume` na ingestão e ajuste os widgets/parâmetros das
> tarefas (`catalogo`, `schema`, `volume`).

### 4.3 Testar a ingestão localmente (sem Databricks)

```bash
python -m pip install "requests>=2.31.0" "urllib3>=2.0.0"
python src/ingestao/00_landing_api_ingestion.py \
  --local-dir ./landing_local \
  --cities "Sao Paulo,Manaus,Recife" \
  --start-date 2026-12-20 --end-date 2026-12-28 \
  --run-id teste-local
```

Os arquivos são gravados em `landing_local/entidade=.../ano=.../mes=.../dia=.../extracao=teste-local/`.
Sem `--local-dir`, o script exige `DATABRICKS_HOST` e `DATABRICKS_TOKEN` e grava no
Volume via Files API.

### 4.4 Enviar ao Volume e disparar o Job manualmente

Use `.env.example` como referência: copie para `.env` (o script carrega esse arquivo
automaticamente quando executado na raiz do projeto) ou exporte as variáveis no shell:

```bash
export DATABRICKS_HOST="https://<seu-workspace>.cloud.databricks.com"
export DATABRICKS_TOKEN="<PAT>"
export DATABRICKS_JOB_ID="<id-do-job>"
export DATABRICKS_CATALOG="workspace"
export DATABRICKS_SCHEMA="pipeline_medallion"
export DATABRICKS_VOLUME="landing_raw_volume"

python src/ingestao/00_landing_api_ingestion.py
```

No PowerShell use `$env:DATABRICKS_HOST = "..."` etc. O script:

- aplica retry com backoff para `429/5xx` e timeout configurável;
- valida status HTTP e o conteúdo JSON;
- grava o payload bruto em
  `/Volumes/<catalogo>/<schema>/<volume>/landing/entidade=.../ano=.../mes=.../dia=.../extracao=<run_id>/`;
- grava `entidade=_controle/.../manifesto.json` com inventário/hashes;
- se `DATABRICKS_JOB_ID` estiver definido (e `--no-trigger` não for usado), dispara o
  Job via `POST /api/2.1/jobs/run-now` com o parâmetro `run_id` e
  `executar_ingestao=false`; nesse caso a tarefa 00 do Job apenas valida e retorna.

Flags úteis: `--cities`, `--start-date`, `--end-date`, `--run-id`, `--no-trigger`,
`--local-dir`, `--request-pause`, `--max-retries`, `--timeout`.

### 4.5 Atualização agendada via GitHub Actions

O workflow [`.github/workflows/ingestao_api.yml`](../.github/workflows/ingestao_api.yml)
roda **diariamente às 09:00 UTC** (06:00 de Brasília) e também por
`workflow_dispatch` com `mode`, `start_date`, `end_date` e `trigger_job`.

Configure em **Settings → Secrets and variables → Actions**:

| Tipo | Nome | Descrição |
|---|---|---|
| Secret | `DATABRICKS_HOST` | URL do workspace, sem barra final. |
| Secret | `DATABRICKS_TOKEN` | PAT do Databricks. |
| Secret | `DATABRICKS_JOB_ID` | ID do Job oficial de 4 tarefas (`1071736327139564` neste workspace). |
| Variable (opcional) | `DATABRICKS_CATALOG` | Default `workspace`. |
| Variable (opcional) | `DATABRICKS_SCHEMA` | Default `pipeline_medallion`. |
| Variable (opcional) | `DATABRICKS_VOLUME` | Default `landing_raw_volume`. |

Neste repositório os três secrets já estão cadastrados; os valores ficam apenas no
GitHub e não são versionados. Modos de execução:

- **`mode=trigger` (padrão e agendado):** o workflow chama
[`scripts/trigger_databricks_job.py`](../scripts/trigger_databricks_job.py), que faz
  `POST /api/2.1/jobs/run-now` no Job oficial com
  `run_id = gh-<GITHUB_RUN_ID>-<GITHUB_RUN_ATTEMPT>` e **aguarda o run terminar**.
  A ingestão acontece na tarefa `00_Landing_Ingestion`, dentro do Databricks.
- **`mode=external` (fallback manual):** o runner do GitHub executa a ingestão
  Open-Meteo, envia os arquivos brutos e o manifesto pela Files API (`--no-trigger`) e
  depois chama o acionador com `--executar-ingestao false --wait`, disparando o mesmo
  Job com a tarefa 00 em modo apenas de validação. Use se a saída de rede do workspace
  bloquear a API. `trigger_job=false` faz só o upload.

**Validação realizada em 30/12/2026:**

- `mode=trigger`: GitHub Actions run
  [`52838322853`](https://github.com/marcofpereira-ai/FT-Engenharia/actions/runs/52838322853)
  → Databricks Job run
  [`864764909286386`](https://dbc-c1ca6c1b-bbc0.cloud.databricks.com/?o=7474659957537705#job/1071736327139564/run/864764909286386)
  `SUCCESS` nas 4 tarefas, com `run_id=gh-52838322853-1`.
- `mode=external`: GitHub Actions run
  [`52839978481`](https://github.com/marcofpereira-ai/FT-Engenharia/actions/runs/52839978481)
  → Databricks Job run
  [`567045615662366`](https://dbc-c1ca6c1b-bbc0.cloud.databricks.com/?o=7474659957537705#job/1071736327139564/run/567045615662366)
  `SUCCESS` nas 4 tarefas, com `run_id=gh-52839978481-1` e
  `executar_ingestao=false`; a ingestão externa enviou 18 arquivos de localidades,
  18 de clima e o manifesto, sem falhas.

Cada execução cria uma nova extração em Landing/Bronze (o Bronze atual tem 72/72
linhas, 4 extrações); a Silver mantém 18/126 pelo `MERGE` por chave natural e a Gold
recalcula 18/7/126/12. Agendamentos do GitHub podem atrasar e são desativados após
60 dias sem atividade no repositório. Evidências em
[`docs/evidence/README.md`](evidence/README.md).

### 4.6 Importar os notebooks e criar o Databricks Job

1. No Databricks, importe o repositório como **Git folder** (Workspace → Create → Git
   folder / Repos) ou importe os notebooks de `src/ingestao/` e `src/transformacao/`.
2. Crie um Job (Workflows) com o nome `FT03_Pipeline_Medallion_OpenMeteo`.
3. Em **Job parameters**, declare `run_id` com default vazio e `executar_ingestao` com
   default `true`.
4. Crie as tarefas **na ordem**, usando computação serverless:

   | Tarefa | Notebook | Depende de | Parâmetros da tarefa (`Base parameters`) |
   |---|---|---|---|
   | `00_Landing_Ingestion` | `src/ingestao/00_landing_api_ingestion.py` | — | `run_id` = `{{job.parameters.run_id}}`, `executar_ingestao` = `{{job.parameters.executar_ingestao}}`, `catalogo`/`schema`/`volume` |
   | `01_Bronze_Layer` | `src/transformacao/01_bronze_layer.py` | `00_Landing_Ingestion` | `run_id` = `{{job.parameters.run_id}}`, `modo_carga` = `incremental` |
   | `02_Silver_Layer` | `src/transformacao/02_silver_layer.py` | `01_Bronze_Layer` | `run_id` = `{{job.parameters.run_id}}`, `modo_carga` = `incremental` |
   | `03_Gold_Layer` | `src/transformacao/03_gold_layer.py` | `02_Silver_Layer` | `executar_manutencao` = `true`, `executar_vacuum` = `false` |

   Se usar catálogo/schema/volume diferentes dos defaults, adicione os parâmetros
   `catalogo`, `schema`, `volume` nas tarefas (os notebooks leem widgets).
   Com `executar_ingestao=false`, a tarefa 00 apenas valida os parâmetros e retorna;
   é o modo usado pelo fallback externo após o upload pela Files API.
5. **Validação:** `run_id` vazio no Job faz a Bronze processar todos os arquivos ainda
   não carregados do Volume e a Silver processar toda a Bronze (idempotente). Quando
   o Job é disparado pelo GitHub Actions, `run_id` restringe Bronze/Silver à extração
   daquela execução; a Gold sempre recalcula a partir de toda a Silver.

   No Bronze/Silver, `modo_carga=incremental` usa o `run_id` para filtrar a extração;
   `modo_carga=completo` ignora o filtro e reprocessa todas as extrações presentes na
   Bronze (o `MERGE` continua idempotente). Na Gold, `executar_manutencao=true` executa
   `OPTIMIZE` nas tabelas fato/resumo e `executar_vacuum=true` é opt-in (executa
   `VACUUM ... RETAIN 168 HOURS`, preservando 7 dias de Time Travel).

### 4.7 Executar e verificar as camadas

Rode o Job manualmente (ou aguarde o workflow). Depois valide no Databricks:

```sql
-- Contagens por camada
SELECT 'bronze_localidades' AS tabela, COUNT(*) AS linhas
FROM workspace.pipeline_medallion.bronze_localidades
UNION ALL
SELECT 'bronze_clima_diario', COUNT(*)
FROM workspace.pipeline_medallion.bronze_clima_diario
UNION ALL
SELECT 'silver_localidades', COUNT(*)
FROM workspace.pipeline_medallion.silver_localidades
UNION ALL
SELECT 'silver_clima_diario', COUNT(*)
FROM workspace.pipeline_medallion.silver_clima_diario
UNION ALL
SELECT 'gold_dim_localidade', COUNT(*)
FROM workspace.pipeline_medallion.gold_dim_localidade
UNION ALL
SELECT 'gold_dim_tempo', COUNT(*)
FROM workspace.pipeline_medallion.gold_dim_tempo
UNION ALL
SELECT 'gold_fato_clima_diario', COUNT(*)
FROM workspace.pipeline_medallion.gold_fato_clima_diario
UNION ALL
SELECT 'gold_resumo_meteorologico', COUNT(*)
FROM workspace.pipeline_medallion.gold_resumo_meteorologico;

-- Amostra analítica
SELECT *
FROM workspace.pipeline_medallion.gold_resumo_meteorologico
ORDER BY ano DESC, mes DESC, fuso_horario
LIMIT 20;

-- Versões/auditoria Delta
DESCRIBE HISTORY workspace.pipeline_medallion.gold_resumo_meteorologico;
DESCRIBE HISTORY workspace.pipeline_medallion.silver_clima_diario;

-- Time Travel (exemplo: consultar a versão imediatamente anterior)
SELECT COUNT(*)
FROM workspace.pipeline_medallion.silver_clima_diario VERSION AS OF 0;

-- Constraints de qualidade aplicadas na Silver
SHOW TBLPROPERTIES workspace.pipeline_medallion.silver_clima_diario;

-- Comentários no Unity Catalog
DESCRIBE TABLE EXTENDED workspace.pipeline_medallion.gold_resumo_meteorologico;
```

Para as **evidências do desafio**, capture: (a) o DAG do Job com as quatro tarefas em
verde; (b) execuções concluídas com sucesso; (c) as tabelas das camadas Bronze,
Silver e Gold visíveis no Unity Catalog; (d) o resultado das consultas acima e (e) `COMMENT`/colunas
documentadas. A execução real desta entrega está exportada em
[`docs/evidence/README.md`](evidence/README.md) (configuração do Job, run de
sucesso, saídas das tarefas e comentários do Unity Catalog).

### 4.8 Validação local e no Databricks

- **Testes rápidos:** 22 testes passando (`pytest`) + `pyflakes` limpo; validam ingestão
  (slug, `.env`, URL da Files API, payload do `run-now`), layout, SQL do Trusted Asset
  (`sqlglot`), YAML dos workflows e compilação dos fontes.
- **Ingestão real Open-Meteo:** duas extrações locais com 4 cidades
  (`Sao Paulo`, `Manaus`, `Recife`, `Fernando de Noronha`), gerando 8 arquivos brutos
  + manifesto por execução, sem falhas.
- **Fluxo Spark/Delta local (baseline):** a execução local anterior à evolução sênior
  validou o fluxo `bronze 4/4 → silver 4/36 → gold 4`, a carga incremental sobreposta
  (`bronze 8/8 → silver 4/40 → gold 4`) e a idempotência em reexecuções, além do caso
  `run_id` vazio.
- **Execução real no Databricks (30/12/2026):** Job
  `FT03_Pipeline_Medallion_OpenMeteo` (ID `1071736327139564`), run
  `654808806491368` **SUCCESS** nas quatro tarefas (Ingestão → Bronze → Silver → Gold). Resultado:
  `bronze_localidades=18`, `bronze_clima_diario=18`,
  `silver_localidades=18`, `silver_clima_diario=126`,
  `gold_dim_localidade=18`, `gold_dim_tempo=7`,
  `gold_fato_clima_diario=126`, `gold_resumo_meteorologico=12`.
  Constraints, unicidade de chaves, 21 colunas comentadas na Gold, retenção Delta e
  Time Travel (`VERSION AS OF 22` → 126 registros) validados via SQL.
- **Atualizações via GitHub Actions (30/12/2026):** `mode=trigger` executou o Job
  `864764909286386` (`SUCCESS`, 4 tarefas, `run_id=gh-52838322853-1`) e o fallback
  `mode=external` executou o Job `567045615662366` (`SUCCESS`, 4 tarefas,
  `executar_ingestao=false`). Após 4 extrações, Bronze 72/72, Silver 18/126 e Gold
  18/7/126/12; evidências em [`docs/evidence/README.md`](evidence/README.md).
- **Evidências:** [`docs/evidence/README.md`](evidence/README.md) e arquivos JSON
  de configuração do Job/run/saídas das tarefas/comentários.

### 4.9 Extra opcional — Parquet staging/exportação

O notebook [`src/extras/05_parquet_staging_export.py`](../src/extras/05_parquet_staging_export.py)
é **opcional e não integra o DAG oficial** `00_Landing_Ingestion → 01_Bronze_Layer →
02_Silver_Layer → 03_Gold_Layer`. Ele existe para demonstrar Parquet no Lakehouse e
interoperabilidade; o pipeline oficial continua em Delta (que já usa Parquet
internamente).

Importe o arquivo como notebook no workspace (ou use o Git folder) e execute com os
widgets:

| Widget | Default | Descrição |
|---|---|---|
| `catalogo` | `workspace` | Catálogo do Unity Catalog. |
| `schema` | `pipeline_medallion` | Schema das tabelas. |
| `volume` | `landing_raw_volume` | Volume onde o Parquet será gravado. |
| `operacao` | `staging_clima` | `staging_clima` ou `export_gold`. |
| `run_id` | vazio | Filtro opcional de extração no `staging_clima`; vazio usa todas. |
| `criar_tabela_delta` | `true` | Cria/atualiza a Delta opcional a partir do Parquet de staging. |

**`staging_clima`:** lê `bronze_clima_diario`, explode `daily.time` com `posexplode`,
deduplica por `id_localidade` + `data` (carga mais recente) e grava Parquet com
compressão `snappy`, particionado por `ano`/`mes`, em:

```text
/Volumes/workspace/pipeline_medallion/landing_raw_volume/parquet_staging/clima_diario/
```

Se `criar_tabela_delta=true`, registra o Parquet como Delta:

```sql
CREATE OR REPLACE TABLE workspace.pipeline_medallion.extra_parquet_staging_clima_diario
USING DELTA
AS SELECT * FROM parquet.`/Volumes/workspace/pipeline_medallion/landing_raw_volume/parquet_staging/clima_diario/`;
```

**`export_gold`:** exporta `gold_dim_localidade`, `gold_dim_tempo`,
`gold_fato_clima_diario` e `gold_resumo_meteorologico` para:

```text
/Volumes/workspace/pipeline_medallion/landing_raw_volume/parquet_export/<tabela>/
```

Validação rápida dos resultados:

```sql
-- Contagem do Parquet de staging
SELECT COUNT(*) AS linhas
FROM parquet.`/Volumes/workspace/pipeline_medallion/landing_raw_volume/parquet_staging/clima_diario/`;

-- Equivalência Parquet staging x Delta opcional
SELECT COUNT(*) FROM workspace.pipeline_medallion.extra_parquet_staging_clima_diario;
DESCRIBE DETAIL workspace.pipeline_medallion.extra_parquet_staging_clima_diario;

-- Contagem de um export Gold
SELECT COUNT(*) AS linhas
FROM parquet.`/Volumes/workspace/pipeline_medallion/landing_raw_volume/parquet_export/gold_fato_clima_diario/`;
```

Para copiar arquivos Parquet para uma Delta existente de forma incremental, a alternativa
é `COPY INTO <tabela_delta> FROM '<caminho>' FILEFORMAT = PARQUET` (o destino precisa
ser Delta e a tabela precisa existir). Neste notebook usamos `CREATE OR REPLACE TABLE`
porque o staging é derivado e pode ser reconstruído.

**Validação real em 30/12/2026:** Job temporário de validação executou
`staging_clima` (run `134678561362069`) e `export_gold` (run `1071669251988702`),
ambos `SUCCESS`; Parquet de staging com 126 linhas, Delta opcional com 126 linhas e
export Gold 18/7/126/12, igual às tabelas de origem. Evidência:
[`parquet_optional_validation.json`](evidence/parquet_optional_validation.json).

---

## 5. Extra opcional — Agente Genie "Marketing Performance"

As regras completas estão em [`agents.md`](../agents.md) e
[`prompts/marketing_genie_prompts.md`](../prompts/marketing_genie_prompts.md).

### 5.1 Tabelas e joins

Tabelas em `workspace.subscription_demo`: `campaigns`, `campaign_spend`,
`customers_clean`, `subscriptions`, `invoices_clean`.

| Tabela filha | Tabela pai | Condição | Cardinalidade |
|---|---|---|---|
| `customers_clean` | `campaigns` | `customers_clean.campaign_id = campaigns.campaign_id` | N : 1 |
| `campaign_spend` | `campaigns` | `campaign_spend.campaign_id = campaigns.campaign_id` | N : 1 |
| `subscriptions` | `customers_clean` | `subscriptions.customer_id = customers_clean.customer_id` | 1 : 1 |
| `invoices_clean` | `customers_clean` | `invoices_clean.customer_id = customers_clean.customer_id` | N : 1 |

Nunca fazer JOIN direto entre `campaign_spend` e `customers_clean`: agregar `spend`,
`acquired` e `revenue` por `campaign_id` em CTEs separadas antes do JOIN final.

### 5.2 O que configurar no agente

1. Criar o agente **Marketing Performance** e adicionar as cinco tabelas acima.
2. Informar os joins da tabela anterior.
3. Colar as **General Instructions** (datas rígidas com `DATE'2025-12-31'`, regras de
   CAC, Return on Spend, Churn, CPL, campanhas custosas/underperforming e
   "Totalling Before Joining") de `prompts/marketing_genie_prompts.md`.
4. Cadastrar as medidas SQL (Total Spend, CPL, CTR, Churn Rate) do mesmo arquivo.
5. Salvar como exemplo/Trusted Asset a consulta
[`src/app/04_marketing_agent_trusted_assets.sql`](../src/app/04_marketing_agent_trusted_assets.sql),
   com a pergunta *"How is each campaign performing?"* e a *usage guidance* do arquivo.
6. Opcional: adicionar descrições/sinônimos das tabelas e colunas e ativar entity
   matching em `campaign_name` e `channel`.
7. Adicionar a instrução de **Escopo e limites**: responder somente sobre os dados de
   marketing do projeto e recusar perguntas de conhecimento geral ou de outros domínios,
   oferecendo exemplos de perguntas suportadas. A instrução está aplicada no Space e
   validada em [`docs/evidence/genie_guardrails_validation.json`](evidence/genie_guardrails_validation.json).

### 5.3 Benchmark de aceite

Cada pergunta deve ser feita em um **novo chat**:

| # | Pergunta | Resultado esperado |
|---|---|---|
| 1 | What is the customer acquisition cost for each campaign? | CAC por campanha, de Newsletter Nurture ($40) a Virtual Industry Summit ($2,714). |
| 2 | Which campaigns are underperforming? | Return on Spend < 1.5: Facebook Lead Ads (1.39), Competitor Keywords (1.05), YouTube Pre-roll (0.84), Virtual Industry Summit (0.76). |
| 3 | How much did we spend on marketing over the last 6 months? | **$449,159** (julho a dezembro de 2025). |
| 4 | Which campaigns bring in customers who cancel the most? | Maior churn: Marketplace Listing (26.5%); menor: Virtual Industry Summit (12.1%). |
| 5 | If we stopped every costly campaign, how much would we save in 2025, and how many customers who signed up in 2025 would we lose? | Economia de **$551,738** (64.9% de $849,978); perda de **432 clientes** (20.2% de 2,143). Campanhas custosas: Competitor Keywords, YouTube Pre-roll e Virtual Industry Summit. |

Os gabaritos completos (12 campanhas) estão na seção 7 de
`prompts/marketing_genie_prompts.md`.

---

## 6. Extras opcionais com dados da API — Genie climático e AI/BI Dashboard

Esses extras foram sugeridos na conversa de referência com o agente de IA (arquivo
local em `.document/`, ignorado pelo Git) e implementados sobre as tabelas Gold do
Open-Meteo. A transcrição oficial trata o dashboard AI/BI como opcional e
Genie/agentes como trabalho futuro fora do escopo; portanto **não são entregáveis
obrigatórios do FT03**.

### 6.1 Genie "Clima Brasil — Open-Meteo"

- **Space ID:** `01f204922fb81dabbe2b268a0f07f171`.
- **Tabelas:** `gold_fato_clima_diario`, `gold_resumo_meteorologico`,
  `gold_dim_localidade` e `gold_dim_tempo` (`workspace.pipeline_medallion`).
- **Configuração aplicada:** descrições e sinônimos de colunas, joins documentados,
  instruções gerais (período fixo até `2026-12-29`, proibição de `CURRENT_DATE`/`NOW`),
  4 medidas SQL, SQL de exemplo/Trusted Asset, perguntas de amostra e instrução de
  **Escopo e limites** para recusar perguntas fora do projeto, com exemplos de perguntas
  válidas. Evidência em [`docs/evidence/genie_guardrails_validation.json`](evidence/genie_guardrails_validation.json).
- **Benchmark (conversas novas via API, valores conferidos por SQL na Gold):**
  America/Sao_Paulo com maior precipitação (118,5 mm); America/Cuiaba com maior
  temperatura média (30,73 °C); São Paulo com amplitude de 14,5 °C em 2026-12-24;
  temperatura média geral de 28,34 °C em 2026-12-23; Fernando de Noronha com vento
  máximo de 32,5 km/h em 2026-12-23.

Para reexecutar:

```bash
python scripts/run_genie_benchmark.py --space-id 01f204922fb81dabbe2b268a0f07f171 \
  --questions-file docs/evidence/climate_genie_questions.json \
  --output docs/evidence/climate_genie_benchmark_results.json
```

**Evidências:** [`climate_genie_space_config.json`](evidence/climate_genie_space_config.json),
[`climate_genie_space_created.json`](evidence/climate_genie_space_created.json),
[`climate_genie_questions.json`](evidence/climate_genie_questions.json),
[`climate_genie_benchmark_results.json`](evidence/climate_genie_benchmark_results.json) e
[`climate_genie_validation.json`](evidence/climate_genie_validation.json).

### 6.2 Dashboard AI/BI "Clima Brasil — Open-Meteo (Gold)"

- **Dashboard ID:** `01f204925e351cc4a89c7cb1c47bc8e5`.
- **Caminho no workspace:**
  `/Users/marcofpereira@msn.com/Clima Brasil — Open-Meteo (Gold).lvdash.json`.
- **Criação:** Lakeview API (`POST /api/2.0/lakeview/dashboards`, HTTP 200), com
  warehouse `5501c13ea10c94cd`.
- **Conteúdo:** 4 datasets (`kpis`, `precipitacao_por_fuso`, `temperatura_diaria`,
  `ranking_fusos`) e 8 widgets — cabeçalho, 3 contadores, barras de precipitação por
  fuso, linha de temperatura média diária, tabela de ranking mensal e rodapé.
- **Verificação:** `GET` confirma `lifecycle_state = ACTIVE`, 1 página, 4 datasets e
  8 widgets. A rota `POST /api/2.0/lakeview/dashboards/{id}/publish` retorna
  `404 ENDPOINT_NOT_FOUND` neste workspace; não há etapa separada de publicação via
  API e o dashboard permanece criado/ativo no workspace.

**Evidências:** [`climate_dashboard.json`](evidence/climate_dashboard.json),
[`climate_dashboard_created.json`](evidence/climate_dashboard_created.json) e
[`climate_dashboard_get.json`](evidence/climate_dashboard_get.json).

---

## 7. Decisões de arquitetura

- **Ingestão como primeira tarefa do Workflow:** notebook Python parametrizado grava
  direto no Volume; o push externo via GitHub Actions/Files API fica como fallback para
  workspaces com saída de rede restrita.
- **Landing sem transformação:** os bytes da resposta HTTP são gravados como chegaram;
  qualquer normalização ocorre na Silver. O manifesto registra hash, tamanho e status.
- **Bronze fiel com schema explícito:** os structs refletem exatamente a estrutura dos
  endpoints (inclusive arrays aninhados); não há regra de negócio nessa camada.
- **Silver incremental com MERGE:** upsert por chave natural; dedupe por
  `ROW_NUMBER`/timestamp de carga; tipos e nomes padronizados.
- **Gold pronta para consumo:** modelo dimensional (`dim_localidade`, `dim_tempo`,
  `fato_clima_diario`) + mart mensal com métricas derivadas/rankings, documentado no
  Unity Catalog, com `OPTIMIZE`/retenção/VACUUM controlados.
- **Notebooks parametrizados:** widgets (`catalogo`, `schema`, `volume`, `run_id`)
  permitem orquestração por Job e reprocessamento por janela de extração.
- **Genie com Trusted Asset e regras explícitas:** reduz alucinação de SQL,
  especialmente datas e fan-out de joins.

### Limitações e pontos de atenção

- A API Open-Meteo é pública e gratuita para uso não comercial; respeite os termos e
  limites da fonte. O forecast cobre uma janela limitada de datas passadas/futuras;
  para histórico longo seria necessário o endpoint de arquivo (`archive-api`).
- O Free Edition limita computação serverless e pode restringir saída de rede. Neste
  workspace a Open-Meteo respondeu HTTP 200 de dentro do Databricks; se outro workspace
  bloquear, use o fallback GitHub Actions/Files API para a Landing.
- `COMMENT ON TABLE/COLUMN` exige Unity Catalog no Databricks; em execução local
  (Spark OSS) o script tenta um fallback e apenas registra avisos.
- Os testes locais de Spark exigem Java (para o PySpark). A ingestão Landing não exige
  Java, apenas `requests`.

---

## 8. Licença e entregáveis

Projeto desenvolvido para a avaliação prática de Engenharia de Dados e IA no
Databricks (Fast Track 03). Entregáveis: repositório GitHub limpo e sem credenciais,
README/spec/PRD, código comentado por camada, workflow de ingestão e Trusted Asset do
Genie. As evidências de execução (DAG, logs e consultas) devem ser anexadas após rodar
o Job no seu workspace Databricks.

---

## 9. Matriz de aderência ao desafio

| Item do desafio | Onde está | Status |
|---|---|---|
| API recomendada, ≥2 endpoints e JSON aninhado | `00_landing_api_ingestion.py` (Open-Meteo geocoding + forecast) | Implementado e validado localmente |
| Landing em Volume por entidade/data/extração | Volume `landing/entidade=.../ano=.../mes=.../dia=.../extracao=...` | Implementado e validado localmente |
| Bronze fiel em Delta com metadados | `01_bronze_layer.py` | Implementado e validado localmente |
| Silver tipada, deduplicada e incrementada | `02_silver_layer.py` + constraints + MERGE | Implementado e validado localmente (baseline) |
| Gold com ≥4 perguntas de negócio/modelagem | `03_gold_layer.py` + tabelas dimensionais/mart | Implementado e validado no Databricks (run `654808806491368`) |
| Delta Lake, Time Travel, retenção e `OPTIMIZE` | `02_silver_layer.py`, `03_gold_layer.py` | Time Travel/retenção/constraints validados; `OPTIMIZE` executado via SQL Warehouse em 30/12/2026 |
| Workflow multi-tarefa e notebooks parametrizados | Job Ingestão → Bronze → Silver → Gold + widgets `run_id`/`modo_carga` | Job executado com sucesso; evidências em `docs/evidence/` |
| Atualização periódica dos dados da API | GitHub Actions (cron 09:00 UTC) + Jobs API (`mode=trigger`); fallback Files API (`mode=external`) | Validado em 30/12/2026: runs `864764909286386` e `567045615662366` `SUCCESS` |
| README técnico, repositório GitHub e testes | `README.md`, `spec.md`, `tests/`, CI | Testes/CI e documentação prontos; código no GitHub (`main`) |
| **[Extra opcional] Agente Genie Marketing Performance** | Prompts + Trusted Asset SQL + Space configurado | Configurado e benchmark 5/5 validado com dataset sintético calibrado; não exigido pelo FT03 oficial |
| **[Extra opcional] Genie climático (dados da API)** | Space `Clima Brasil — Open-Meteo` sobre as tabelas Gold | Configurado; benchmark 5/5 em conversas novas, valores conferidos por SQL |
| **[Extra opcional] Dashboard AI/BI (dados da API)** | Lakeview API sobre as tabelas Gold | Criado e `ACTIVE` (4 datasets, 8 widgets); rota de publish indisponível (`404`) neste workspace |
