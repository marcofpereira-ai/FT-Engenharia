# FT03 • Pipeline Medalhão no Databricks & Genie de Marketing

[![CI](https://github.com/marcofpereira-ai/FT-Engenharia/actions/workflows/ci.yml/badge.svg?branch=main)](https://github.com/marcofpereira-ai/FT-Engenharia/actions/workflows/ci.yml)
[![Python](https://img.shields.io/badge/Python-3.11-3776AB?logo=python&logoColor=white)](https://www.python.org/)
[![Databricks](https://img.shields.io/badge/Databricks-Free%20Edition-FF3621?logo=databricks&logoColor=white)](https://www.databricks.com/)
[![Delta Lake](https://img.shields.io/badge/Delta%20Lake-3.x-00A972)](https://delta.io/)
[![License](https://img.shields.io/badge/License-MIT-yellow.svg)](LICENSE)

Pipeline de Engenharia de Dados de ponta a ponta no **Databricks Lakehouse** — arquitetura
medalhão com ingestão da API **Open-Meteo**, Landing em Volume do Unity Catalog,
camadas Bronze/Silver/Gold em Delta Lake e orquestração via **Databricks Workflows**.
Inclui ainda os ativos de governança do **Agente Genie Marketing Performance**
(prompts, medidas SQL, joins e Trusted Asset).

**Status:** ✅ pipeline oficial executado com sucesso no Databricks
(run inicial `654808806491368`; atualizações `864764909286386` e `567045615662366`,
4 tarefas cada) · ✅ atualização diária agendada via GitHub Actions validada · 🧪 CI e
**22 testes** passando · ✅ extra opcional: Parquet staging/exportação validado no
Databricks · ✅ extra opcional: Genie **Marketing Performance** configurado
e **5/5 perguntas** do benchmark validadas com dataset sintético de demonstração (não é
requisito oficial do FT03) · ✅ extras opcionais com dados da API: **Climate Genie 5/5**
e **dashboard AI/BI criado/ativo**.

> **Escopo e rastreabilidade:** as entregas obrigatórias do **FT03** são o pipeline
> medalhão (Landing → Bronze → Silver → Gold), o Workflow encadeado, o repositório e as
> evidências de execução, conforme a transcrição e o deck oficiais do desafio. O bloco
> **Marketing Genie** é um extra implementado a partir dos materiais complementares,
> sem substituir os requisitos oficiais do FT03.

---

## Resultados da execução real

| Camada | Tabelas | Registros |
|---|---|---:|
| Landing | Volume UC (`landing_raw_volume`) | 4 extrações (36 JSON + manifesto cada) |
| Bronze | `bronze_localidades`, `bronze_clima_diario` | 72 / 72 (4 × 18; uma linha por arquivo) |
| Silver | `silver_localidades`, `silver_clima_diario` | 18 / 126 |
| Gold | `gold_dim_localidade`, `gold_dim_tempo`, `gold_fato_clima_diario`, `gold_resumo_meteorologico` | 18 / 7 / 126 / 12 |

- **Job:** `FT03_Pipeline_Medallion_OpenMeteo` — `00_Landing_Ingestion → 01_Bronze_Layer → 02_Silver_Layer → 03_Gold_Layer` **SUCCESS**.
- **Run URL:** [job/1071736327139564/run/654808806491368](https://dbc-c1ca6c1b-bbc0.cloud.databricks.com/?o=7474659957537705#job/1071736327139564/run/654808806491368)
- **Atualização agendada (GitHub Actions):** [run 52838322853](https://github.com/marcofpereira-ai/FT-Engenharia/actions/runs/52838322853) (`mode=trigger`) acionou o [Job 864764909286386](https://dbc-c1ca6c1b-bbc0.cloud.databricks.com/?o=7474659957537705#job/1071736327139564/run/864764909286386) **SUCCESS**; o fallback externo ([run 52839978481](https://github.com/marcofpereira-ai/FT-Engenharia/actions/runs/52839978481)) aguardou o [Job 567045615662366](https://dbc-c1ca6c1b-bbc0.cloud.databricks.com/?o=7474659957537705#job/1071736327139564/run/567045615662366) **SUCCESS** com `executar_ingestao=false`.
- **Contagens atuais (após 4 extrações):** Bronze 72/72, Silver 18/126, Gold 18/7/126/12 — ver [`scheduled_update_counts.json`](docs/evidence/scheduled_update_counts.json).
- **Evidências exportadas:** [`docs/evidence/README.md`](docs/evidence/README.md) (config do Job, run, saídas e comentários UC).
- **Qualidade:** constraints `CHECK` ativas, unicidade de chaves confirmada, `OPTIMIZE`
  e `VACUUM ... RETAIN 168 HOURS` executados, Time Travel validado (`VERSION AS OF 22`
  → 126 registros) e comentários em 8 tabelas / 21 colunas da Gold.

![Arquitetura do pipeline](docs/assets/architecture.svg)

---

## Modelo de dados

- **Bronze:** schema fiel da API, um registro por arquivo, metadados de auditoria
  (`nome_arquivo_origem`, `id_execucao`, `data_extracao`, `data_carga_bronze`).
- **Silver:** tipagem, `explode`/`posexplode`, deduplicação, `MERGE` incremental,
  constraints de qualidade e Time Travel.
- **Gold:** modelo dimensional em estrela + mart mensal documentado no Unity Catalog.

![Modelo dimensional Gold](docs/assets/gold_model.svg)

**Quatro perguntas de negócio respondidas pela Gold:**

1. Quais fusos horários apresentam maior precipitação total e média diária em cada mês?
2. Como a temperatura média, máxima e mínima evolui por fuso ao longo dos meses?
3. Quais fusos/localidades têm maior amplitude térmica e vento médio?
4. Quais meses/fusos concentram mais precipitação acumulada no ano e mais horas de chuva?

### API e carga incremental

**Open-Meteo** (pública, sem chave): geocoding (`/v1/search`) + forecast diário
(`/v1/forecast`). A ingestão usa 18 cidades brasileiras cobrindo 12 fusos horários,
janela configurável de datas, retry com backoff para `429/5xx`, timeout, validação de
payload e manifesto com SHA-256. O payload bruto é gravado sem alteração em:

```text
/Volumes/workspace/pipeline_medallion/landing_raw_volume/landing/
  entidade=localidades/ano=YYYY/mes=MM/dia=DD/extracao=<run_id>/
  entidade=clima_diario/ano=YYYY/mes=MM/dia=DD/extracao=<run_id>/
  entidade=_controle/ano=YYYY/mes=MM/dia=DD/extracao=<run_id>/manifesto.json
```

### Destaques de engenharia

- **Idempotência:** Bronze por arquivo de origem (`MERGE`), Silver por chave natural
  (`id_localidade`, `id_localidade + data`), Gold por recálculo determinístico.
- **Resiliência:** retry/backoff, timeout, validação de status/JSON e falha explícita
  com exit code 1 (o Job não é disparado com falhas).
- **Governança:** Unity Catalog em três níveis, comentários de tabelas/colunas,
  constraints Delta, retenção configurada e `VACUUM` opt-in.
- **Parametrização:** widgets `catalogo`, `schema`, `volume`, `run_id`, `modo_carga`,
  `executar_manutencao`, `executar_vacuum` e `executar_ingestao` (no notebook de Landing).
- **Qualidade:** `pytest` (22 testes), `pyflakes`, `sqlglot`, `PyYAML` e CI no GitHub
  Actions a cada push/PR.

---

## Estrutura do repositório

```text
.
├── README.md                      # Vitrine técnica (este arquivo)
├── prd.md                         # Requisitos de produto e objetivos
├── spec.md                        # Especificação técnica, arquitetura e dicionário
├── agents.md                      # Governança e regras do Agente Genie
├── LICENSE                        # Licença MIT
├── CONTRIBUTING.md                # Guia de contribuição
├── SECURITY.md                    # Política de segurança
├── requirements.txt               # Dependências de execução
├── requirements-dev.txt           # Dependências de testes/qualidade
├── .env.example                   # Template de variáveis (sem segredos)
├── .gitignore
├── .document.exemplo/             # Modelo de organização dos documentos locais (sem conteúdo real)
├── prompts/
│   └── marketing_genie_prompts.md # Prompts, instruções, medidas e Trusted Asset
├── scripts/
│   ├── generate_synthetic_subscription_demo.py # Fallback sintético calibrado
│   ├── replace_subscription_demo.py           # Troca para o dataset oficial + validação
│   ├── run_genie_benchmark.py                 # Benchmark Genie em 5 conversas novas
│   ├── validate_genie_benchmark.py            # Valida as respostas contra os gabaritos
│   └── trigger_databricks_job.py              # Dispara o Job oficial via Jobs API
├── src/
│   ├── ingestao/
│   │   └── 00_landing_api_ingestion.py
│   ├── transformacao/
│   │   ├── 01_bronze_layer.py
│   │   ├── 02_silver_layer.py
│   │   └── 03_gold_layer.py
│   ├── extras/
│   │   └── 05_parquet_staging_export.py # Opcional: Parquet staging/exportação
│   └── app/
│       └── 04_marketing_agent_trusted_assets.sql
├── tests/
│   ├── test_landing.py
│   ├── test_assets.py
│   ├── test_migration_scripts.py
│   └── test_github_trigger.py
├── databricks/
│   ├── README.md                  # Guia de validação e explicação técnica das escolhas
│   ├── apresentacao.md            # Roteiro de apresentação de 5 e 8 minutos
│   ├── validacao/                 # SQLs de comprovação (01..06)
│   └── prints/                    # Inventário de prints e evidências visuais
├── docs/
│   ├── runbook.md                 # Guia detalhado de execução/operação
│   ├── genie/official_dataset_migration.md # Playbook de troca para o dado oficial
│   ├── evidence/                  # Evidências reais do Databricks (JSON + resumo)
│   └── assets/                    # Diagramas SVG (arquitetura, Gold, DAG)
└── .github/
    ├── workflows/
    │   ├── ingestao_api.yml       # Atualização agendada/manual (Job oficial ou fallback externo)
    │   └── ci.yml                 # Lint + testes em push/PR
    ├── pull_request_template.md
    └── ISSUE_TEMPLATE/
        ├── bug_report.md
        └── feature_request.md
```

---

## Como executar

### 1. Provisionar o Unity Catalog

```sql
USE CATALOG workspace;
CREATE SCHEMA IF NOT EXISTS pipeline_medallion
  COMMENT 'Pipeline Medalhao Open-Meteo (FT03)';
CREATE VOLUME IF NOT EXISTS workspace.pipeline_medallion.landing_raw_volume
  COMMENT 'Landing de JSON bruto da API Open-Meteo';
```

### 2. Ingestão local (teste rápido)

```bash
python -m pip install "requests>=2.31.0" "urllib3>=2.0.0"
python src/ingestao/00_landing_api_ingestion.py \
  --local-dir ./landing_local \
  --cities "Sao Paulo,Manaus,Recife" \
  --start-date 2026-12-20 --end-date 2026-12-28 \
  --run-id teste-local
```

### 3. Ingestão real + Job

Copie `.env.example` para `.env` e preencha `DATABRICKS_HOST`, `DATABRICKS_TOKEN`
e, opcionalmente, `DATABRICKS_JOB_ID`. Depois:

```bash
python src/ingestao/00_landing_api_ingestion.py --run-id entrega-YYYYMMDD-01
```

No fluxo externo (GitHub Actions/local), o script envia os arquivos brutos à Files API,
grava o manifesto e dispara o Job com o mesmo `run_id` e `executar_ingestao=false` (a
tarefa 00 valida e retorna sem repetir a ingestão). No fluxo oficial do Workflow, o
mesmo arquivo roda como notebook parametrizado por widgets e grava direto no Volume.

### 4. Job no Databricks (serverless)

| Tarefa | Notebook | Depende de | Parâmetros principais |
|---|---|---|---|
| `00_Landing_Ingestion` | `src/ingestao/00_landing_api_ingestion.py` | — | `catalogo`, `schema`, `volume`, `cities`, `start_date`, `end_date`, `run_id`, `executar_ingestao` (default `true`) |
| `01_Bronze_Layer` | `src/transformacao/01_bronze_layer.py` | `00_Landing_Ingestion` | `run_id`, `modo_carga=incremental` |
| `02_Silver_Layer` | `src/transformacao/02_silver_layer.py` | Bronze | `run_id`, `modo_carga=incremental` |
| `03_Gold_Layer` | `src/transformacao/03_gold_layer.py` | Silver | `executar_manutencao=true`, `executar_vacuum=false` |

> Em workspaces Free Edition, o Job serverless deve usar `environment spec.client = "2"`.
> Os notebooks são compatíveis com serverless (sem `spark._jvm` e sem `input_file_name`).

### 5. Atualização agendada via GitHub Actions

O workflow [`.github/workflows/ingestao_api.yml`](.github/workflows/ingestao_api.yml)
roda **diariamente às 09:00 UTC (06:00 de Brasília)** e por `workflow_dispatch`.
Os secrets `DATABRICKS_HOST`, `DATABRICKS_TOKEN` e `DATABRICKS_JOB_ID` estão cadastrados
em **Settings → Secrets and variables → Actions** (valores apenas no GitHub; nada de
credenciais no repositório); as variables opcionais `DATABRICKS_CATALOG`,
`DATABRICKS_SCHEMA` e `DATABRICKS_VOLUME` usam os defaults do pipeline.

- **`mode=trigger` (padrão e agendado):** o runner chama
  [`scripts/trigger_databricks_job.py`](scripts/trigger_databricks_job.py), que faz
  `POST /api/2.1/jobs/run-now` no Job oficial de 4 tarefas com
  `run_id=gh-<GITHUB_RUN_ID>-<GITHUB_RUN_ATTEMPT>` e aguarda a conclusão. A ingestão
  acontece na tarefa `00_Landing_Ingestion`, dentro do Databricks.
- **`mode=external` (fallback manual):** o runner executa a ingestão Open-Meteo, envia
  os JSON brutos e o manifesto pela Files API e depois dispara o mesmo Job com
  `executar_ingestao=false`; a tarefa 00 apenas valida e retorna, evitando ingestão
  duplicada. Use quando a saída de rede do workspace estiver bloqueada.
- **Validação real (30/12/2026):** [GitHub run 52838322853](https://github.com/marcofpereira-ai/FT-Engenharia/actions/runs/52838322853)
  (`mode=trigger`) acionou o [Job 864764909286386](https://dbc-c1ca6c1b-bbc0.cloud.databricks.com/?o=7474659957537705#job/1071736327139564/run/864764909286386)
  `SUCCESS`; [GitHub run 52839978481](https://github.com/marcofpereira-ai/FT-Engenharia/actions/runs/52839978481)
  (`mode=external`) aguardou o [Job 567045615662366](https://dbc-c1ca6c1b-bbc0.cloud.databricks.com/?o=7474659957537705#job/1071736327139564/run/567045615662366)
  `SUCCESS` com `executar_ingestao=false`.
- **Efeito nas camadas:** cada execução diária cria uma nova extração na Landing/Bronze
  (Bronze atual: 72/72 com 4 extrações); Silver faz `MERGE` por chave natural e
  permanece 18/126; Gold recalcula 18/7/126/12. Evidências:
  [`github_actions_trigger_run.json`](docs/evidence/github_actions_trigger_run.json),
  [`github_actions_external_run.json`](docs/evidence/github_actions_external_run.json) e
  [`scheduled_update_counts.json`](docs/evidence/scheduled_update_counts.json).

> O passo a passo completo (SQL de validação, Time Travel, troubleshooting, criação do
> Job, Genie e operação) está em [`docs/runbook.md`](docs/runbook.md).

---

## Extra opcional • Parquet staging/exportação

O notebook [`src/extras/05_parquet_staging_export.py`](src/extras/05_parquet_staging_export.py)
fica **fora do DAG oficial de 4 tarefas** e demonstra o uso de Parquet no Lakehouse sem
substituir Delta — o Delta já armazena os dados em Parquet internamente.

- **`operacao=staging_clima`:** lê `bronze_clima_diario`, explode as séries diárias,
  deduplica por `id_localidade` + `data` e grava Parquet particionado por `ano`/`mes`
  em `/Volumes/workspace/pipeline_medallion/landing_raw_volume/parquet_staging/clima_diario/`.
  Com `criar_tabela_delta=true` (default), cria a tabela Delta
  `workspace.pipeline_medallion.extra_parquet_staging_clima_diario` a partir do Parquet.
- **`operacao=export_gold`:** exporta as quatro tabelas Gold para Parquet em
  `/Volumes/workspace/pipeline_medallion/landing_raw_volume/parquet_export/<tabela>/`
  para consumo por ferramentas externas.
- **Widgets:** `catalogo`, `schema`, `volume`, `operacao`, `run_id` (opcional no staging)
  e `criar_tabela_delta` (default `true`).
- **Validação real (30/12/2026):** runs `134678561362069` (`staging_clima`) e
  `1071669251988702` (`export_gold`) `SUCCESS`; Parquet de staging com **126 linhas**,
  tabela Delta de staging com **126 linhas** e export Gold **18/7/126/12**, idêntico às
  origens. Evidência:
  [`parquet_optional_validation.json`](docs/evidence/parquet_optional_validation.json).

O Job oficial permanece com 4 tarefas e nenhuma tabela oficial foi alterada. Para usar
como rotina, crie um Job separado e opcional; não acrescente este notebook ao DAG de
entrega sem necessidade.

---

## Extra opcional • Agente Genie Marketing Performance

O Genie Space **Marketing Performance** foi criado no workspace com as cinco tabelas,
joins, instruções gerais, medidas SQL e o Trusted Asset:

- [`agents.md`](agents.md) — visão, joins, datas rígidas, métricas e gabaritos.
- [`prompts/marketing_genie_prompts.md`](prompts/marketing_genie_prompts.md) — instruções
  gerais, medidas SQL (Total Spend, CPL, CTR, Churn), descrições/sinônimos e benchmark.
- [`src/app/04_marketing_agent_trusted_assets.sql`](src/app/04_marketing_agent_trusted_assets.sql)
  — Trusted Asset com CTEs `spend`, `acquired` e `revenue` agregadas antes do JOIN.

**Dados:** como o schema esperado pelo material complementar `workspace.subscription_demo` não existe neste
workspace, ele foi provisionado com um dataset **sintético de demonstração** gerado por
[`scripts/generate_synthetic_subscription_demo.py`](scripts/generate_synthetic_subscription_demo.py),
calibrado aos gabaritos do exercício e marcado como sintético em todos os comentários
das tabelas. Para recriar os CSVs:

```bash
python scripts/generate_synthetic_subscription_demo.py --output-dir data/synthetic_subscription_demo
```

**Benchmark 5/5 (conversas novas):**

| # | Pergunta | Resultado do Genie |
|---|---|---|
| 1 | What is the customer acquisition cost for each campaign? | 12 campanhas, de **40** a **2714** |
| 2 | Which campaigns are underperforming? | Facebook Lead Ads 1.39, Competitor Keywords 1.05, YouTube Pre-roll 0.84, Virtual Industry Summit 0.76 |
| 3 | How much did we spend on marketing over the last 6 months? | **449.159** (jul–dez/2025) |
| 4 | Which campaigns bring in customers who cancel the most? | Marketplace Listing 26.5%, Newsletter Nurture 24.6%, Competitor Keywords 24.1%, ... |
| 5 | If we stopped every costly campaign... | **$551.738** economizados e **432** clientes perdidos em 2025 |

**Escopo e guardrails:** o Space foi instruído a responder somente sobre os dados de
marketing deste projeto e a recusar perguntas de conhecimento geral ou de outros
domínios. No teste, “What is the capital of Brazil and when was it inaugurated?” e
“Who won the 2022 FIFA World Cup?” receberam a resposta *“This question is outside the
scope of this project.”*; [evidência](docs/evidence/genie_guardrails_validation.json).

Configuração e resultados completos: [`docs/evidence/genie_space_config.json`](docs/evidence/genie_space_config.json),
[`docs/evidence/genie_benchmark_results.json`](docs/evidence/genie_benchmark_results.json) e
[`docs/evidence/synthetic_dataset_summary.json`](docs/evidence/synthetic_dataset_summary.json).

### Extra do Genie: migrando para o dataset original do exercício Marketing Agent (opcional)

Se você quiser concluir também o exercício complementar Marketing Agent com o dataset
original (que não é exigido pelo FT03 oficial), use o playbook
[`docs/genie/official_dataset_migration.md`](docs/genie/official_dataset_migration.md):

```bash
# verificar tabelas oficiais ja existentes
python scripts/replace_subscription_demo.py --verify-only

# ou carregar arquivos oficiais e sobrescrever as tabelas
python scripts/replace_subscription_demo.py --source-dir data/official_subscription_demo --confirm-replace

# refazer o benchmark das 5 perguntas em conversas novas
python scripts/run_genie_benchmark.py --space-id 01f2045bdb271eab9ffe0b20845283ab \
  --output docs/evidence/genie_benchmark_results_official.json
```

O Genie Space já aponta para `workspace.subscription_demo.*`, então a troca dos dados
não exige alterar o agente.

---

## Extras opcionais com dados da API • Climate Genie e AI/BI Dashboard

> **Escopo:** a transcrição oficial cita o dashboard AI/BI como **opcional** (sem
> penalidade se não for feito) e menciona Genie/agentes apenas como trabalho futuro
> fora do FT03. As sugestões da conversa de referência com o agente de IA (arquivo
> local em `.document/`, pasta ignorada pelo Git; modelo em
> [`.document.exemplo/`](.document.exemplo/README.md)) foram aproveitadas como extras:
> um Genie setorial com metadados/regras e um dashboard sobre as tabelas Gold, ambos
> usando os dados reais da API Open-Meteo.

### Genie "Clima Brasil — Open-Meteo"

- **Space ID:** `01f204922fb81dabbe2b268a0f07f171`
- **Tabelas Gold:** `gold_fato_clima_diario`, `gold_resumo_meteorologico`,
  `gold_dim_localidade` e `gold_dim_tempo` em `workspace.pipeline_medallion`.
- **Configuração:** descrições e sinônimos de colunas, joins documentados, instruções
  gerais (período fixo até `2026-12-29`, proibição de `CURRENT_DATE`/`NOW`), 4 medidas
  SQL, SQL de exemplo/Trusted Asset e perguntas de amostra.
- **Escopo e guardrails:** o Space recusa perguntas fora do projeto, como “Qual é a
  capital do Brasil e quando foi inaugurada?” e “Quem ganhou a Copa do Mundo de 2022?”,
  respondendo que a pergunta não faz parte do projeto e sugerindo perguntas sobre os
  dados climáticos; [evidência](docs/evidence/genie_guardrails_validation.json).
- **Benchmark 5/5 (conversas novas via API), cada valor conferido por SQL na Gold:**

| # | Pergunta | Resultado |
|---|---|---|
| 1 | Fuso com maior precipitação total | America/Sao_Paulo — **118,5 mm** |
| 2 | Fuso com maior temperatura média | America/Cuiaba — **30,73 °C** |
| 3 | Maior amplitude térmica em um único dia | São Paulo — **14,5 °C** em 2026-12-24 |
| 4 | Temperatura média geral em 2026-12-23 | **28,34 °C** |
| 5 | Maior velocidade máxima de vento | Aeroporto de Fernando de Noronha — **32,5 km/h** em 2026-12-23 |

```bash
python scripts/run_genie_benchmark.py --space-id 01f204922fb81dabbe2b268a0f07f171 \
  --questions-file docs/evidence/climate_genie_questions.json \
  --output docs/evidence/climate_genie_benchmark_results.json
```

**Evidências:** [`climate_genie_space_config.json`](docs/evidence/climate_genie_space_config.json),
[`climate_genie_space_created.json`](docs/evidence/climate_genie_space_created.json),
[`climate_genie_questions.json`](docs/evidence/climate_genie_questions.json),
[`climate_genie_benchmark_results.json`](docs/evidence/climate_genie_benchmark_results.json)
e [`climate_genie_validation.json`](docs/evidence/climate_genie_validation.json).
Guardrails e benchmark pós-guardrail: [`genie_guardrails_validation.json`](docs/evidence/genie_guardrails_validation.json).

### Dashboard AI/BI "Clima Brasil — Open-Meteo (Gold)"

- **Dashboard ID:** `01f204925e351cc4a89c7cb1c47bc8e5`
- **Caminho no workspace:** `/Users/marcofpereira@msn.com/Clima Brasil — Open-Meteo (Gold).lvdash.json`
- **Criação:** Lakeview API (`POST /api/2.0/lakeview/dashboards`, HTTP 200), com
  warehouse `5501c13ea10c94cd`; `GET` confirma `lifecycle_state = ACTIVE`, 1 página,
  4 datasets e 8 widgets.
- **Conteúdo:** cabeçalho, 3 contadores (localidades, registros diários, temperatura
  média), barras de precipitação total por fuso, linha de temperatura média diária,
  tabela de ranking mensal (`gold_resumo_meteorologico`) e rodapé.
- **Publicação:** a criação foi confirmada; a rota
  `POST /api/2.0/lakeview/dashboards/{id}/publish` retorna `404 ENDPOINT_NOT_FOUND`
  neste workspace, então não há etapa separada de publicação via API. O dashboard
  está criado e ativo no workspace para abertura na UI.

**Evidências:** [`climate_dashboard.json`](docs/evidence/climate_dashboard.json)
(definição serializada), [`climate_dashboard_created.json`](docs/evidence/climate_dashboard_created.json)
(resposta da criação) e [`climate_dashboard_get.json`](docs/evidence/climate_dashboard_get.json)
(consulta que confirma `ACTIVE`).

---

## Evidências

![DAG do Job](docs/assets/dag.svg)

- Resumo: [`docs/evidence/README.md`](docs/evidence/README.md)
- Guia de validação no Databricks: [`databricks/README.md`](databricks/README.md)
- Prints reais do workspace: [`databricks/prints/README.md`](databricks/prints/README.md)
- Genie — configuração do Space: [`docs/evidence/genie_space_config.json`](docs/evidence/genie_space_config.json)
- Genie — benchmark das 5 perguntas: [`docs/evidence/genie_benchmark_results.json`](docs/evidence/genie_benchmark_results.json)
- Climate Genie — configuração e benchmark: [`docs/evidence/climate_genie_space_config.json`](docs/evidence/climate_genie_space_config.json) e [`docs/evidence/climate_genie_benchmark_results.json`](docs/evidence/climate_genie_benchmark_results.json)
- Dashboard AI/BI — definição e retorno `ACTIVE`: [`docs/evidence/climate_dashboard.json`](docs/evidence/climate_dashboard.json) e [`docs/evidence/climate_dashboard_get.json`](docs/evidence/climate_dashboard_get.json)
- Dataset sintético (resumo): [`docs/evidence/synthetic_dataset_summary.json`](docs/evidence/synthetic_dataset_summary.json)
- Configuração do Job: [`docs/evidence/job_config.json`](docs/evidence/job_config.json)
- Run de sucesso: [`docs/evidence/job_run_success.json`](docs/evidence/job_run_success.json)
- GitHub Actions — modo `trigger`: [`docs/evidence/github_actions_trigger_run.json`](docs/evidence/github_actions_trigger_run.json)
- GitHub Actions — fallback `external`: [`docs/evidence/github_actions_external_run.json`](docs/evidence/github_actions_external_run.json)
- Contagens após atualizações agendadas: [`docs/evidence/scheduled_update_counts.json`](docs/evidence/scheduled_update_counts.json)
- Parquet opcional — validação de staging/exportação: [`docs/evidence/parquet_optional_validation.json`](docs/evidence/parquet_optional_validation.json)
- Saídas das tarefas: [`docs/evidence/task_outputs.json`](docs/evidence/task_outputs.json)

---

## Documentação

| Documento | Conteúdo |
|---|---|
| [`README.md`](README.md) | Visão geral, quick start, resultados e links |
| [`databricks/README.md`](databricks/README.md) | Guia de validação no Databricks, mapa requisito → evidência e escolhas técnicas |
| [`databricks/apresentacao.md`](databricks/apresentacao.md) | Roteiro de apresentação ao vivo (5 e 8 minutos), perguntas prováveis e checklist |
| [`docs/runbook.md`](docs/runbook.md) | Guia detalhado de execução e operação |
| [`spec.md`](spec.md) | Arquitetura, contratos, DDL/dicionário e governança |
| [`prd.md`](prd.md) | Requisitos funcionais, não funcionais e critérios de aceite |
| [`agents.md`](agents.md) | Regras e governança do Agente Genie |
| [`prompts/marketing_genie_prompts.md`](prompts/marketing_genie_prompts.md) | Prompts, medidas e benchmark |
| [`docs/evidence/README.md`](docs/evidence/README.md) | Evidências da execução real no Databricks |

---

## Licença

Distribuído sob a licença **MIT**. Veja [`LICENSE`](LICENSE).
