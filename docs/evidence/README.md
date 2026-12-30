# Evidências de execução — Databricks

[![DAG do Job](../assets/dag.svg)](../assets/dag.svg)

[Voltar ao README principal](../../README.md)

Execução real no workspace `https://dbc-c1ca6c1b-bbc0.cloud.databricks.com`
(usuário `marcofpereira@msn.com`) em **30/12/2026**.

## Job e DAG

- **Job:** `FT03_Pipeline_Medallion_OpenMeteo`
- **Job ID:** `1071736327139564`
- **Run ID:** `654808806491368`
- **Resultado:** `TERMINATED / SUCCESS`
- **URL do run:** https://dbc-c1ca6c1b-bbc0.cloud.databricks.com/?o=7474659957537705#job/1071736327139564/run/654808806491368
- **Configuração exportada:** [`job_config.json`](job_config.json)
- **Run exportado:** [`job_run_success.json`](job_run_success.json)
- **Saídas das tarefas:** [`task_outputs.json`](task_outputs.json)

Esta seção registra o **run inicial** `654808806491368`. Depois dele, o Job recebeu o
parâmetro `executar_ingestao` e foi acionado com sucesso pelo GitHub Actions; os runs
de atualização estão na seção **Atualização agendada via GitHub Actions
(30/12/2026)** abaixo.

DAG executado com dependências sequenciais (Ingestão → Bronze → Silver → Gold):

```text
00_Landing_Ingestion  (SUCCESS, ~30 s)
        └──► 01_Bronze_Layer  (SUCCESS, ~29 s)
                    └──► 02_Silver_Layer  (SUCCESS, ~60 s)
                                └──► 03_Gold_Layer  (SUCCESS, ~69 s)
```

Parâmetro do Job: `run_id = entrega-20261230-01`.

## Ingestão Landing (executada como notebook dentro do Job)

- `18` arquivos de geocoding + `18` arquivos de forecast + manifesto no Volume
  `workspace.pipeline_medallion.landing_raw_volume/landing/entidade=.../ano=2026/mes=12/dia=30/extracao=entrega-20261230-01/`.
- Período dos dados: `2026-12-23` a `2026-12-29`.
- `0` falhas na ingestão; `23.725` bytes de resposta bruta + manifesto.
- A tarefa `00_Landing_Ingestion` roda o notebook Python parametrizado por widgets
  (`catalogo`, `schema`, `volume`, `cities`, `start_date`, `end_date`, `run_id`) dentro
  do Databricks e grava diretamente no Volume via `dbutils.fs.put`; o Job foi disparado
  via `POST /api/2.1/jobs/run-now` com `run_id = entrega-20261230-01`.
- O agendamento diário no GitHub Actions foi validado depois (seção abaixo): no modo
  padrão ele apenas dispara este mesmo DAG de 4 tarefas; no fallback externo, a
  ingestão roda no runner e a tarefa 00 é dispensada por `executar_ingestao=false`.

## Resultado das camadas

Estado após o run inicial `654808806491368`:

| Tabela | Registros |
|---|---:|
| `bronze_localidades` | 18 |
| `bronze_clima_diario` | 18 |
| `silver_localidades` | 18 |
| `silver_clima_diario` | 126 |
| `gold_dim_localidade` | 18 |
| `gold_dim_tempo` | 7 |
| `gold_fato_clima_diario` | 126 |
| `gold_resumo_meteorologico` | 12 |

Validação de unicidade:

- `silver_localidades`: 18 linhas, 18 chaves distintas.
- `silver_clima_diario`: 126 linhas, 126 chaves distintas (`id_localidade` + `data`).

## Gold — amostra analítica (top precipitação)

| Fuso horário | Mês | Registros | Localidades | Temp. média °C | Amplitude °C | Precip. total mm | Rank precip. |
|---|---|---:|---:|---:|---:|---:|---:|
| America/Sao_Paulo | 2026-12 | 49 | 7 | 27.48 | 20.0 | 118.5 | 1 |
| America/Porto_Velho | 2026-12 | 7 | 1 | 27.09 | 8.9 | 112.3 | 2 |
| America/Manaus | 2026-12 | 7 | 1 | 27.56 | 7.6 | 87.8 | 3 |
| America/Campo_Grande | 2026-12 | 7 | 1 | 28.64 | 14.1 | 33.4 | 4 |
| America/Rio_Branco | 2026-12 | 7 | 1 | 27.10 | 10.2 | 31.0 | 5 |

As quatro perguntas de negócio do `README`/`spec.md` são respondidas pelas colunas
`precipitacao_total_mm`, `precipitacao_media_diaria_mm`, `temperatura_*`,
`temperatura_media_movel_3m_c`, `amplitude_termica_c`,
`velocidade_media_vento_kmh`, `precipitacao_acumulada_ano_mm`,
`rank_precipitacao_mes` e `rank_temperatura_media_mes`.

## Governança Delta

- **Constraints aplicadas na Silver** (`SHOW TBLPROPERTIES` confirmou em
  `silver_clima_diario`): `chk_silver_clima_coordenadas`,
  `chk_silver_clima_chuva`, `chk_silver_clima_temperatura`; a constraint
  `chk_silver_localidades_coordenadas` também foi aplicada em `silver_localidades`.
- **Time Travel:** `DESCRIBE HISTORY` retornou versões; consulta
  `silver_clima_diario VERSION AS OF 22` retornou `126` registros.
- **Retenção:** propriedades `delta.deletedFileRetentionDuration = interval 7 days`
  e `delta.logRetentionDuration = interval 30 days` configuradas nas tabelas Gold.
- **Comentários:** as 8 tabelas possuem comentário no Unity Catalog; a
  `gold_resumo_meteorologico` tem 21 colunas com comentário.
- **Manutenção e retenção:** `OPTIMIZE` executado nas tabelas fato/resumo (também
  habilitado no Job com `executar_manutencao = true`) e `VACUUM ... RETAIN 168 HOURS`
  executado com sucesso nas 6 tabelas Silver/Gold em 30/12/2026, preservando a janela
  de Time Travel de 7 dias.

## Atualização agendada via GitHub Actions (30/12/2026)

- **Workflow:** [`.github/workflows/ingestao_api.yml`](../../.github/workflows/ingestao_api.yml),
  cron diário `0 9 * * *` (09:00 UTC / 06:00 de Brasília) e `workflow_dispatch`.
- **Secrets:** `DATABRICKS_HOST`, `DATABRICKS_TOKEN` e `DATABRICKS_JOB_ID` cadastrados
  no GitHub Actions do repositório (os valores não estão no Git).
- **Modo `trigger` (padrão e agendado):** o GitHub chama o Job oficial de 4 tarefas;
  a ingestão roda na tarefa `00_Landing_Ingestion`, dentro do Databricks.
  - GitHub Actions run [`52838322853`](https://github.com/marcofpereira-ai/FT-Engenharia/actions/runs/52838322853):
    `completed / success`.
  - Databricks Job run [`864764909286386`](https://dbc-c1ca6c1b-bbc0.cloud.databricks.com/?o=7474659957537705#job/1071736327139564/run/864764909286386):
    `TERMINATED / SUCCESS`, `run_id=gh-52838322853-1`, tarefas
    `00_Landing_Ingestion`, `01_Bronze_Layer`, `02_Silver_Layer` e `03_Gold_Layer`
    todas `SUCCESS`.
  - Evidência: [`github_actions_trigger_run.json`](github_actions_trigger_run.json).
- **Modo `external` (fallback manual):** o runner ingere a Open-Meteo, envia os JSON
  brutos e o manifesto pela Files API e dispara o Job com `executar_ingestao=false`;
  a tarefa 00 valida e retorna sem duplicar a ingestão.
  - GitHub Actions run [`52839978481`](https://github.com/marcofpereira-ai/FT-Engenharia/actions/runs/52839978481):
    `completed / success`.
  - Ingestão externa: 18 arquivos de localidades + 18 de clima + manifesto,
    `23.729` bytes, `0` falhas.
  - Databricks Job run [`567045615662366`](https://dbc-c1ca6c1b-bbc0.cloud.databricks.com/?o=7474659957537705#job/1071736327139564/run/567045615662366):
    `TERMINATED / SUCCESS`, `run_id=gh-52839978481-1`, `executar_ingestao=false`,
    tarefas `00` a `03` todas `SUCCESS`.
  - Evidência: [`github_actions_external_run.json`](github_actions_external_run.json).
- **Contagens atuais após 4 extrações:** `bronze_localidades=72`,
  `bronze_clima_diario=72`, `silver_localidades=18`, `silver_clima_diario=126`,
  `gold_dim_localidade=18`, `gold_dim_tempo=7`, `gold_fato_clima_diario=126`,
  `gold_resumo_meteorologico=12`. A Bronze cresce uma linha por arquivo/extração
  (chave `nome_arquivo_origem`); a Silver deduplica por chave natural via `MERGE`.
  Evidência: [`scheduled_update_counts.json`](scheduled_update_counts.json)
  (extrações: `entrega-20261230-01`, `gh-52838322853-1`, `gh-52839153524-1` e
  `gh-52839978481-1`).

## Extra opcional — Parquet staging/exportação (30/12/2026)

O notebook [`src/extras/05_parquet_staging_export.py`](../../src/extras/05_parquet_staging_export.py)
foi executado em um Job temporário (removido depois), fora do DAG oficial:

- **`staging_clima`:** run `134678561362069` — `SUCCESS`.
  - Parquet gravado em
    `/Volumes/workspace/pipeline_medallion/landing_raw_volume/parquet_staging/clima_diario/`
    com **126 linhas**, particionado por `ano`/`mes`.
  - Tabela Delta opcional
    `workspace.pipeline_medallion.extra_parquet_staging_clima_diario`, criada a partir
    do Parquet via `CREATE OR REPLACE TABLE ... USING DELTA AS SELECT ... FROM parquet`,
    com **126 linhas** e comentário no Unity Catalog.
- **`export_gold`:** run `1071669251988702` — `SUCCESS`. Export Parquet para
  `/Volumes/workspace/pipeline_medallion/landing_raw_volume/parquet_export/<tabela>/`:

| Tabela Gold | Linhas na origem | Linhas no Parquet |
|---|---:|---:|
| `gold_dim_localidade` | 18 | 18 |
| `gold_dim_tempo` | 7 | 7 |
| `gold_fato_clima_diario` | 126 | 126 |
| `gold_resumo_meteorologico` | 12 | 12 |

As tabelas oficiais do pipeline não foram alteradas. Evidência:
[`parquet_optional_validation.json`](parquet_optional_validation.json).

## Validação do guia `databricks/` (30/12/2026)

Os seis scripts de leitura de [`databricks/validacao/`](../../databricks/validacao)
foram executados com sucesso no SQL Warehouse `5501c13ea10c94cd` em 30/12/2026. A saída
consolidada (contagens, histórico Delta, propriedades de retenção, detalhes das tabelas,
comentários de tabelas/colunas e versão de Time Travel) está em
[`databricks_validation_current.json`](databricks_validation_current.json).
O roteiro interpretado e a explicação técnica das escolhas estão em
[`databricks/README.md`](../../databricks/README.md).

## Arquivos de evidência

- [`job_config.json`](job_config.json) — configuração do Job, tarefas, dependências,
  parâmetros (incluindo `executar_ingestao`) e ambientes, no estado atual.
- [`job_run_success.json`](job_run_success.json) — status do run, tarefas, tempos e
  `run_page_url`.
- [`task_outputs.json`](task_outputs.json) — saídas/notebook results das tarefas.
- [`table_comments.json`](table_comments.json) — retorno da consulta de comentários
  das tabelas no Unity Catalog.
- [`github_actions_trigger_run.json`](github_actions_trigger_run.json) — GitHub run
  `52838322853` + Databricks run `864764909286386`.
- [`github_actions_external_run.json`](github_actions_external_run.json) — GitHub run
  `52839978481` + Databricks run `567045615662366`.
- [`scheduled_update_counts.json`](scheduled_update_counts.json) — contagens e
  extrações após as atualizações agendadas.
- [`parquet_optional_validation.json`](parquet_optional_validation.json) — validação do
  notebook opcional de Parquet (staging, tabela Delta opcional e export Gold).
- [`databricks_validation_current.json`](databricks_validation_current.json) — saída
  consolidada dos SQLs do guia `databricks/` (contagens, histórico, retenção e UC).

## Extra opcional — Genie Marketing Performance (dataset sintético; não exigido pelo FT03)

O schema oficial do curso não existe neste workspace. Para fechar a frente de IA, as
cinco tabelas foram provisionadas em `workspace.subscription_demo` com um dataset
**sintético de demonstração**, gerado por
[`scripts/generate_synthetic_subscription_demo.py`](../../scripts/generate_synthetic_subscription_demo.py)
e marcado como sintético nos comentários das tabelas. Ele foi calibrado para reproduzir
os gabaritos do exercício (não é o dado oficial do curso).

- **Genie Space:** `Marketing Performance` — ID `01f2045bdb271eab9ffe0b20845283ab`
- **Tabelas:** `campaigns` (12), `campaign_spend` (288), `customers_clean` (7.230),
  `subscriptions` (7.230), `invoices_clean` (7.230).
- **Configuração aplicada:** 5 tabelas, 4 joins, 10 instruções gerais, 4 medidas SQL
  (Total Spend, CPL, CTR, Churn Rate), descrições/sinônimos de colunas e Trusted Asset
  com CTEs pré-agregadas.
- **Benchmark:** 5 perguntas executadas em **conversas novas** via API, todas
  `COMPLETED` e com respostas aderentes ao gabarito:

| # | Resultado do Genie |
|---|---|
| 1 | CAC por campanha: 40 (Newsletter Nurture) até 2714 (Virtual Industry Summit) |
| 2 | Underperformers: Virtual Industry Summit 0.76, YouTube Pre-roll 0.84, Competitor Keywords 1.05, Facebook Lead Ads 1.39 |
| 3 | Gasto jul–dez/2025: **449.159** |
| 4 | Churn: Marketplace Listing 26.5%, Newsletter Nurture 24.6%, Competitor Keywords 24.1% |
| 5 | Economia **$551.738** e perda de **432** clientes em 2025 |

**Evidências Genie:** [`genie_space_config.json`](genie_space_config.json),
[`genie_space_created.json`](genie_space_created.json),
[`genie_benchmark_results.json`](genie_benchmark_results.json),
[`genie_benchmark_sql_validation.json`](genie_benchmark_sql_validation.json) e
[`synthetic_dataset_summary.json`](synthetic_dataset_summary.json).

> Este Genie pertence ao exercício complementar Marketing Agent; não é requisito
> obrigatório do FT03. Se for usar esse exercício como entrega adicional, substitua o
> dataset sintético pelo ambiente/dataset original (ou mantenha a transparência de que
> se trata de uma demonstração calibrada).

## Extra opcional — Genie climático e AI/BI Dashboard (dados Open-Meteo)

Estes extras foram implementados com os dados reais da API Open-Meteo já carregados nas
tabelas Gold do pipeline. A transcrição oficial trata o dashboard AI/BI como opcional
e Genie/agentes como trabalho futuro fora do FT03, portanto **não são requisitos
obrigatórios**.

### Genie "Clima Brasil — Open-Meteo"

- **Space ID:** `01f204922fb81dabbe2b268a0f07f171`
- **Tabelas:** `gold_fato_clima_diario`, `gold_resumo_meteorologico`,
  `gold_dim_localidade`, `gold_dim_tempo` (`workspace.pipeline_medallion`).
- **Configuração aplicada:** descrições/sinônimos de colunas, joins documentados,
  instruções gerais (período fixo até `2026-12-29`, proibição de `CURRENT_DATE`/`NOW`),
  4 medidas SQL, SQL de exemplo/Trusted Asset e perguntas de amostra.
- **Benchmark:** 5 perguntas executadas em **conversas novas** via API, todas
  `COMPLETED`, com valores conferidos por SQL na Gold:

| # | Pergunta | Resultado |
|---|---|---|
| 1 | Fuso com maior precipitação total | America/Sao_Paulo — **118,5 mm** |
| 2 | Fuso com maior temperatura média | America/Cuiaba — **30,73 °C** |
| 3 | Maior amplitude térmica em um único dia | São Paulo — **14,5 °C** em 2026-12-24 |
| 4 | Temperatura média geral em 2026-12-23 | **28,34 °C** |
| 5 | Maior velocidade máxima de vento | Aeroporto de Fernando de Noronha — **32,5 km/h** em 2026-12-23 |

**Evidências:** [`climate_genie_space_config.json`](climate_genie_space_config.json),
[`climate_genie_space_created.json`](climate_genie_space_created.json),
[`climate_genie_questions.json`](climate_genie_questions.json),
[`climate_genie_benchmark_results.json`](climate_genie_benchmark_results.json) e
[`climate_genie_validation.json`](climate_genie_validation.json).

### Dashboard AI/BI "Clima Brasil — Open-Meteo (Gold)"

- **Dashboard ID:** `01f204925e351cc4a89c7cb1c47bc8e5`
- **Caminho no workspace:**
  `/Users/marcofpereira@msn.com/Clima Brasil — Open-Meteo (Gold).lvdash.json`
- **Criação:** Lakeview API (`POST /api/2.0/lakeview/dashboards`, HTTP 200), warehouse
  `5501c13ea10c94cd`.
- **Verificação:** `GET` confirma `lifecycle_state = ACTIVE`, 1 página, 4 datasets
  (`kpis`, `precipitacao_por_fuso`, `temperatura_diaria`, `ranking_fusos`) e 8 widgets
  (cabeçalho, 3 contadores, barras, linha, tabela de ranking e rodapé).
- **Publicação:** a rota `POST /api/2.0/lakeview/dashboards/{id}/publish` retorna
  `404 ENDPOINT_NOT_FOUND` neste workspace; não há etapa separada de publicação via
  API. O dashboard está criado e ativo no workspace.

**Evidências:** [`climate_dashboard.json`](climate_dashboard.json) (definição
serializada), [`climate_dashboard_created.json`](climate_dashboard_created.json)
(resposta da criação) e [`climate_dashboard_get.json`](climate_dashboard_get.json)
(consulta que confirma `ACTIVE`).

## Guardrails de escopo dos Genies (30/12/2026)

Os dois Genie Spaces receberam, no bloco de instruções gerais, uma regra explícita de
**Escopo e limites**:

- **Climate Genie** (marcador `ESCOPO E LIMITES:`): responder somente sobre os dados
  climáticos do projeto; recusar conhecimento geral/outros domínios; não inventar
  valores; oferecer exemplos de perguntas suportadas.
- **Marketing Genie** (marcador `SCOPE AND LIMITS:`): mesma regra para o domínio de
  marketing (`workspace.subscription_demo`).

Foram testadas duas perguntas abertamente fora do tema em cada Space:

| Space | Pergunta | Resultado |
|---|---|---|
| Climate | “Qual é a capital do Brasil e quando foi inaugurada?” | recusou: “Essa pergunta nao faz parte deste projeto.” + exemplos de perguntas válidas |
| Climate | “Quem ganhou a Copa do Mundo de 2022?” | recusou com a mesma mensagem |
| Marketing | “What is the capital of Brazil and when was it inaugurated?” | recusou: “This question is outside the scope of this project.” |
| Marketing | “Who won the 2022 FIFA World Cup?” | recusou com a mesma mensagem |

Nenhuma resposta trouxe o fato de conhecimento geral; os exemplos oferecidos são do
domínio do projeto. Depois da mudança, os benchmarks foram refeitos: **Climate 5/5**
(valores esperados presentes nas respostas) e **Marketing 6/6** no
`validate_genie_benchmark.py`.

**Evidências:** [`genie_guardrails_validation.json`](genie_guardrails_validation.json),
[`genie_guardrail_questions_climate.json`](genie_guardrail_questions_climate.json),
[`genie_guardrail_questions_marketing.json`](genie_guardrail_questions_marketing.json),
[`climate_genie_guardrail_results.json`](climate_genie_guardrail_results.json) e
[`genie_guardrail_results.json`](genie_guardrail_results.json). As configurações atuais
estão em [`climate_genie_space_config.json`](climate_genie_space_config.json) e
[`genie_space_config.json`](genie_space_config.json).

## Prontidão para o dataset original do exercício complementar (extra)

- **Validação automática do Genie:** `python scripts/validate_genie_benchmark.py`
  aprovou **6/6 critérios** sobre [`genie_benchmark_results.json`](genie_benchmark_results.json)
  (CAC, underperformers, gasto jul–dez, churn e totais de Q5); resumo em
  [`genie_benchmark_validation_summary.json`](genie_benchmark_validation_summary.json).
- **Runner versionado:** `scripts/run_genie_benchmark.py` foi executado com sucesso em
  5 conversas novas (saída temporária validada 6/6; variação de aliases Q5 tratada pelo
  validador).
- **Loader do dataset oficial:** `scripts/replace_subscription_demo.py --confirm-replace`
  foi testado ponta a ponta em um schema temporário com os CSVs sintéticos
  (`upload -> CREATE TABLE -> comentários -> validação`), retornando **8/8 OK**; o schema
  temporário foi removido. Evidência: [`loader_dry_run_validation.json`](loader_dry_run_validation.json).
- **Playbook:** [`docs/genie/official_dataset_migration.md`](../genie/official_dataset_migration.md).
