# Evidências de execução — Databricks

[![DAG do Job](../assets/dag.svg)](../assets/dag.svg)

[Voltar ao README principal](../../README.md)

Execução real no workspace `https://dbc-c1ca6c1b-bbc0.cloud.databricks.com`
(usuário `marcofpereira@msn.com`) em **30/12/2026**.

## Job e DAG

- **Job:** `FT03_Pipeline_Medallion_OpenMeteo`
- **Job ID:** `1071736327139564`
- **Run ID:** `655257670586366`
- **Resultado:** `TERMINATED / SUCCESS`
- **URL do run:** https://dbc-c1ca6c1b-bbc0.cloud.databricks.com/?o=7474659957537705#job/1071736327139564/run/655257670586366
- **Configuração exportada:** [`job_config.json`](job_config.json)
- **Run exportado:** [`job_run_success.json`](job_run_success.json)
- **Saídas das tarefas:** [`task_outputs.json`](task_outputs.json)

DAG executado com dependências sequenciais:

```text
01_Bronze_Layer  (SUCCESS, ~74 s)
        └──► 02_Silver_Layer  (SUCCESS, ~75 s)
                    └──► 03_Gold_Layer  (SUCCESS, ~74 s)
```

Parâmetro do Job: `run_id = entrega-20261230-01`.

## Ingestão Landing

- `18` arquivos de geocoding + `18` arquivos de forecast + manifesto no Volume
  `workspace.pipeline_medallion.landing_raw_volume/landing/entidade=.../ano=2026/mes=12/dia=30/extracao=entrega-20261230-01/`.
- Período dos dados: `2026-12-23` a `2026-12-29`.
- `0` falhas na ingestão; `23.725` bytes de resposta bruta + manifesto.
- Job disparado via `POST /api/2.1/jobs/run-now` com o mesmo `run_id`.

## Resultado das camadas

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
- **OPTIMIZE:** executado com sucesso via SQL Warehouse em
  `gold_fato_clima_diario` e `gold_resumo_meteorologico` em 30/12/2026
  (`statement execution` → `SUCCEEDED`); o notebook também permite executar via
  widget `executar_manutencao = true`.

## Arquivos de evidência

- [`job_config.json`](job_config.json) — configuração do Job, tarefas, dependências,
  parâmetros e ambientes.
- [`job_run_success.json`](job_run_success.json) — status do run, tarefas, tempos e
  `run_page_url`.
- [`task_outputs.json`](task_outputs.json) — saídas/notebook results das tarefas.
- [`table_comments.json`](table_comments.json) — retorno da consulta de comentários
  das tabelas no Unity Catalog.

## Limitação conhecida desta execução

O workspace não possuía o schema `workspace.subscription_demo` com as cinco tabelas
do exercício de Marketing Genie (`campaigns`, `campaign_spend`, `customers_clean`,
`subscriptions`, `invoices_clean`). Por isso o agente Genie não foi configurado nem
o benchmark das cinco perguntas foi executado nesta rodada; é necessário provisionar
esses dados no workspace ou informar o catálogo/schema correto.
