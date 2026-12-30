# Prints e evidências visuais

Prints reais do workspace capturados em **30/12/2026**, complementares aos scripts SQL
de [`../validacao/`](../validacao) e aos JSONs em
[`docs/evidence/`](../../docs/evidence/README.md). E-mails da conta foram ocultados nas
imagens.

## Inventário

| Arquivo | Requisito comprovado | Status |
|---|---|---|
| [`01_job_dag.png`](01_job_dag.png) | Workflow multi-tarefa: 4 tarefas serverless encadeadas | capturado |
| [`02_run_sucesso.png`](02_run_sucesso.png) | Execução real do Job `864764909286386` com as 4 tarefas `Succeeded` | capturado |
| [`03_landing_volume.png`](03_landing_volume.png) | Landing JSON no Volume UC e diretórios `entidade=...` | capturado |
| [`04_tabelas_uc.png`](04_tabelas_uc.png) | Unity Catalog: 9 tabelas (8 oficiais + 1 opcional) e Volume | capturado |
| [`05_delta_history_time_travel.png`](05_delta_history_time_travel.png) | Histórico Delta (`History`); Time Travel também validado por SQL | capturado |
| [`06_comentarios_colunas.png`](06_comentarios_colunas.png) | Comentários de tabela e colunas no Unity Catalog | capturado |
| [`07_github_actions.png`](07_github_actions.png) | Agendamento/execução via GitHub Actions (`mode=trigger`, `success`) | capturado |
| [`08_parquet_extra.png`](08_parquet_extra.png) | Tabela Delta opcional `extra_parquet_staging_clima_diario` (extra de Parquet) | capturado |

## 01 — DAG do Workflow

![Job DAG com quatro tarefas serverless](01_job_dag.png)

## 02 — Run de sucesso

![Run 864764909286386 com as quatro tarefas concluídas](02_run_sucesso.png)

## 03 — Landing no Volume

![Volume landing_raw_volume e diretórios por entidade](03_landing_volume.png)

## 04 — Tabelas no Unity Catalog

![Schema pipeline_medallion com tabelas e volume](04_tabelas_uc.png)

## 05 — Histórico Delta

![Histórico de versões da tabela gold_resumo_meteorologico](05_delta_history_time_travel.png)

O `VERSION AS OF 22` da `silver_clima_diario` retornando 126 linhas é validado pelo
script [`03_delta_time_travel_retention.sql`](../validacao/03_delta_time_travel_retention.sql).

## 06 — Comentários de tabela e colunas

![Comentários de colunas da gold_resumo_meteorologico](06_comentarios_colunas.png)

## 07 — GitHub Actions

![Execução do workflow de atualização no GitHub Actions](07_github_actions.png)

## 08 — Extra opcional de Parquet

![Tabela Delta opcional criada a partir do Parquet de staging](08_parquet_extra.png)

## Regras para novos prints

1. Capture somente telas reais do workspace, nunca mockups ou imagens geradas.
2. Não mostre tokens, `.env` ou dados pessoais sensíveis.
3. Use PNG, com nome descritivo e relacionado ao requisito comprovado.
4. Se substituir um print, registre na legenda a data e o run de referência.
5. Lembre que os prints **não substituem** os scripts SQL, os JSONs em `docs/evidence/`
   nem os runs reais do Databricks/GitHub.
