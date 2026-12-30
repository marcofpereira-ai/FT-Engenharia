# Guia de validação no Databricks — FT03

[Voltar ao README principal](../README.md)

Este guia centraliza **como comprovar a entrega no Databricks** e **por que cada escolha
técnica foi feita**. Ele é um índice de validação: o código executável continua em
[`src/`](../src), as evidências exportadas em
[`docs/evidence/`](../docs/evidence/README.md) e a operação detalhada em
[`docs/runbook.md`](../docs/runbook.md).

> Para a **apresentação ao vivo**, use o roteiro cronometrado em
> [`apresentacao.md`](apresentacao.md). Este README é o material de consulta e backup.

## 1. Escopo: obrigatório x extra

**Obrigatório no FT03 (escopo oficial):** pipeline medalhão com landing no Volume do
Unity Catalog, Bronze/Silver/Gold em Delta Lake, API REST com mais de uma entidade,
Workflow multi-tarefa, notebooks parametrizados, governança no Unity Catalog, Delta
Time Travel/retenção/manutenção, repositório público, README técnico e evidências de
execução.

**Extras opcionais implementados neste repositório:**

- Genie Marketing Performance (dataset sintético de demonstração);
- Genie "Clima Brasil — Open-Meteo" e dashboard AI/BI sobre a Gold;
- notebook `src/extras/05_parquet_staging_export.py` (Parquet staging/exportação).

Os extras não substituem os entregáveis oficiais. O dashboard AI/BI, inclusive, é
opcional nos materiais do desafio.

## 2. Ambiente de referência

| Item | Valor |
|---|---|
| Workspace | `https://dbc-c1ca6c1b-bbc0.cloud.databricks.com` |
| Catálogo / schema | `workspace` / `pipeline_medallion` |
| Volume | `workspace.pipeline_medallion.landing_raw_volume` |
| SQL Warehouse | `5501c13ea10c94cd` |
| Job oficial | `FT03_Pipeline_Medallion_OpenMeteo` — ID `1071736327139564` |
| Agendamento externo | [`.github/workflows/ingestao_api.yml`](../.github/workflows/ingestao_api.yml) |
| Runs oficiais de referência | `654808806491368` (inicial), `864764909286386` (GitHub `trigger`), `567045615662366` (GitHub `external`) |
| Janela de dados atual | `2026-12-23` a `2026-12-29` |
| Tabelas no schema | 8 oficiais + 1 opcional de staging Parquet |

> **Credenciais:** nenhum token, senha ou `.env` é versionado. Ao gerar prints, não
> mostre credenciais; se quiser, oculte o e-mail da conta e IDs pessoais.

## 3. Onde está cada artefato

| Requisito | Código / artefato | Evidência exportada | Como validar no Databricks |
|---|---|---|---|
| API REST e landing JSON bruto | [`src/ingestao/00_landing_api_ingestion.py`](../src/ingestao/00_landing_api_ingestion.py) | [`job_config.json`](../docs/evidence/job_config.json), [`task_outputs.json`](../docs/evidence/task_outputs.json) | Catalog → Volume → `landing_raw_volume/landing/` |
| Bronze Delta fiel | [`src/transformacao/01_bronze_layer.py`](../src/transformacao/01_bronze_layer.py) | Contagens e run de sucesso | SQL `01_contagens.sql` |
| Silver tratada e incremental | [`src/transformacao/02_silver_layer.py`](../src/transformacao/02_silver_layer.py) | [`job_run_success.json`](../docs/evidence/job_run_success.json) | SQL `01` e `02` |
| Gold dimensional e analítica | [`src/transformacao/03_gold_layer.py`](../src/transformacao/03_gold_layer.py) | [`table_comments.json`](../docs/evidence/table_comments.json), [`gold_model.svg`](../docs/assets/gold_model.svg) | SQL `01`, `02` e `04` |
| Workflow de 4 tarefas | Job `FT03_Pipeline_Medallion_OpenMeteo` | [`job_config.json`](../docs/evidence/job_config.json), [`job_run_success.json`](../docs/evidence/job_run_success.json), [`dag.svg`](../docs/assets/dag.svg) | Jobs & Pipelines → abrir o Job |
| Agendamento GitHub Actions | [`ingestao_api.yml`](../.github/workflows/ingestao_api.yml) | [`github_actions_trigger_run.json`](../docs/evidence/github_actions_trigger_run.json), [`github_actions_external_run.json`](../docs/evidence/github_actions_external_run.json) | Actions → “Atualizacao diaria Open-Meteo -> Databricks” |
| Delta: Time Travel, retenção e manutenção | SQLs e notebooks | [`parquet_optional_validation.json`](../docs/evidence/parquet_optional_validation.json), seção de governança em [`docs/evidence/README.md`](../docs/evidence/README.md) | SQL `03` e `05` |
| Comentários no Unity Catalog | Comentários aplicados pelos notebooks | [`table_comments.json`](../docs/evidence/table_comments.json) | SQL `04` |
| Parquet opcional (extra) | [`05_parquet_staging_export.py`](../src/extras/05_parquet_staging_export.py) | [`parquet_optional_validation.json`](../docs/evidence/parquet_optional_validation.json) | SQL `06` |
| Genie Marketing (extra) | [`agents.md`](../agents.md), [`prompts/marketing_genie_prompts.md`](../prompts/marketing_genie_prompts.md) | [`genie_space_config.json`](../docs/evidence/genie_space_config.json), [`genie_benchmark_results.json`](../docs/evidence/genie_benchmark_results.json) | Genie Agents → Marketing Performance |
| Climate Genie e dashboard (extras) | Configurações em `docs/evidence/climate_*` | [`climate_genie_benchmark_results.json`](../docs/evidence/climate_genie_benchmark_results.json), [`climate_dashboard_get.json`](../docs/evidence/climate_dashboard_get.json) | Genie Agents e Dashboards |

## 4. Roteiro de validação passo a passo

Os SQLs de leitura de `validacao/` foram executados no warehouse `5501c13ea10c94cd` em
30/12/2026; a saída consolidada dessa validação está em
[`docs/evidence/databricks_validation_current.json`](../docs/evidence/databricks_validation_current.json).

### Passo 1 — Job e DAG

1. Abra **Jobs & Pipelines** e o Job `FT03_Pipeline_Medallion_OpenMeteo`.
2. Confira o DAG sequencial:

```text
00_Landing_Ingestion → 01_Bronze_Layer → 02_Silver_Layer → 03_Gold_Layer
```

3. Confira um run `SUCCESS`: **864764909286386** (acionado pelo GitHub no modo
   `trigger`) ou o run inicial **654808806491368**.
4. Nos parâmetros do Job, confira `run_id` (default vazio) e `executar_ingestao`
   (default `true`). No fallback externo do GitHub, `executar_ingestao=false` faz a
   tarefa 00 apenas validar e retornar.
5. Confira que as tarefas usam ambiente serverless com `environment spec.client = "2"`.

### Passo 2 — Landing no Volume

Abra **Catalog → workspace → pipeline_medallion → landing_raw_volume → landing**.
Para cada extração deve existir:

```text
entidade=localidades/ano=2026/mes=12/dia=30/extracao=<run_id>/
entidade=clima_diario/ano=2026/mes=12/dia=30/extracao=<run_id>/
entidade=_controle/ano=2026/mes=12/dia=30/extracao=<run_id>/manifesto.json
```

Cada extração tem 18 arquivos de localidades + 18 de clima + manifesto. O `run_id`
identifica a partição e permite reprocessar uma extração específica.

### Passo 3 — Contagens por camada

No SQL Editor, conecte o warehouse `5501c13ea10c94cd` e execute
[`validacao/01_contagens.sql`](validacao/01_contagens.sql).

Contagens de referência após as 4 extrações de 30/12/2026:

| Tabela | Linhas |
|---|---:|
| `bronze_localidades` | 72 |
| `bronze_clima_diario` | 72 |
| `silver_localidades` | 18 |
| `silver_clima_diario` | 126 |
| `gold_dim_localidade` | 18 |
| `gold_dim_tempo` | 7 |
| `gold_fato_clima_diario` | 126 |
| `gold_resumo_meteorologico` | 12 |
| `extra_parquet_staging_clima_diario` (opcional) | 126 |

**Importante:** a Bronze cresce uma linha por arquivo/extração. O agendamento diário
adiciona novas extrações; por isso as contagens da Bronze podem ser maiores no futuro.
Silver e Gold mantêm o grão deduplicado.

### Passo 4 — Qualidade, chaves e constraints

Execute [`validacao/02_qualidade_e_chaves.sql`](validacao/02_qualidade_e_chaves.sql).
Valide:

- `chaves_nulas = 0` nas chaves das tabelas Silver;
- `chaves_distintas = total` em `silver_localidades` e `silver_clima_diario`;
- `SHOW TBLPROPERTIES` da Silver contendo `delta.constraints.chk_...`;
- intervalo de datas dentro da janela extraída.

### Passo 5 — Delta Lake: histórico, Time Travel, retenção e manutenção

Execute [`validacao/03_delta_time_travel_retention.sql`](validacao/03_delta_time_travel_retention.sql).
Validado em 30/12/2026:

- `DESCRIBE HISTORY` da Silver mostra `CREATE TABLE AS SELECT`, `MERGE`, constraints e
  `VACUUM START/END` entre as versões;
- `SELECT COUNT(*) FROM silver_clima_diario VERSION AS OF 22` retornou **126** linhas;
- `DESCRIBE DETAIL` de `gold_fato_clima_diario` mostra retenção de arquivos de **7 dias**
  e de log de **30 dias**;
- `VACUUM ... RETAIN 168 HOURS` foi executado nas 6 tabelas Silver/Gold, preservando a
  janela de Time Travel de 7 dias.

O script [`validacao/05_manutencao_optimize_vacuum.sql`](validacao/05_manutencao_optimize_vacuum.sql)
traz consultas de manutenção e comandos opcionais comentados. Evite rodar `VACUUM` sem
necessidade; o Job usa `executar_vacuum=false` por padrão.

### Passo 6 — Governança e comentários no Unity Catalog

Execute [`validacao/04_unity_catalog_comentarios.sql`](validacao/04_unity_catalog_comentarios.sql).
Confira:

- as 8 tabelas oficiais aparecem em `workspace.information_schema.tables` com
  `comment` preenchido;
- `gold_resumo_meteorologico` tem 21 colunas comentadas;
- a tabela opcional `extra_parquet_staging_clima_diario` também está comentada;
- o Volume e o schema estão na hierarquia de três níveis do Unity Catalog.

### Passo 7 — Agendamento no GitHub Actions

Abra **GitHub → Actions → “Atualizacao diaria Open-Meteo -> Databricks”**.
O workflow:

- roda no cron `0 9 * * *` (09:00 UTC / 06:00 de Brasília) e por `workflow_dispatch`;
- no modo padrão `trigger`, chama o Job oficial via Jobs API e aguarda a conclusão;
- no modo manual `external`, ingere a Open-Meteo no runner, envia pela Files API e
  dispara o Job com `executar_ingestao=false` e `--wait`;
- mantém secrets no GitHub Actions, sem credenciais no repositório.

Runs de referência: GitHub `52838322853` → Job `864764909286386` (modo `trigger`) e
GitHub `52839978481` → Job `567045615662366` (modo `external`). Evidências em
[`github_actions_trigger_run.json`](../docs/evidence/github_actions_trigger_run.json) e
[`github_actions_external_run.json`](../docs/evidence/github_actions_external_run.json).

> Agendamentos do GitHub podem atrasar e são desativados após 60 dias sem atividade no
> repositório. Em Free Edition, respeite a cota diária de compute.

### Passo 8 — Extras opcionais

Pule este passo se o objetivo for validar somente o escopo obrigatório do FT03.

- **Parquet:** execute [`validacao/06_parquet_opcional.sql`](validacao/06_parquet_opcional.sql).
  Confira 126 linhas no Parquet de staging, 126 na Delta opcional
  `extra_parquet_staging_clima_diario` e os exports Gold 18/7/126/12.
- **Genie Marketing Performance:** consulte [`agents.md`](../agents.md) e o benchmark
  em [`genie_benchmark_results.json`](../docs/evidence/genie_benchmark_results.json).
  O dataset é sintético e está identificado como demonstração.
- **Climate Genie:** Space `01f204922fb81dabbe2b268a0f07f171`; benchmark 5/5 em
  [`climate_genie_benchmark_results.json`](../docs/evidence/climate_genie_benchmark_results.json).
- **Dashboard AI/BI:** ID `01f204925e351cc4a89c7cb1c47bc8e5`, estado `ACTIVE`; a rota de
  publish retornou `404 ENDPOINT_NOT_FOUND` neste workspace, então ele está criado/ativo
  para abertura na UI, sem etapa separada de publicação via API.

## 5. Explicação técnica das escolhas

### 5.1 Ingestão: JSON bruto em vez de já gravar Parquet

A Landing mantém os **bytes originais** da Open-Meteo para auditoria, reprodutibilidade
e eventual reprocessamento. Qualquer normalização fica para Bronze/Silver. O ganho de
converter JSON para Parquet cedo demais seria pequeno neste volume (18 cidades) e
reduziria a fidelidade da fonte. O Parquet entra como **extra** de staging/exportação,
sem substituir a Landing.

### 5.2 Bronze, Silver e Gold

- **Bronze:** schema fiel à API, sem regra de negócio; um registro por arquivo; metadados
  de auditoria (`nome_arquivo_origem`, `id_execucao`, `data_extracao`,
  `data_carga_bronze`). A carga é idempotente por arquivo de origem.
- **Silver:** explode arrays, tipa, limpa nulos nas chaves, deduplica pela carga mais
  recente e aplica `MERGE` por chave natural. As constraints `CHECK` ficam na Silver
  porque é a primeira camada com dados tabulares e tipados.
- **Gold:** modelo dimensional (`dim_localidade`, `dim_tempo`, `fato_clima_diario`) e
  mart mensal (`resumo_meteorologico`) com métricas derivadas, acumulados e rankings.
  Isso atende às quatro perguntas de negócio e deixa o consumo para BI/Genie mais simples.

### 5.3 Por que Delta Lake

Delta Lake adiciona ao Parquet transações ACID, log de transações, Time Travel, `MERGE`,
schema enforcement e manutenção (`OPTIMIZE`/`VACUUM`). Como o Delta já grava Parquet
internamente, **não é necessário criar arquivos Parquet manualmente** para cumprir o
requisito de armazenamento colunar. Também não se deve gravar Parquet diretamente no
diretório interno de uma tabela Delta: isso pode divergir do `_delta_log`.

### 5.4 Retenção, Time Travel e VACUUM

A retenção de arquivos de 7 dias e de log de 30 dias mantém o Time Travel demonstrável.
O `VACUUM ... RETAIN 168 HOURS` foi executado de forma controlada e o widget
`executar_vacuum` fica `false` por padrão no Job, para não encurtar acidentalmente a
janela de recuperação.

### 5.5 Unity Catalog

O pipeline usa catálogo → schema → volume/tabelas, comentários de tabela/coluna e
Volume UC para a Landing. Isso centraliza governança, descoberta e controle de acesso
sem criar um schema separado para cada camada (a separação é feita por nomenclatura
`bronze_`, `silver_`, `gold_` e pela posição no DAG).

### 5.6 Serverless do Databricks Free Edition

- O Job usa `environment spec.client = "2"`.
- O código evita `spark._jvm` e `input_file_name()`/`_metadata` em UC serverless; a
  origem é anexada como literal por arquivo lido e o Volume é percorrido com
  `dbutils.fs.ls`.
- A ingestão foi validada com HTTP 200 de dentro do serverless. O GitHub Actions é
  agendador e fallback, não uma dependência do fluxo oficial.

### 5.7 Orquestração e idempotência

O DAG oficial tem 4 tarefas sequenciais. `run_id` restringe Bronze/Silver a uma extração
e permite reprocessamento; a Gold recalcula a partir de toda a Silver. O parâmetro
`executar_ingestao=false` evita duplicar a ingestão quando o fallback externo já enviou
os arquivos. Reexecuções não duplicam chaves na Silver nem na Gold.

### 5.8 Parquet opcional

O notebook `05_parquet_staging_export.py` demonstra:

- **staging** da Bronze para Parquet tabular no Volume;
- **Parquet → Delta** via `CREATE OR REPLACE TABLE ... USING DELTA AS SELECT ... FROM parquet`;
- **export** das tabelas Gold para Parquet, para interoperabilidade.

Ele fica fora do DAG oficial, não altera as 8 tabelas oficiais e não é necessário para
o FT03. Serve como resposta técnica caso o requisito seja "usar Parquet", não como
substituto do Delta.

### 5.9 Genie e dashboard

O Genie de Marketing é um extra dos materiais complementares; o dataset atual é
sintético calibrado e está marcado como tal. O Climate Genie e o dashboard usam os dados
reais da API, mas também são extras opcionais. O benchmark 5/5 do Climate Genie foi
conferido por SQL na Gold; o dashboard está `ACTIVE` no workspace e não teve publicação
separada via API.

Ambos os Spaces têm instrução explícita de **Escopo e limites**: são agentes de dados,
não assistentes de conhecimento geral. Perguntas fora do domínio (por exemplo, capital
do Brasil, Copa do Mundo) são recusadas e o Genie oferece exemplos de perguntas do
projeto. Os testes e os benchmarks pós-guardrail estão em
[`genie_guardrails_validation.json`](../docs/evidence/genie_guardrails_validation.json):
Climate 5/5 e Marketing 6/6 no validador.

## 6. Prints e evidências visuais

O inventário e as instruções de captura estão em
[`prints/README.md`](prints/README.md). Os oito prints reais de 30/12/2026 já estão
versionados em `prints/`. Eles são **complementares** aos scripts SQL, aos JSONs em
`docs/evidence/` e aos runs reais; não substituem nenhum deles.

Regras ao capturar:

1. use telas reais do workspace, nunca mockups;
2. não mostre tokens, `.env` ou dados sensíveis;
3. oculte e-mail/identificador pessoal se desejar;
4. nomeie o arquivo pelo requisito comprovado;
5. registre data e run de referência na legenda.

## 7. Reprodução e testes

```bash
python -m pip install -r requirements-dev.txt
python -m pyflakes src tests scripts
python -m pytest -q
```

A suíte atual tem **22 testes** rápidos, sem Spark/rede, e valida estrutura, YAML,
SQL do Trusted Asset, payload do `run-now`, notebook opcional de Parquet e layout.
O guia de execução completo, com criação do Job, agendamento, SQL de operação e
troubleshooting, está em [`docs/runbook.md`](../docs/runbook.md).

## 8. Limitações e pontos de atenção

- O dashboard AI/BI é opcional nos materiais oficiais; sua rota de publish retornou
  `404` neste workspace.
- O Marketing Genie usa dataset sintético calibrado; o dataset original do exercício
  complementar não está no workspace.
- A Bronze cresce com novas extrações; compare sempre Silver/Gold após atualizações.
- Agendamentos do GitHub podem atrasar e são desativados após 60 dias sem atividade.
- O notebook de Parquet é opcional e deve ser executado fora do DAG oficial; não
  adicione uma tabela de staging às evidências oficiais sem explicar que é extra.
