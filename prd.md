# PRD - Product Requirements Document
## FT03 — Engenharia de Dados no Databricks (escopo oficial) + extra opcional Marketing Genie

## 1. Visão geral e contexto

O escopo oficial do **FT03** consolida a transição de **Análise de Dados para Engenharia
de Dados** no ecossistema Databricks, aplicando boas práticas de engenharia, governança
e orquestração. As entregas obrigatórias são o pipeline medalhão, o Workflow, o
repositório e as evidências, conforme a transcrição e o deck oficiais do desafio.

- **Pipeline oficial:** coleta Open-Meteo, Landing em Volume do Unity Catalog e
  transformação em arquitetura medalhão (Bronze, Silver e Gold) em Delta Lake, com
  ingestão como primeira tarefa do Workflow Databricks.
- **Extras opcionais (não exigidos pelo FT03):** (a) o **Databricks Genie Agent
  "Marketing Performance"** foi implementado a partir de materiais complementares
  (exercício Marketing Agent/Harbourlight) e usa `workspace.subscription_demo.*`;
  (b) com os dados da própria API Open-Meteo, foram criados o Genie **"Clima Brasil —
  Open-Meteo"** (5/5 perguntas de benchmark validadas) e o dashboard AI/BI **"Clima
  Brasil — Open-Meteo (Gold)"** sobre as tabelas Gold. Nenhum deles faz parte dos
  critérios obrigatórios do FT03.

> O pipeline meteorológico não popula as tabelas de marketing; o Genie é uma frente
> independente e opcional, com dataset sintético calibrado enquanto o dataset original
> do exercício complementar não é carregado.

## 2. Objetivos de negócio

- **Automação end-to-end:** extrair, armazenar e transformar os dados da API com o
  mínimo de intervenção manual, de forma agendada e reprodutível.
- **Governança unificada:** rastreabilidade, auditoria e documentação nativas via
  Unity Catalog (catálogo → schema → tabela, comentários e metadados por carga).
- **Confiança analítica:** dados Silver/Gold limpos, tipados, deduplicados e
  idempotentes, com métricas de clima agregadas por fuso horário e mês.
- **Self-service de marketing (extra opcional):** permitir que a equipe consulte
  métricas de campanhas no Genie, com SQL correto e respostas aderentes às definições
  formais.

## 3. Escopo

**Dentro do escopo**

- Ingestão Open-Meteo (geocoding + forecast diário), 18 cidades brasileiras por
  padrão, janela configurável.
- Landing JSON bruto particionada em Volume do Unity Catalog.
- Bronze fiel com metadados; Silver tratada com `MERGE` incremental; Gold analítica
  documentada e otimizada.
- Job Databricks com a ingestão como primeira tarefa (Ingestão → Bronze → Silver → Gold) e
  GitHub Actions para agendamento diário do Job oficial e fallback externo manual de
  carga pela Files API.

**Extras opcionais (não exigidos pelo FT03 oficial)**

- Calibração do Genie Agent de Marketing e Trusted Asset SQL (dataset sintético
  calibrado; migração para o dataset original do exercício é opcional).
- Genie "Clima Brasil — Open-Meteo" com metadados, regras, medidas e Trusted Asset
  sobre a Gold do pipeline.
- Dashboard AI/BI "Clima Brasil — Open-Meteo (Gold)" criado via Lakeview API.
- Notebook opcional de Parquet staging/exportação (`src/extras/05_parquet_staging_export.py`):
  Parquet no Volume para staging a partir da Bronze, Delta opcional de staging e export
  das tabelas Gold, fora do DAG oficial.

**Fora do escopo**

- Carregar o dataset original do exercício complementar Marketing Agent (o extra usa
  dataset sintético calibrado).
- Histórico climático de longo prazo via `archive-api` (extensão futura).

## 4. Requisitos funcionais

| ID | Requisito | Descrição e aceite |
|---|---|---|
| **RF01** | Ingestão resiliente de API REST | Consultar primeiro o geocoding e depois o forecast por cidade; tratar status HTTP, `429/5xx` com retry/backoff, timeouts, JSON inválido e campos/séries ausentes. Suportar recorte por `start_date`/`end_date` e lote de cidades. |
| **RF02** | Landing em Volume UC | Gravar a resposta bruta (bytes originais) em `/Volumes/<catalogo>/<schema>/<volume>/landing/entidade=<entidade>/ano=YYYY/mes=MM/dia=DD/extracao=<run_id>/`; gerar `manifesto.json` com hashes, tamanhos, status e falhas. |
| **RF03** | Bronze fiel em Delta com metadados | Criar `bronze_localidades` e `bronze_clima_diario` em Delta com schema fiel da API, adicionando `nome_arquivo_origem`, `id_execucao`, `data_extracao` e `data_carga_bronze`; carga idempotente por arquivo de origem. |
| **RF04** | Silver tratada com upsert incremental | Gerar `silver_localidades` (grão `id_localidade`) e `silver_clima_diario` (grão `id_localidade`,`data`) explodindo arrays, tipando, limpando nulos nas chaves, deduplicando e aplicando `MERGE INTO`. |
| **RF05** | Gold dimensional, analítica e documentada | Gerar `gold_dim_localidade`, `gold_dim_tempo`, `gold_fato_clima_diario` e `gold_resumo_meteorologico` (grão `fuso_horario`,`ano`,`mes`) com métricas derivadas, acumulados, rankings e pelo menos quatro perguntas de negócio atendidas; comentar tabelas/colunas no Unity Catalog, executar `OPTIMIZE` e demonstrar Time Travel/retenção. |
| **RF06** | Orquestração automática | Job Databricks com tarefas `00_Landing_Ingestion` → `01_Bronze_Layer` → `02_Silver_Layer` → `03_Gold_Layer`, parametrizadas por widgets (`run_id`, `modo_carga`, `catalogo`, `schema`, `volume`, `executar_manutencao`, `executar_vacuum`, `executar_ingestao`). |
| **RF07** | Agendamento e fallback via GitHub Actions | Workflow `.github/workflows/ingestao_api.yml` com cron diário (`0 9 * * *`) e `workflow_dispatch` com `mode`: `trigger` (padrão) chama o Job oficial via Jobs API e aguarda; `external` (fallback manual) ingere no runner, envia ao Volume via Files API e dispara o Job com `executar_ingestao=false` para não duplicar ingestão. |
| **RF08** | **[Extra opcional]** Agente Genie Marketing Performance | Criar o agente em `workspace.subscription_demo` com as 5 tabelas, joins definidos, instruções gerais (data limite `DATE'2025-12-31'`, clientes orgânicos, definições de CAC/RoS/Churn/CPL, agregação prévia antes do JOIN), medidas SQL e o Trusted Asset `04_marketing_agent_trusted_assets.sql`. |
| **RF09** | Qualidade e testes | Aplicar constraints `CHECK` nas tabelas Silver, validar unicidade das chaves após MERGE e manter suíte de testes rápidos/CI (ingestão, SQL, YAML, compilação e layout). |

## 5. Requisitos não funcionais

| ID | Requisito | Descrição |
|---|---|---|
| **RNF01** | Idempotência | Reprocessar a mesma janela/`run_id` não pode duplicar Bronze, Silver ou Gold. Bronze deduplica por arquivo; Silver faz `MERGE` por chave; Gold é recalculada por `CREATE OR REPLACE`. |
| **RNF02** | Governança nativa | Todos os artefatos respeitam a hierarquia de três níveis do Unity Catalog; tabelas e colunas principais comentadas. |
| **RNF03** | Segurança de segredos | Tokens somente em Secrets do GitHub ou variáveis de ambiente locais; `.env` fora do versionamento; nenhum token em logs/código. |
| **RNF04** | Conectividade, agendamento e fallback | A ingestão é um notebook parametrizado e primeira tarefa do Workflow no Databricks (Open-Meteo validada com HTTP 200 no Free Edition). O GitHub Actions agenda o Job oficial diariamente e, se a saída de rede for restrita, o mesmo script roda externamente via `mode=external` e envia ao Volume pela Files API. |
| **RNF05** | Resiliência e observabilidade | Retry/backoff, timeout, manifesto com SHA-256 e status, logs claros; falha em cidade impede o disparo do Job e retorna exit code 1. |
| **RNF06** | Performance e custo | Compute serverless; filtro opcional por `run_id`; `OPTIMIZE` na Gold para compactar arquivos Delta. |
| **RNF07** | Qualidade de dados | Tipagem explícita; nulos de medição preservados; deduplicação determinística pela carga mais recente. |
| **RNF08** | Governança Delta | Time Travel demonstrado (`DESCRIBE HISTORY`/`VERSION AS OF`), retenção configurada (`deletedFileRetentionDuration`/`logRetentionDuration`) e `VACUUM` opt-in. |
| **RNF09** | Modularidade e observabilidade | Funções reutilizáveis, manipulação de parâmetros por widgets, logs estruturados e validação explícita de falhas. |
| **RNF10** | Entrega versionada | Código versionado no GitHub (`main`), workflows de CI e evidências de execução anexadas. |

## 6. Critérios de aceite e entregáveis

1. **Repositório GitHub** no layout acordado (`src/ingestao`, `src/transformacao`,
   `src/app`, `prompts`, `.github/workflows`), sem credenciais expostas.
2. **Documentação técnica:** `README.md` com arquitetura, guia de execução e modelo de
   dados; `spec.md` com DDL/dicionário; `prd.md`; `agents.md`; prompts do Genie.
3. **Código funcional e comentado:** scripts de ingestão e transformação, SQL do Trusted
   Asset e workflow de ingestão.
4. **Evidências de execução no Databricks:** DAG do Job com as quatro tarefas concluídas
   (Ingestão → Bronze → Silver → Gold),
   tabelas das camadas Bronze/Silver/Gold visíveis no Unity Catalog, resultado de
   consultas de validação, constraints e Delta History/Time Travel. Devem ser coletadas
   no workspace após a execução (o repositório não contém credenciais nem screenshots).
   A atualização agendada também foi validada: GitHub Actions `52838322853` → Job
   `864764909286386` (`mode=trigger`) e GitHub Actions `52839978481` → Job
   `567045615662366` (`mode=external`, `executar_ingestao=false`), ambos `SUCCESS`.
5. **[Extra opcional — não exigido pelo FT03] Agente Genie calibrado:** respostas corretas às 5 perguntas de benchmark, em chats
   novos:

   | # | Pergunta | Resposta esperada |
   |---|---|---|
   | 1 | CAC por campanha | 12 campanhas, de Newsletter Nurture ($40) a Virtual Industry Summit ($2,714). |
   | 2 | Campanhas underperforming | Facebook Lead Ads (1.39), Competitor Keywords (1.05), YouTube Pre-roll (0.84), Virtual Industry Summit (0.76). |
   | 3 | Gasto nos últimos 6 meses | **$449,159** (jul/2025 a dez/2025). |
   | 4 | Churn por campanha | Maior: Marketplace Listing (26.5%); menor: Virtual Industry Summit (12.1%). |
   | 5 | Parar campanhas custosas em 2025 | Economia **$551,738** (64.9% de $849,978); perda de **432 clientes** (20.2% de 2,143). |

## 7. Riscos e mitigações

| Risco | Mitigação |
|---|---|
| Bloqueio de internet no Free Edition | Ingestão dentro do Workflow quando a API é acessível (validado); fallback externo GitHub Actions/local + Files API + Jobs API. |
| Indisponibilidade/limite da API pública | Retry com backoff, respeito a `Retry-After`, pausa entre chamadas, falha explícita e manifesto. |
| Duplicidade em reprocessamentos | Chaves de MERGE, `ROW_NUMBER` por carga mais recente e recálculo determinístico da Gold. |
| Respostas incorretas do Genie (extra) | Instruções rígidas, joins documentados, medidas customizadas e Trusted Asset com CTEs pré-agregadas. |
| Credenciais expostas | `.env` ignorado, GitHub Secrets, nenhum token em código/log. |
