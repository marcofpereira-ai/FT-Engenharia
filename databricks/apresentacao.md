# Roteiro de apresentação — FT03 no Databricks

[Voltar ao guia de validação](README.md)

Este roteiro é para a **apresentação ao vivo compartilhando a tela no Databricks**.
Use o [guia de validação](README.md) como mapa e os prints/SQLs como backup; não leia o
guia durante a demo. O foco é mostrar **decisões de engenharia e evidências**, não apenas
que o pipeline executa.

## Frase de abertura (30 segundos)

> “Vou mostrar em poucos minutos um pipeline medalhão completo no Databricks: da API
> pública Open-Meteo até o consumo analítico na Gold. Mais do que mostrar que roda, vou
> explicar as decisões de engenharia, a governança e como cada entrega pode ser
> comprovada.”

## Antes de começar — checklist de 2 minutos

- [ ] Deixar abertas, nesta ordem, as abas: **Job**, **Volume de Landing**, **Catálogo**,
  **SQL Editor** e **GitHub Actions**.
- [ ] No Job, deixar selecionada a aba **Tasks** (DAG) e um run de sucesso à mão:
  `864764909286386`.
- [ ] Deixar os SQLs prontos no SQL Editor — não digitar ao vivo:
  [`validacao/01_contagens.sql`](validacao/01_contagens.sql),
  [`validacao/02_qualidade_e_chaves.sql`](validacao/02_qualidade_e_chaves.sql),
  [`validacao/03_delta_time_travel_retention.sql`](validacao/03_delta_time_travel_retention.sql),
  [`validacao/04_unity_catalog_comentarios.sql`](validacao/04_unity_catalog_comentarios.sql)
  e a consulta de negócio abaixo.
- [ ] Testar o compartilhamento de tela, som e conexão; silenciar notificações.
- [ ] Ter em mãos os prints em [`prints/`](prints/README.md) e os JSONs em
  [`docs/evidence/`](../docs/evidence/README.md) como plano B.
- [ ] Confirmar a versão atual do run no Job; se o horário permitir, não executar nada
  novo durante a apresentação.

Consulta rápida de negócio para a demo (Gold):

```sql
SELECT fuso_horario,
       ROUND(SUM(precipitacao_total_mm), 1) AS chuva_total_mm
FROM workspace.pipeline_medallion.gold_fato_clima_diario
GROUP BY fuso_horario
ORDER BY chuva_total_mm DESC
LIMIT 5;
```

Resultado esperado na janela atual: America/Sao_Paulo **118,5 mm**;
America/Porto_Velho **112,3 mm**; America/Manaus **87,8 mm**.

## Roteiro de 8 minutos

| Tempo | Tela | Fala-chave e ação |
|---:|---|---|
| 0:00–0:40 | Contexto | Fonte Open-Meteo (geocoding + forecast), 18 cidades, janela de 7 dias. Dizer que o escopo obrigatório é o pipeline medalhão; Genie e dashboard são extras. |
| 0:40–1:30 | Arquitetura (pode ser o DAG) | “Landing em JSON bruto no Volume UC → Bronze fiel em Delta → Silver tipada com `MERGE` → Gold dimensional + mart mensal.” Explicar por que JSON bruto na Landing: fidelidade, auditoria e possibilidade de reprocessar. |
| 1:30–3:00 | Jobs & Pipelines | Abrir o Job `FT03_Pipeline_Medallion_OpenMeteo` (ID `1071736327139564`), mostrar o DAG de 4 tarefas e o run `864764909286386` `Succeeded`; mostrar o parâmetro `run_id` e `executar_ingestao`; citar serverless e o fluxo de dependências. |
| 3:00–3:40 | Volume | Catalog → `landing_raw_volume` → `landing`: mostrar `entidade=localidades`, `entidade=clima_diario` e `entidade=_controle`; citar o manifesto com SHA-256 e `run_id` como partição. |
| 3:40–4:40 | SQL Editor | Rodar `01_contagens.sql`: Bronze 72/72, Silver 18/126, Gold 18/7/126/12 (a Bronze cresce com novas extrações). Rodar a consulta de negócio da Gold. Se der tempo, mostrar unicidade: 18/18 e 126/126. |
| 4:40–5:30 | SQL Editor | Mostrar `03_delta_time_travel_retention.sql`: `VERSION AS OF 22` retornando 126 linhas, histórico, retenção de 7/30 dias e `VACUUM START/END`. Explicar que `VACUUM` tem retenção de 168 horas e fica desligado por default no Job (`executar_vacuum=false`). |
| 5:30–6:10 | Catálogo | Mostrar o schema com as 8 tabelas oficiais + a opcional de Parquet, os comentários de tabela e a tabela `gold_resumo_meteorologico` com 21 colunas comentadas. Reforçar a hierarquia catálogo → schema → tabela/volume. |
| 6:10–6:40 | GitHub Actions | Mostrar o run `52838322853` (`success`): o workflow roda às 09:00 UTC (06:00 de Brasília), dispara o Job oficial no modo `trigger` e aguarda. Explicar o modo `external` como fallback manual via Files API, com `executar_ingestao=false` para não duplicar a ingestão. |
| 6:40–7:20 | Decisões | Falas de senioridade: idempotência por camada; `MERGE` por chave natural; constraints na Silver; tratamento específico do serverless; Bronze crescente é uma decisão de auditoria; o que ficou fora do escopo e por quê. |
| 7:20–8:00 | Fechamento | “Entrega reproduzível, governada e evidenciada.” Citar próximos passos: alertas/monitoramento, quarentena de dados inválidos, `archive-api` para histórico, CI/CD de deploy e evolução de escala. Mencionar extras em uma frase, sem abrir. |

## Versão de 5 minutos

Se o tempo for curto, corte o detalhamento de Unity Catalog, GitHub Actions e extras:

| Tempo | Tela | Foco |
|---:|---|---|
| 0:00–0:30 | Contexto | Fonte, 18 cidades, escopo oficial e extras. |
| 0:30–1:30 | DAG | Arquitetura medalhão + decisões principais; run de sucesso. |
| 1:30–2:40 | Volume + SQL | Landing e contagens; mostrar Bronze/Silver/Gold e uma consulta de negócio. |
| 2:40–3:50 | SQL | Qualidade/unicidade e uma pergunta de negócio da Gold. |
| 3:50–4:40 | Delta | `VERSION AS OF 22`, retenção e `VACUUM`. |
| 4:40–5:00 | Fechamento | Limitações, próximos passos e valor entregue. |

## Frases que transmitem maturidade técnica

- “A Landing ficou em JSON bruto por decisão de fidelidade e auditoria; o Delta já
  persiste em Parquet internamente, então não forcei um Parquet manual no fluxo oficial.”
- “Minha garantia de idempotência é por camada: Bronze por arquivo de origem, Silver
  com `MERGE` por chave natural e Gold recalculada a partir da Silver.”
- “No serverless evitei `spark._jvm` e `input_file_name()`/`_metadata`; o caminho de
  origem é anexado como literal na leitura de cada arquivo.”
- “A ingestão roda na tarefa 00 do Databricks; o GitHub Actions é agendador e fallback.
  O parâmetro `executar_ingestao=false` evita duplicar a ingestão no fallback externo.”
- “A Bronze cresce porque guarda extrações; Silver e Gold mantêm o grão. É um trade-off
  consciente entre auditoria e volume.”
- “Não misturo o que é obrigatório com o que é extra: Genie, dashboard e Parquet staging
  estão separados e não substituem o pipeline medalhão.”

## Perguntas prováveis (respostas curtas)

1. **Por que Open-Meteo e quais endpoints?**
   API pública sem chave, com geocoding e forecast; gerou duas entidades relacionadas e
   JSON aninhado, atendendo ao recorte por datas.
2. **Por que a Landing não é Parquet?**
   O JSON bruto preserva a fonte e o reprocessamento. Delta já usa Parquet como
   armazenamento interno; o notebook de Parquet é um extra de staging/exportação.
3. **Por que Delta e não Parquet puro?**
   Delta acrescenta transações ACID, Time Travel, `MERGE`, schema enforcement e
   governança no Unity Catalog.
4. **Como você evita duplicidade em reprocessamentos?**
   Bronze idempotente por arquivo; Silver com `MERGE` por chave natural e deduplicação
   pela carga mais recente; Gold recalculada.
5. **Como garante a qualidade dos dados?**
   Tipagem explícita, filtro de nulos nas chaves, constraints `CHECK` na Silver,
   validação de unicidade e testes automatizados no repositório.
6. **Como funciona o agendamento?**
   GitHub Actions às 09:00 UTC chama o Job oficial via `run-now` e aguarda; o fallback
   manual `external` envia pela Files API e dispara o Job sem repetir a ingestão.
7. **E se a API falhar?**
   Retry/backoff para `429/5xx`, timeout, validação de JSON e manifesto; com falhas o
   script retorna exit code 1 e o Job não é disparado.
8. **Por que a Bronze tem 72 linhas e a Silver só 18/126?**
   A Bronze guarda uma linha por arquivo/extração (4 extrações × 18); a Silver
   deduplica pelo grão `id_localidade` e `id_localidade + data`.
9. **Quais foram as limitações do Free Edition?**
   Compute serverless e cota diária. A solução usa serverless `client=2`, evita APIs
   incompatíveis e mantém a ingestão dentro do Databricks; o fallback externo cobre
   restrição de saída de rede.
10. **Genie e dashboard são obrigatórios?**
    Não. São extras dos materiais complementares/opcionais. O Marketing Genie usa
    dataset sintético calibrado; o dashboard está criado/ativo no workspace, mas a rota
    de publish retornou `404` neste ambiente.
11. **O que você faria em produção/maior escala?**
    Alertas e observabilidade, expectativas de qualidade/quarentena, deploy dos notebooks
    via CI/CD, catálogo/lineage, política de retenção, orquestração de mais fontes e
    avaliação de streaming conforme o caso de uso.
12. **Por que não streaming?**
    O volume e a frequência atuais são de carga diária; batch é mais simples e barato.
    Streaming só entraria com requisito de latência que justificasse o custo.
13. **O Genie responde perguntas gerais?**
    Não. Ele é um agente de dados com guardrail de escopo: recusa conhecimento geral
    (testado com capital do Brasil e Copa do Mundo) e oferece exemplos de perguntas do
    projeto; evidência em
    [`genie_guardrails_validation.json`](../docs/evidence/genie_guardrails_validation.json).

## Plano B para a demo

Se o Databricks ou o GitHub Actions falharem durante a apresentação:

1. Mostre o print correspondente em [`prints/README.md`](prints/README.md): DAG, run,
   Volume, tabelas, histórico, comentários e GitHub Actions.
2. Se o SQL Editor não responder, mostre a saída em
   [`docs/evidence/databricks_validation_current.json`](../docs/evidence/databricks_validation_current.json)
   e os scripts em [`validacao/`](validacao).
3. Se o Workspace estiver lento, cite os run IDs e URLs versionados no
   [`docs/evidence/README.md`](../docs/evidence/README.md).
4. Mantenha a calma e diga o que você faria em produção: monitoramento, alertas e
   runbooks.

## O que evitar

- Ler o guia de validação durante a demo ou rolar código dos notebooks sem necessidade.
- Começar pelos extras (Genie/dashboard) antes do pipeline oficial.
- Exibir tokens, `.env`, e-mails ou dados pessoais.
- Afirmar que o dashboard foi “publicado” — ele está criado/ativo, sem publish via API.
- Prometer streaming ou histórico longo que não foi implementado; trate como próximos
  passos.
- Decorar números sem entender a origem: cite as contagens como “estado atual, após as
  extrações de 30/12/2026; a Bronze cresce com novas execuções”.

## Fechamento "chave de ouro" (45–60 segundos)

Use o **Genie climático** (dados reais da API), não o Marketing Genie (dataset
sintético), e faça a pergunta em um chat novo. A sequência tem três atos: a resposta em
linguagem natural, a prova na Gold e a frase de encerramento.

### Ato 1 — a pergunta ao Genie

> **“Qual cidade teve a maior amplitude térmica em um único dia no período?”**

Resposta esperada: **São Paulo, 14,5 °C em 2026-12-24**.

Essa pergunta é boa porque exige métrica derivada, filtro por período e ranking — não é
uma consulta trivial.

### Ato 2 — a prova na Gold

Mostre a consulta equivalente no SQL Editor (resultado já verificado):

```sql
SELECT l.nome_localidade,
       f.data,
       f.amplitude_termica_c
FROM workspace.pipeline_medallion.gold_fato_clima_diario f
JOIN workspace.pipeline_medallion.gold_dim_localidade l
  ON f.id_localidade = l.id_localidade
ORDER BY f.amplitude_termica_c DESC
LIMIT 1;
```

Resultado: **São Paulo | 2026-12-24 | 14.5**.

Diga em seguida: “A pergunta é em linguagem natural, mas a resposta vem de uma métrica
derivada da Gold; a Gold nasceu da Silver com `MERGE`, que deduplicou a Bronze, que
preservou o JSON bruto da Landing — tudo em Delta Lake, com Time Travel e governança no
Unity Catalog.”

### Ato 3 — a fala de fechamento

> “A pergunta em linguagem natural é a cereja do bolo. O bolo é o pipeline medalhão
> governado que garante que a resposta seja confiável, reproduzível e auditável. Se
> amanhã alguém questionar esse número, eu consigo mostrar a query na Gold, voltar uma
> versão no Delta com Time Travel e chegar até o JSON original da Landing.”

Feche com o próximo passo:

> “Como evolução para produção, eu adicionaria monitoramento, alertas, expectativas de
> qualidade e automação de deploy.”

**Plano B:** se o Genie não responder ao vivo, mostre a resposta versionada em
[`climate_genie_benchmark_results.json`](../docs/evidence/climate_genie_benchmark_results.json)
e a conferência em
[`climate_genie_validation.json`](../docs/evidence/climate_genie_validation.json), depois
rode o SQL acima. Se o tempo acabar, use o fechamento de engenharia da seção seguinte.

## Fechamento sugerido

> “O que entreguei foi um pipeline reproduzível e governado, com evidências que
> qualquer pessoa pode reexecutar por SQL e pelos runs do Databricks. As decisões
> principais foram preservar o JSON bruto na Landing, usar Delta com `MERGE` e
> constraints na Silver, e separar claramente o escopo obrigatório dos extras. Como
> próximos passos eu evoluiria observabilidade, qualidade operacional e automação de
> deploy.”
