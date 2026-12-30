# Migração do Genie para o dataset oficial do curso

> **Escopo:** este guia se refere ao exercício complementar **Marketing Agent /
> Harbourlight** (Genie). Ele **não é requisito obrigatório do FT03 oficial**; é um
> extra opcional implementado no repositório.

## Situação atual

- O Genie Space **Marketing Performance** (ID `01f2045bdb271eab9ffe0b20845283ab`) está
  configurado em `https://dbc-c1ca6c1b-bbc0.cloud.databricks.com`.
- Ele aponta para `workspace.subscription_demo.{campaigns, campaign_spend,
  customers_clean, subscriptions, invoices_clean}`.
- Hoje essas tabelas contêm um dataset **sintético de demonstração**, calibrado aos
  gabaritos. O script gerador é
  [`scripts/generate_synthetic_subscription_demo.py`](../../scripts/generate_synthetic_subscription_demo.py).
- O Playbook abaixo troca os dados pelo **dataset oficial** sem alterar o nome das
  tabelas — portanto o Genie Space existente passa a responder sobre os dados oficiais
  automaticamente.

## Cenário A — O schema oficial já existe em outro workspace do curso

Se a trilha fornecer outro workspace Databricks com `workspace.subscription_demo`:

1. Me informe a URL do workspace e um PAT com permissão de leitura das tabelas e uso do
   SQL warehouse (ou execute os passos você mesmo).
2. A configuração versionada em
   [`docs/evidence/genie_space_config.json`](../evidence/genie_space_config.json) pode
   ser reaplicada no workspace do curso, ajustando apenas `warehouse_id` e
   `parent_path`.
3. Rode o benchmark com:
   ```bash
   python scripts/run_genie_benchmark.py \
     --space-id <NOVO_SPACE_ID> \
     --output docs/evidence/genie_benchmark_results_official.json
   ```

Também é possível exportar as cinco tabelas desse workspace como CSV/Parquet e seguir
o Cenário C neste workspace.

## Cenário B — A trilha disponibiliza um setup notebook para este workspace

1. Execute o notebook/setup oficial no workspace atual (`workspace.subscription_demo`).
2. Valide as tabelas e os oito critérios do gabarito:
   ```bash
   python scripts/replace_subscription_demo.py --verify-only
   ```
3. O Genie Space atual já usa as mesmas tabelas; não é necessário recriá-lo.
4. Rode novamente as cinco perguntas em conversas novas:
   ```bash
   python scripts/run_genie_benchmark.py \
     --space-id 01f2045bdb271eab9ffe0b20845283ab \
     --output docs/evidence/genie_benchmark_results_official.json
   ```
5. Atualize `README.md` e `docs/evidence/README.md` para remover a ressalva de dataset
   sintético e registrar a evidência oficial.

## Cenário C — O dataset oficial vem como arquivos (CSV/Parquet/JSON)

Coloque os arquivos em `data/official_subscription_demo/` com estes nomes:

```text
data/official_subscription_demo/
├── campaigns.csv        (ou .parquet / .json)
├── campaign_spend.csv
├── customers_clean.csv
├── subscriptions.csv
└── invoices_clean.csv
```

Depois execute:

```bash
python scripts/replace_subscription_demo.py \
  --source-dir data/official_subscription_demo \
  --confirm-replace
```

O que o script faz:

1. Envia os cinco arquivos para o Volume
   `/Volumes/workspace/pipeline_medallion/landing_raw_volume/_official_subscription_demo/`.
2. Executa `CREATE OR REPLACE TABLE workspace.subscription_demo.<tabela>` com
   `read_files` (preservando o schema do arquivo oficial) e aplica comentários de
   tabela/coluna.
3. Valida automaticamente:
   - os 12 CACs;
   - os 4 underperformers;
   - o churn por campanha;
   - gasto jul–dez/2025 = $449.159;
   - Q5: $551.738 economizados, 432 clientes perdidos, gasto 2025 $849.978 e 2.143
     clientes de campanha em 2025.
4. Salva o resultado em `docs/evidence/official_dataset_validation.json`.

> **Atenção:** `--confirm-replace` sobrescreve as tabelas atuais (incluindo o dataset
> sintético). Para voltar ao fallback sintético, gere novamente os CSVs com
> `scripts/generate_synthetic_subscription_demo.py` e recarregue-os (os comentários
> precisam voltar a indicar “dados sintéticos” para manter a transparência).

## Após a migração — checklist

- [ ] `python scripts/replace_subscription_demo.py --verify-only` retorna `8/8 OK`.
- [ ] `python scripts/run_genie_benchmark.py --space-id ... --output docs/evidence/genie_benchmark_results_official.json`
      retorna as 5 perguntas corretas em conversas novas.
- [ ] Tabelas oficiais têm comentários no Unity Catalog (o script aplica os comentários
      ao carregar arquivos; no Cenário B, confirme no workspace).
- [ ] `README.md` e `docs/evidence/README.md` atualizados com a evidência oficial.
- [ ] Commit e push no GitHub.

## Observações técnicas

- Se o dataset oficial usar outro nome para a data de cadastro (em vez de
  `signup_date`), o validador tenta automaticamente `created_at`,
  `acquisition_date`, `signup_timestamp` e `created_date`. Se nenhum existir, ajuste as
  instruções do Genie e o Trusted Asset para a coluna correta do schema oficial.
- O Genie Space atual referencia exatamente
  `workspace.subscription_demo.<tabela>`; a troca dos dados não exige alterar os
  `data_sources`.
- `scripts/run_genie_benchmark.py` grava respostas, SQL gerado e resultados de cada
  consulta, facilitando a auditoria da migração.
