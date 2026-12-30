# Governança e Diretrizes do Agente de IA Databricks Genie (Marketing Performance)

## 1. Visão Geral do Agente

O agente **Marketing Performance** foi desenvolvido no **Databricks Genie** para a equipe de marketing da Harbourlight. Ele consulta tabelas gerenciadas no esquema `workspace.subscription_demo` para responder perguntas de negócio sobre desempenho de campanhas, custos de aquisição e retenção de clientes.

---

## 2. Estrutura de Dados e Relacionamentos (Joins)

O agente deve utilizar os seguintes mapeamentos de chaves primárias e estrangeiras:

```text
[ campaigns ] (campaign_id) ──1:N──► [ campaign_spend ] (campaign_id)
      │
      └──1:N──► [ customers_clean ] (customer_id)
                      ├──1:N──► [ subscriptions ] (customer_id)
                      └──1:N──► [ invoices_clean ] (customer_id)
```

- **`campaigns`**: `campaign_id` (PK), `campaign_name`, `channel`.
- **`campaign_spend`**: `campaign_id` (FK), `spend`, `leads`, `impressions`, `clicks`, `month`.
- **`customers_clean`**: `customer_id` (PK), `campaign_id` (FK - NULO para clientes orgânicos).
- **`subscriptions`**: `customer_id` (FK), `status` ('active', 'cancelled', etc.).
- **`invoices_clean`**: `customer_id` (FK), `payment_status` ('paid', 'unpaid'), `net_amount`.

---

## 3. Diretrizes e Regras Rígidas do Agente (General Instructions)

Instruções inseridas nas configurações do Databricks Genie Agent para evitar erros de SQL:

1. **Regra Rígida de Data Final:**
   - A base de dados se encerra em **31/12/2025**.
   - TRATE A DATA `2025-12-31` COMO A DATA DE HOJE.
   - NUNCA utilize `CURRENT_DATE()`, `NOW()` ou `CURRENT_TIMESTAMP()`.
   - Utilize o literal: `DATE'2025-12-31'`.

2. **Clientes Orgânicos:**
   - Clientes com `campaign_id` NULO em `customers_clean` são **orgânicos** e não possuem gastos de marketing associados.

3. **Agregação Prévia Antes do Join (Totalling Before Joining):**
   - Ao calcular métricas por campanha, NUNCA faça JOIN direto entre `campaign_spend` e `customers_clean` para evitar multiplicação de linhas (produto cartesiano).
   - Agrupe `spend`, `customers` adquiridos e `revenue` em CTEs separadas por `campaign_id` ANTES de realizar a junção final.

4. **Definições Formais de Métricas de Negócio:**
   - **CAC (Customer Acquisition Cost):** Gasto total da campanha / Clientes adquiridos pela campanha (`customers_clean.campaign_id`).
   - **Return on Spend:** Receita líquida paga acumulada das faturas dos clientes da campanha / Gasto total da campanha.
   - **Churn Rate (Taxa de Cancelamento):** Assinaturas canceladas (`status = 'cancelled'`) / Clientes adquiridos pela campanha (expresso em %).
   - **Cost Per Lead (CPL):** Gasto total / Total de leads (`NULLIF(SUM(leads), 0)`).
   - **Campanha Custosa (Costly):** Campanha com CAC histórico superior a **$800**.
   - **Campanha sob Baixo Desempenho (Underperforming):** Campanha com Return on Spend abaixo de **1.5**.

---

## 4. Benchmark: As 5 Perguntas de Avaliação e Respostas Esperadas

| # | Pergunta | Resposta Esperada / Padrão de Validação |
|---|---|---|
| **1** | What is the customer acquisition cost for each campaign? | Retornar tabela com CAC por campanha (ex: Newsletter Nurture $40, Brand Search $71, ... Virtual Industry Summit $2.714). |
| **2** | Which campaigns are underperforming? | Retornar campanhas com Return on Spend < 1.5: Facebook Lead Ads (1.39), Competitor Keywords (1.05), YouTube Pre-roll (0.84) e Virtual Industry Summit (0.76). |
| **3** | How much did we spend on marketing over the last 6 months? | Retornar **$449,159** para o período de Julho a Dezembro de 2025 (`2025-07-01` a `2025-12-31`). |
| **4** | Which campaigns bring in customers who cancel the most? | Tabela de Churn Rate por campanha (Marketplace Listing 26.5%, Newsletter Nurture 24.6%, Competitor Keywords 24.1%, etc.). |
| **5** | If we stopped every costly campaign, how much would we save in 2025, and how many customers who signed up in 2025 would we lose? | Filtrar campanhas com CAC > 800 em 2025 e calcular economia total de spend e clientes perdidos. |

---

## 5. Trusted Asset SQL (Consulta SQL de Exemplo para o Genie)

```sql
WITH spend AS (
  SELECT campaign_id, SUM(spend) AS spend, SUM(leads) AS leads
  FROM workspace.subscription_demo.campaign_spend
  GROUP BY campaign_id
),
acquired AS (
  SELECT c.campaign_id,
         COUNT(*) AS customers,
         SUM(CASE WHEN s.status = 'cancelled' THEN 1 ELSE 0 END) AS cancelled
  FROM workspace.subscription_demo.customers_clean c
  JOIN workspace.subscription_demo.subscriptions s ON s.customer_id = c.customer_id
  WHERE c.campaign_id IS NOT NULL
  GROUP BY c.campaign_id
),
revenue AS (
  SELECT c.campaign_id,
         SUM(CASE WHEN i.payment_status = 'paid' THEN i.net_amount END) AS paid_net_revenue
  FROM workspace.subscription_demo.customers_clean c
  JOIN workspace.subscription_demo.invoices_clean i ON i.customer_id = c.customer_id
  WHERE c.campaign_id IS NOT NULL
  GROUP BY c.campaign_id
)
SELECT m.campaign_name,
       m.channel,
       sp.spend,
       sp.leads,
       a.customers,
       ROUND(sp.spend / a.customers, 0) AS cac,
       r.paid_net_revenue,
       ROUND(r.paid_net_revenue / sp.spend, 2) AS return_on_spend,
       ROUND(100.0 * a.cancelled / a.customers, 1) AS churn_pct
FROM workspace.subscription_demo.campaigns m
JOIN spend sp ON sp.campaign_id = m.campaign_id
JOIN acquired a ON a.campaign_id = m.campaign_id
JOIN revenue r ON r.campaign_id = m.campaign_id
ORDER BY return_on_spend DESC;
```
