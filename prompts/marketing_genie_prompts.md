# Prompts Estruturados, Governança e Regras de Negócio do Databricks Genie Agent

Este documento consolida os **prompts do sistema, instruções operacionais, dicionário de sinônimos, medidas customizadas em SQL e consultas de referência (Trusted Assets)** para a calibração do **Databricks Genie Agent (Marketing Performance)** da Harbourlight.

---

## 1. Visão Geral do Agente de IA

- **Nome do Agente:** `Marketing Performance`
- **Catálogo / Schema:** `workspace.subscription_demo`
- **Tabelas Conectadas:**
  1. `campaigns` (Tabela Mestre de Campanhas)
  2. `campaign_spend` (Gastos e Métricas de Mídia Mensais)
  3. `customers_clean` (Clientes Adquiridos)
  4. `subscriptions` (Status das Assinaturas)
  5. `invoices_clean` (Faturamento e Pagamentos)

---

## 2. Instruções Gerais do Agente (General Instructions / System Prompt)

As regras abaixo devem ser inseridas como diretrizes permanentes nas configurações gerais do agente para garantir que a geração de SQL seja precisa e idempotente:

```markdown
1. DATAS RÍGIDAS E LIMITE HISTÓRICO
- A base de dados histórica se encerra em 31/12/2025.
- TRATE A DATA '2025-12-31' COMO A DATA DE HOJE.
- NUNCA utilize funções dinâmicas de data como CURRENT_DATE(), NOW() ou CURRENT_TIMESTAMP() no código SQL gerado.
- Sempre utilize a constante literal de data: DATE'2025-12-31'.

2. CAMPANHAS E CLIENTES ORGÂNICOS
- O gasto de marketing está armazenado na tabela `campaign_spend` por campanha e por mês.
- Os clientes adquiridos por uma campanha possuem a coluna `customers_clean.campaign_id` preenchida.
- Clientes com `campaign_id` NULO em `customers_clean` são considerados ORGÂNICOS e NÃO possuem custos de marketing associados.

3. CUSTOMER ACQUISITION COST (CAC)
- O Custo de Aquisição de Cliente (CAC) é definido como o gasto total da campanha (`campaign_spend.spend`) dividido pela quantidade de clientes adquiridos por essa mesma campanha (`customers_clean`) no período analisado.

4. RETURN ON SPEND (RETORNO SOBRE GASTOS)
- O Return on Spend é definido como a receita líquida paga acumulada (`invoices_clean.net_amount` onde `payment_status = 'paid'`) dos clientes adquiridos pela campanha, dividida pelo gasto total da campanha (`campaign_spend.spend`).

5. TAXA DE CANCELAMENTO (CHURN RATE)
- A taxa de cancelamento da campanha (Churn Rate) é a quantidade de assinaturas canceladas (`subscriptions.status = 'cancelled'`) dividida pelo total de clientes adquiridos pela campanha, expressa em porcentagem (%).

6. CUSTO POR LEAD (CPL) E CONVERSÃO
- Cost per Lead (CPL) = gasto total dividido pelo número de leads (`campaign_spend.leads`).
- Conversion Rate (Taxa de Conversão) = clientes adquiridos divididos pelo total de leads.

7. CAMPANHAS CUSTOSAS E SOB BAIXO DESEMPENHO
- Uma campanha é considerada CUSTOSA (Costly) se o seu CAC histórico for superior a $800.
- Uma campanha é considerada SOB BAIXO DESEMPENHO (Underperforming) se o seu Return on Spend for inferior a 1.5.

8. AGREGAÇÃO PRÉVIA ANTES DO JOIN (TOTALLING BEFORE JOINING)
- O gasto total, a contagem de clientes e a receita DEVEM ser somados e agrupados por `campaign_id` em CTEs SEPARADAS ANTES de realizar a junção (JOIN) com a tabela de campanhas (`campaigns`).
- NUNCA realize JOIN direto entre a tabela `campaign_spend` e a tabela `customers_clean`, pois isso gerará um produto cartesiano e duplicará os valores de gasto.

9. PERÍODO PADRÃO DE CONSULTA
- Quando o usuário não especificar um intervalo temporal na pergunta, considere todo o histórico disponível na base de dados, de 2024-01-01 a 2025-12-31.
```

---

## 3. Mapeamento de Relacionamentos (Joins)

Defina as seguintes junções nativas nas configurações do Genie Agent:

| Tabela Filha (Child Table) | Tabela Pai (Parent Table) | Condição de Junção (Join Condition) | Cardinalidade |
|---|---|---|---|
| `customers_clean` | `campaigns` | `customers_clean.campaign_id = campaigns.campaign_id` | N : 1 (Many to One) |
| `campaign_spend` | `campaigns` | `campaign_spend.campaign_id = campaigns.campaign_id` | N : 1 (Many to One) |
| `subscriptions` | `customers_clean` | `subscriptions.customer_id = customers_clean.customer_id` | 1 : 1 (One to One) |
| `invoices_clean` | `customers_clean` | `invoices_clean.customer_id = customers_clean.customer_id` | N : 1 (Many to One) |

---

## 4. Dicionário de Descrições, Metadados e Sinônimos

### 4.1. Descrições de Tabelas
- **`campaigns`**: *"Twelve digital marketing campaigns across five channels: Paid Search, Social Media, Email, Partner and Events. Organic Search has no campaigns."*
- **`campaign_spend`**: *"Marketing spend, impressions, clicks and leads for each campaign and month, January 2024 to December 2025. One row per campaign per month. Total it per campaign before joining to other tables."*

### 4.2. Colunas, Descrições e Sinônimos (Ativar Entity Matching para `campaign_name` e `channel`)

| Tabela | Coluna | Descrição Técnica | Sinônimos Mapeados |
|---|---|---|---|
| `campaign_spend` | `spend` | Marketing spend for the campaign in the month. | ad spend, marketing spend, cost |
| `campaign_spend` | `leads` | Leads generated by the campaign in the month. | enquiries, prospects |
| `campaign_spend` | `clicks` | Clicks on the campaign in the month. | visits |
| `campaign_spend` | `impressions` | Times the campaign was shown in the month. | views, reach |
| `campaigns` | `campaign_name` | Name of the digital marketing campaign. | campaign, ad campaign |
| `campaigns` | `channel` | Marketing channel the campaign runs in. | marketing channel |
| `customers_clean` | `campaign_id` | The campaign that acquired the customer. Empty for organic customers. | acquisition campaign, source campaign |
| `customers_clean` | `acquisition_channel` | Channel the customer signed up through: Paid Search, Social Media, Email, Partner, Events or Organic Search. | signup channel, lead source |

---

## 5. Medidas Customizadas em SQL (Custom SQL Measures)

Cadastre as seguintes expressões SQL reutilizáveis no Genie Agent:

### 5.1. Total Spend (Gasto Total)
- **Expressão SQL:** `SUM(campaign_spend.spend)`
- **Sinônimos:** `marketing spend`, `ad spend`
- **Instrução:** Total marketing spend: the sum of campaign_spend.spend.

### 5.2. Cost Per Lead (CPL)
- **Expressão SQL:** `ROUND(SUM(campaign_spend.spend) / NULLIF(SUM(campaign_spend.leads), 0), 2)`
- **Sinônimos:** `CPL`
- **Instrução:** Spend divided by leads.

### 5.3. Click-Through Rate (CTR)
- **Expressão SQL:** `ROUND(100.0 * SUM(campaign_spend.clicks) / NULLIF(SUM(campaign_spend.impressions), 0), 2)`
- **Sinônimos:** `CTR`
- **Instrução:** Clicks as a percentage of impressions.

### 5.4. Churn Rate (Taxa de Cancelamento por Campanha)
- **Expressão SQL:** `ROUND(100.0 * SUM(CASE WHEN subscriptions.status = 'cancelled' THEN 1 ELSE 0 END) / COUNT(DISTINCT customers_clean.customer_id), 1)`
- **Sinônimos:** `campaign churn`, `cancellation rate`
- **Instrução:** Cancelled subscriptions as a percentage of customers acquired. Use for churn by campaign or channel.

---

## 6. Consulta de Referência (Trusted Asset / Example SQL)

- **Pergunta de Exemplo:** *"How is each campaign performing?"*
- **Orientação de Uso (Usage Guidance):** *"Use for any question about campaign performance, CAC, return on spend or churn by campaign. Spend, customers and revenue are totalled separately before they are joined. This covers all the data, January 2024 to December 2025."*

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

---

## 7. Prompts de Teste e Benchmark (As 5 Perguntas de Validação)

Execute cada uma das 5 perguntas abaixo em um **novo chat separado** para auditá-las e comparar com o gabarito de respostas:

### Pergunta 1: Customer Acquisition Cost (CAC)
- **Prompt:** *"What is the customer acquisition cost for each campaign?"*
- **Gabarito Esperado:**
  - Newsletter Nurture: $40
  - Brand Search: $71
  - Re-engagement Emails: $90
  - Product Webinar Series: $129
  - Marketplace Listing: $172
  - Reseller Referral Program: $219
  - Generic Search: $321
  - LinkedIn Sponsored Content: $385
  - Facebook Lead Ads: $489
  - Competitor Keywords: $892
  - YouTube Pre-roll: $1,483
  - Virtual Industry Summit: $2,714

### Pergunta 2: Underperforming Campaigns
- **Prompt:** *"Which campaigns are underperforming?"*
- **Gabarito Esperado (Return on Spend < 1.5):**
  - Facebook Lead Ads (1.39)
  - Competitor Keywords (1.05)
  - YouTube Pre-roll (0.84)
  - Virtual Industry Summit (0.76)

### Pergunta 3: Gasto Recente de Marketing
- **Prompt:** *"How much did we spend on marketing over the last 6 months?"*
- **Gabarito Esperado:** **$449,159** (referente ao período de Julho a Dezembro de 2025).

### Pergunta 4: Churn por Campanha
- **Prompt:** *"Which campaigns bring in customers who cancel the most?"*
- **Gabarito Esperado:** Maior Churn: **Marketplace Listing (26.5%)**; Menor Churn: **Virtual Industry Summit (12.1%)**.

### Pergunta 5: Simulação de Desligamento de Campanhas Custosas
- **Prompt:** *"If we stopped every costly campaign, how much would we save in 2025, and how many customers who signed up in 2025 would we lose?"*
- **Gabarito Esperado:**
  - Campanhas descontinuadas (CAC > $800): *Competitor Keywords*, *YouTube Pre-roll* e *Virtual Industry Summit*.
  - **Economia de Gasto:** **$551,738** (64.9% do gasto total de 2025).
  - **Clientes Perdidos:** **432 clientes** (20.2% dos clientes adquiridos por campanhas em 2025).
