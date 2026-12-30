-- =============================================================================
-- Marketing Performance | Trusted Asset (Example SQL)
-- Agente: Databricks Genie Agent "Marketing Performance"
-- Fonte: workspace.subscription_demo (tabelas do ambiente do curso)
--
-- Pergunta de exemplo:
--   "How is each campaign performing?"
--
-- Usage guidance (colar no campo de Usage Guidance do Genie):
--   Use for any question about campaign performance, CAC, return on spend or
--   churn by campaign. Spend, customers and revenue are totalled separately
--   before they are joined. This covers all the data, January 2024 to
--   December 2025.
--
-- Ponto-chave (Totalling Before Joining):
--   spend, acquired e revenue sao agregados por campaign_id em CTEs separadas
--   ANTES do JOIN final. Nunca juntar campaign_spend diretamente com
--   customers_clean (evita multiplicacao de linhas e gasto duplicado).
-- =============================================================================

WITH spend AS (
  SELECT
    campaign_id,
    SUM(spend) AS spend,
    SUM(leads) AS leads
  FROM workspace.subscription_demo.campaign_spend
  GROUP BY campaign_id
),
acquired AS (
  SELECT
    c.campaign_id,
    COUNT(*) AS customers,
    SUM(CASE WHEN s.status = 'cancelled' THEN 1 ELSE 0 END) AS cancelled
  FROM workspace.subscription_demo.customers_clean AS c
  JOIN workspace.subscription_demo.subscriptions AS s
    ON s.customer_id = c.customer_id
  WHERE c.campaign_id IS NOT NULL
  GROUP BY c.campaign_id
),
revenue AS (
  SELECT
    c.campaign_id,
    SUM(CASE WHEN i.payment_status = 'paid' THEN i.net_amount END) AS paid_net_revenue
  FROM workspace.subscription_demo.customers_clean AS c
  JOIN workspace.subscription_demo.invoices_clean AS i
    ON i.customer_id = c.customer_id
  WHERE c.campaign_id IS NOT NULL
  GROUP BY c.campaign_id
)
SELECT
  m.campaign_name,
  m.channel,
  sp.spend,
  sp.leads,
  a.customers,
  ROUND(sp.spend / a.customers, 0) AS cac,
  r.paid_net_revenue,
  ROUND(r.paid_net_revenue / sp.spend, 2) AS return_on_spend,
  ROUND(100.0 * a.cancelled / a.customers, 1) AS churn_pct
FROM workspace.subscription_demo.campaigns AS m
JOIN spend AS sp
  ON sp.campaign_id = m.campaign_id
JOIN acquired AS a
  ON a.campaign_id = m.campaign_id
JOIN revenue AS r
  ON r.campaign_id = m.campaign_id
ORDER BY return_on_spend DESC;
