-- ============================================================================
-- Aula 4: Validação de integridade da camada Gold (anti-fan-out e KPIs)
-- Execute no SQL Editor do Databricks após rodar o pipeline com gold_modeling.sql
-- ============================================================================

-- 1. Conferir os KPIs diários de Growth
SELECT *
FROM workspace.olist_gold.gld_growth_kpis_daily
ORDER BY order_date;

-- 2. Reconciliação de GMV (Silver vs Gold Fato vs Gold KPIs) — deve bater no centavo!
SELECT
  'silver_items (pedidos válidos)' AS camada,
  ROUND(SUM(i.price), 2)           AS total_gmv_brl
FROM workspace.olist_silver.slv_order_items i
INNER JOIN workspace.olist_silver.slv_orders o
  ON i.order_id = o.order_id
WHERE o.order_status NOT IN ('canceled', 'unavailable')

UNION ALL

SELECT
  'gold_fct_orders (pedidos válidos)' AS camada,
  ROUND(SUM(gmv_brl), 2)              AS total_gmv_brl
FROM workspace.olist_gold.fct_orders
WHERE order_status NOT IN ('canceled', 'unavailable')

UNION ALL

SELECT
  'gold_kpis_daily'     AS camada,
  ROUND(SUM(gmv_brl), 2) AS total_gmv_brl
FROM workspace.olist_gold.gld_growth_kpis_daily;
