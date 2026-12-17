-- ============================================================================
-- Camada Gold — Modelagem Dimensional (Star Schema) e KPIs Diários de Growth
-- Lakeflow Declarative Pipelines (SQL)
-- ============================================================================

-- 1. Dimensão de Clientes (grão: customer_unique_id — pessoa real na Olist)
CREATE OR REFRESH MATERIALIZED VIEW workspace.olist_gold.dim_customers
COMMENT 'Dimensão de clientes únicos com data da primeira compra e contagem histórica de pedidos'
TBLPROPERTIES ('quality' = 'gold')
AS
SELECT
  c.customer_unique_id,
  MAX_BY(c.customer_city, o.order_purchase_timestamp)  AS customer_city,
  MAX_BY(c.customer_state, o.order_purchase_timestamp) AS customer_state,
  MIN(o.order_purchase_date)                           AS first_order_date,
  MAX(o.order_purchase_date)                           AS last_order_date,
  COUNT(DISTINCT o.order_id)                           AS lifetime_orders
FROM workspace.olist_silver.slv_customers c
LEFT JOIN workspace.olist_silver.slv_orders o
  ON c.customer_id = o.customer_id
GROUP BY c.customer_unique_id;


-- 2. Dimensão de Vendedores / Parceiros (grão: seller_id)
CREATE OR REFRESH MATERIALIZED VIEW workspace.olist_gold.dim_sellers
COMMENT 'Dimensão de vendedores (parceiros do marketplace) com localização padronizada'
TBLPROPERTIES ('quality' = 'gold')
AS
SELECT
  seller_id,
  seller_zip_code_prefix,
  seller_city,
  seller_state
FROM workspace.olist_silver.slv_sellers;


-- 3. Fato de Pedidos (grão: order_id — pré-agregada para prevenir join fan-out)
CREATE OR REFRESH MATERIALIZED VIEW workspace.olist_gold.fct_orders
COMMENT 'Fato de pedidos no grão order_id com GMV, frete, pagamento, entrega e avaliação'
TBLPROPERTIES ('quality' = 'gold')
AS
WITH items_agg AS (
  SELECT
    order_id,
    COUNT(*)                         AS items_count,
    ROUND(SUM(price), 2)             AS gmv_brl,
    ROUND(SUM(freight_value), 2)     AS freight_brl,
    MAX_BY(seller_id, price)         AS primary_seller_id
  FROM workspace.olist_silver.slv_order_items
  GROUP BY order_id
),
payments_agg AS (
  SELECT
    order_id,
    ROUND(SUM(payment_value), 2)             AS total_payment_brl,
    MAX_BY(payment_type, payment_value)      AS primary_payment_type,
    MAX(payment_installments)                AS max_installments
  FROM workspace.olist_silver.slv_order_payments
  GROUP BY order_id
)
SELECT
  o.order_id,
  o.order_purchase_date,
  o.order_purchase_timestamp,
  o.order_status,
  c.customer_unique_id,
  c.customer_state,
  c.customer_city,
  i.primary_seller_id,
  p.primary_payment_type,
  p.max_installments,
  COALESCE(i.items_count, 0)         AS items_count,
  COALESCE(i.gmv_brl, 0.0)           AS gmv_brl,
  COALESCE(i.freight_brl, 0.0)       AS freight_brl,
  COALESCE(p.total_payment_brl, 0.0) AS total_payment_brl,
  o.is_delivered,
  o.is_delayed,
  o.delivery_days,
  r.review_score
FROM workspace.olist_silver.slv_orders o
LEFT JOIN workspace.olist_silver.slv_customers c
  ON o.customer_id = c.customer_id
LEFT JOIN items_agg i
  ON o.order_id = i.order_id
LEFT JOIN payments_agg p
  ON o.order_id = p.order_id
LEFT JOIN workspace.olist_silver.slv_order_reviews r
  ON o.order_id = r.order_id;


-- 4. Tabela de KPIs Diários de Growth (grão: order_date)
-- Regra de negócio: exclui pedidos 'canceled' e 'unavailable' do GMV operacional
CREATE OR REFRESH MATERIALIZED VIEW workspace.olist_gold.gld_growth_kpis_daily
COMMENT 'KPIs diários oficiais de Growth: pedidos, clientes ativos, GMV, ticket médio, atraso e nota média'
TBLPROPERTIES ('quality' = 'gold')
AS
SELECT
  order_purchase_date                                                            AS order_date,
  COUNT(DISTINCT order_id)                                                       AS orders_count,
  COUNT(DISTINCT customer_unique_id)                                             AS active_customers,
  ROUND(SUM(gmv_brl), 2)                                                         AS gmv_brl,
  ROUND(SUM(freight_brl), 2)                                                     AS freight_brl,
  ROUND(SUM(gmv_brl) / NULLIF(COUNT(DISTINCT order_id), 0), 2)                   AS avg_ticket_brl,
  SUM(CASE WHEN is_delivered THEN 1 ELSE 0 END)                                  AS delivered_orders_count,
  SUM(CASE WHEN is_delayed THEN 1 ELSE 0 END)                                    AS delayed_orders_count,
  ROUND(
    SUM(CASE WHEN is_delayed THEN 1 ELSE 0 END)
    / NULLIF(SUM(CASE WHEN is_delivered THEN 1 ELSE 0 END), 0),
    4
  )                                                                              AS delay_rate,
  ROUND(AVG(delivery_days), 2)                                                   AS avg_delivery_days,
  ROUND(AVG(review_score), 2)                                                    AS avg_review_score
FROM workspace.olist_gold.fct_orders
WHERE order_status NOT IN ('canceled', 'unavailable')
GROUP BY order_purchase_date;
