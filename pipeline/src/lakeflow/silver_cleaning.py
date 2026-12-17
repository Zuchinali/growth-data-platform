"""Camada Silver — Limpeza, tipagem, deduplicação e Expectations no Lakeflow."""

from pyspark import pipelines as dp
from pyspark.sql import DataFrame

from transformations.entities import (
    clean_customers,
    clean_payments,
    clean_products,
    clean_sellers,
)
from transformations.items import clean_order_items
from transformations.orders import clean_orders
from transformations.reviews import clean_order_reviews


@dp.materialized_view(
    name="workspace.olist_silver.slv_orders",
    comment="Pedidos limpos, deduplicados e com flags de entrega/atraso",
    table_properties={"quality": "silver"},
)
@dp.expect_or_fail("valid_order_id", "order_id IS NOT NULL")
@dp.expect(
    "delivery_after_purchase",
    "order_delivered_customer_date IS NULL OR order_delivered_customer_date >= order_purchase_timestamp",
)
def slv_orders() -> DataFrame:
    return clean_orders(spark.read.table("workspace.olist_bronze.brz_orders"))  # noqa: F821


@dp.materialized_view(
    name="workspace.olist_silver.slv_order_items",
    comment="Itens de pedido com preços validados; falha se coluna price vier nula (schema drift)",
    table_properties={"quality": "silver"},
)
@dp.expect_or_fail("price_not_null", "price IS NOT NULL")
@dp.expect_or_drop("positive_item_price", "price > 0")
@dp.expect_or_drop("non_negative_freight", "freight_value >= 0")
def slv_order_items() -> DataFrame:
    return clean_order_items(spark.read.table("workspace.olist_bronze.brz_order_items"))  # noqa: F821


@dp.materialized_view(
    name="workspace.olist_silver.slv_order_payments",
    comment="Pagamentos de pedidos tipados e deduplicados",
    table_properties={"quality": "silver"},
)
@dp.expect_or_fail("valid_payment_order_id", "order_id IS NOT NULL")
@dp.expect_or_drop("non_negative_payment", "payment_value >= 0")
def slv_order_payments() -> DataFrame:
    return clean_payments(spark.read.table("workspace.olist_bronze.brz_order_payments"))  # noqa: F821


@dp.materialized_view(
    name="workspace.olist_silver.slv_order_reviews",
    comment="Avaliação mais recente por pedido com nota válida entre 1 e 5",
    table_properties={"quality": "silver"},
)
@dp.expect_or_fail("valid_review_order_id", "order_id IS NOT NULL")
@dp.expect_or_drop("valid_review_score", "review_score BETWEEN 1 AND 5")
def slv_order_reviews() -> DataFrame:
    return clean_order_reviews(spark.read.table("workspace.olist_bronze.brz_order_reviews"))  # noqa: F821


@dp.materialized_view(
    name="workspace.olist_silver.slv_customers",
    comment="Clientes padronizados e deduplicados por customer_id",
    table_properties={"quality": "silver"},
)
@dp.expect_or_fail("valid_customer_id", "customer_id IS NOT NULL")
def slv_customers() -> DataFrame:
    return clean_customers(spark.read.table("workspace.olist_bronze.brz_customers"))  # noqa: F821


@dp.materialized_view(
    name="workspace.olist_silver.slv_sellers",
    comment="Vendedores (parceiros) padronizados e deduplicados por seller_id",
    table_properties={"quality": "silver"},
)
@dp.expect_or_fail("valid_seller_id", "seller_id IS NOT NULL")
def slv_sellers() -> DataFrame:
    return clean_sellers(spark.read.table("workspace.olist_bronze.brz_sellers"))  # noqa: F821


@dp.materialized_view(
    name="workspace.olist_silver.slv_products",
    comment="Catálogo de produtos limpo e com colunas padronizadas",
    table_properties={"quality": "silver"},
)
@dp.expect_or_fail("valid_product_id", "product_id IS NOT NULL")
def slv_products() -> DataFrame:
    return clean_products(spark.read.table("workspace.olist_bronze.brz_products"))  # noqa: F821
