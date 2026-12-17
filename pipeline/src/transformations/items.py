"""Transformações puras PySpark para itens de pedido (olist_order_items)."""

from __future__ import annotations

from pyspark.sql import DataFrame, Window
from pyspark.sql import functions as F


def clean_order_items(df: DataFrame) -> DataFrame:
    """Converte tipos numéricos e deduplica por (order_id, order_item_id)."""
    price_expr = F.col("price").cast("double") if "price" in df.columns else F.lit(None).cast("double")

    typed = df.select(
        F.trim(F.col("order_id")).alias("order_id"),
        F.col("order_item_id").cast("int").alias("order_item_id"),
        F.trim(F.col("product_id")).alias("product_id"),
        F.trim(F.col("seller_id")).alias("seller_id"),
        F.to_timestamp("shipping_limit_date").alias("shipping_limit_date"),
        price_expr.alias("price"),
        F.col("freight_value").cast("double").alias("freight_value"),
        *(
            [F.col("_ingested_at")]
            if "_ingested_at" in df.columns
            else [F.current_timestamp().alias("_ingested_at")]
        ),
    )

    dedup_window = Window.partitionBy("order_id", "order_item_id").orderBy(
        F.col("_ingested_at").desc_nulls_last()
    )

    return (
        typed.withColumn("_rn", F.row_number().over(dedup_window))
        .filter(F.col("_rn") == 1)
        .drop("_rn")
    )
