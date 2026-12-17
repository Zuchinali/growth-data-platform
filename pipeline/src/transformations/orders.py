"""Transformações puras PySpark para pedidos (olist_orders)."""

from __future__ import annotations

from pyspark.sql import DataFrame, Window
from pyspark.sql import functions as F


def clean_orders(df: DataFrame) -> DataFrame:
    """Padroniza tipos, deduplica por order_id e deriva flags operacionais de entrega."""
    typed = df.select(
        F.trim(F.col("order_id")).alias("order_id"),
        F.trim(F.col("customer_id")).alias("customer_id"),
        F.lower(F.trim(F.col("order_status"))).alias("order_status"),
        F.to_timestamp("order_purchase_timestamp").alias("order_purchase_timestamp"),
        F.to_timestamp("order_approved_at").alias("order_approved_at"),
        F.to_timestamp("order_delivered_carrier_date").alias("order_delivered_carrier_date"),
        F.to_timestamp("order_delivered_customer_date").alias("order_delivered_customer_date"),
        F.to_timestamp("order_estimated_delivery_date").alias("order_estimated_delivery_date"),
        *(
            [F.col("_ingested_at")]
            if "_ingested_at" in df.columns
            else [F.current_timestamp().alias("_ingested_at")]
        ),
    )

    order_col = F.col("_ingested_at").desc_nulls_last()
    dedup_window = Window.partitionBy("order_id").orderBy(
        order_col, F.col("order_purchase_timestamp").desc_nulls_last()
    )

    deduped = (
        typed.withColumn("_rn", F.row_number().over(dedup_window))
        .filter(F.col("_rn") == 1)
        .drop("_rn")
    )

    return (
        deduped.withColumn("order_purchase_date", F.to_date("order_purchase_timestamp"))
        .withColumn("is_delivered", F.col("order_delivered_customer_date").isNotNull())
        .withColumn(
            "is_delayed",
            F.when(
                F.col("order_delivered_customer_date").isNotNull()
                & F.col("order_estimated_delivery_date").isNotNull(),
                F.col("order_delivered_customer_date") > F.col("order_estimated_delivery_date"),
            ).otherwise(F.lit(False)),
        )
        .withColumn(
            "delivery_days",
            F.when(
                F.col("order_delivered_customer_date").isNotNull()
                & F.col("order_purchase_timestamp").isNotNull(),
                F.datediff(
                    F.col("order_delivered_customer_date"), F.col("order_purchase_timestamp")
                ),
            ).cast("int"),
        )
    )
