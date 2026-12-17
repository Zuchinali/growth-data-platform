"""Transformações puras PySpark para pagamentos, clientes, vendedores e produtos."""

from __future__ import annotations

from pyspark.sql import DataFrame, Window
from pyspark.sql import functions as F


def _with_ingested_at(df: DataFrame) -> F.Column:
    return (
        F.col("_ingested_at")
        if "_ingested_at" in df.columns
        else F.current_timestamp().alias("_ingested_at")
    )


def clean_payments(df: DataFrame) -> DataFrame:
    """Tipagem e deduplicação por (order_id, payment_sequential)."""
    typed = df.select(
        F.trim(F.col("order_id")).alias("order_id"),
        F.col("payment_sequential").cast("int").alias("payment_sequential"),
        F.lower(F.trim(F.col("payment_type"))).alias("payment_type"),
        F.col("payment_installments").cast("int").alias("payment_installments"),
        F.col("payment_value").cast("double").alias("payment_value"),
        _with_ingested_at(df),
    )
    w = Window.partitionBy("order_id", "payment_sequential").orderBy(
        F.col("_ingested_at").desc_nulls_last()
    )
    return typed.withColumn("_rn", F.row_number().over(w)).filter(F.col("_rn") == 1).drop("_rn")


def clean_customers(df: DataFrame) -> DataFrame:
    """Padroniza cidade/UF e deduplica por customer_id."""
    typed = df.select(
        F.trim(F.col("customer_id")).alias("customer_id"),
        F.trim(F.col("customer_unique_id")).alias("customer_unique_id"),
        F.trim(F.col("customer_zip_code_prefix")).alias("customer_zip_code_prefix"),
        F.lower(F.trim(F.col("customer_city"))).alias("customer_city"),
        F.upper(F.trim(F.col("customer_state"))).alias("customer_state"),
        _with_ingested_at(df),
    )
    w = Window.partitionBy("customer_id").orderBy(F.col("_ingested_at").desc_nulls_last())
    return typed.withColumn("_rn", F.row_number().over(w)).filter(F.col("_rn") == 1).drop("_rn")


def clean_sellers(df: DataFrame) -> DataFrame:
    """Padroniza cidade/UF e deduplica por seller_id."""
    typed = df.select(
        F.trim(F.col("seller_id")).alias("seller_id"),
        F.trim(F.col("seller_zip_code_prefix")).alias("seller_zip_code_prefix"),
        F.lower(F.trim(F.col("seller_city"))).alias("seller_city"),
        F.upper(F.trim(F.col("seller_state"))).alias("seller_state"),
        _with_ingested_at(df),
    )
    w = Window.partitionBy("seller_id").orderBy(F.col("_ingested_at").desc_nulls_last())
    return typed.withColumn("_rn", F.row_number().over(w)).filter(F.col("_rn") == 1).drop("_rn")


def clean_products(df: DataFrame) -> DataFrame:
    """Corrige typos da origem (lenght -> length), tipa medidas e deduplica por product_id."""
    typed = df.select(
        F.trim(F.col("product_id")).alias("product_id"),
        F.coalesce(F.lower(F.trim(F.col("product_category_name"))), F.lit("unknown")).alias(
            "product_category_name"
        ),
        F.col("product_name_lenght").cast("int").alias("product_name_length"),
        F.col("product_description_lenght").cast("int").alias("product_description_length"),
        F.col("product_photos_qty").cast("int").alias("product_photos_qty"),
        F.col("product_weight_g").cast("double").alias("product_weight_g"),
        F.col("product_length_cm").cast("double").alias("product_length_cm"),
        F.col("product_height_cm").cast("double").alias("product_height_cm"),
        F.col("product_width_cm").cast("double").alias("product_width_cm"),
        _with_ingested_at(df),
    )
    w = Window.partitionBy("product_id").orderBy(F.col("_ingested_at").desc_nulls_last())
    return typed.withColumn("_rn", F.row_number().over(w)).filter(F.col("_rn") == 1).drop("_rn")
