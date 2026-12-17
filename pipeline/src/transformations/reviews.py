"""Transformações puras PySpark para avaliações de pedido (olist_order_reviews)."""

from __future__ import annotations

from pyspark.sql import DataFrame, Window
from pyspark.sql import functions as F


def clean_order_reviews(df: DataFrame) -> DataFrame:
    """Converte tipos e mantém a avaliação mais recente por order_id (evita fan-out na Gold)."""
    typed = df.select(
        F.trim(F.col("review_id")).alias("review_id"),
        F.trim(F.col("order_id")).alias("order_id"),
        F.col("review_score").cast("int").alias("review_score"),
        F.trim(F.col("review_comment_title")).alias("review_comment_title"),
        F.trim(F.col("review_comment_message")).alias("review_comment_message"),
        F.to_timestamp("review_creation_date").alias("review_creation_date"),
        F.to_timestamp("review_answer_timestamp").alias("review_answer_timestamp"),
        *(
            [F.col("_ingested_at")]
            if "_ingested_at" in df.columns
            else [F.current_timestamp().alias("_ingested_at")]
        ),
    )

    dedup_window = Window.partitionBy("order_id").orderBy(
        F.col("review_creation_date").desc_nulls_last(),
        F.col("review_answer_timestamp").desc_nulls_last(),
        F.col("_ingested_at").desc_nulls_last(),
    )

    return (
        typed.withColumn("_rn", F.row_number().over(dedup_window))
        .filter(F.col("_rn") == 1)
        .drop("_rn")
    )
