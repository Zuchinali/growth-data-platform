"""Testes unitários em PySpark para itens, avaliações e correção de typos em produtos."""

from __future__ import annotations

import pytest

pytest.importorskip("pyspark", reason="PySpark não instalado neste ambiente local")

from transformations.entities import clean_products  # noqa: E402
from transformations.items import clean_order_items  # noqa: E402
from transformations.reviews import clean_order_reviews  # noqa: E402


def test_clean_order_items_deduplicates_and_casts_numeric_fields(spark) -> None:
    rows = [
        ("ord-1", "1", "prod-1", "sel-1", "2018-01-15 00:00:00", "99.90", "15.50", "2018-01-10 08:00:00"),
        ("ord-1", "1", "prod-1", "sel-1", "2018-01-15 00:00:00", "120.00", "15.50", "2018-01-11 08:00:00"),
    ]
    cols = [
        "order_id",
        "order_item_id",
        "product_id",
        "seller_id",
        "shipping_limit_date",
        "price",
        "freight_value",
        "_ingested_at",
    ]

    result = clean_order_items(spark.createDataFrame(rows, cols)).collect()
    assert len(result) == 1
    assert result[0]["order_item_id"] == 1
    assert result[0]["price"] == 120.0
    assert result[0]["freight_value"] == 15.5


def test_clean_order_items_leaves_price_null_on_schema_drift(spark) -> None:
    """Quando a coluna price é renomeada (ex: item_price), price deve ficar NULL para expect_or_fail."""
    rows = [("ord-1", "1", "prod-1", "sel-1", "2018-01-15 00:00:00", "120.00", "15.50")]
    cols = [
        "order_id",
        "order_item_id",
        "product_id",
        "seller_id",
        "shipping_limit_date",
        "item_price",
        "freight_value",
    ]

    result = clean_order_items(spark.createDataFrame(rows, cols)).collect()
    assert len(result) == 1
    assert result[0]["price"] is None


def test_clean_order_reviews_keeps_latest_review_per_order(spark) -> None:
    rows = [
        ("rev-1", "ord-1", "2", "Ruim", "Atrasou", "2018-01-20 10:00:00", "2018-01-21 10:00:00"),
        ("rev-2", "ord-1", "5", "Resolvido", "Chegou", "2018-01-22 10:00:00", "2018-01-23 10:00:00"),
    ]
    cols = [
        "review_id",
        "order_id",
        "review_score",
        "review_comment_title",
        "review_comment_message",
        "review_creation_date",
        "review_answer_timestamp",
    ]

    result = clean_order_reviews(spark.createDataFrame(rows, cols)).collect()
    assert len(result) == 1
    assert result[0]["review_id"] == "rev-2"
    assert result[0]["review_score"] == 5


def test_clean_products_fixes_olist_column_typos(spark) -> None:
    rows = [("prod-1", None, "42", "300", "2", "500", "20", "10", "15")]
    schema = (
        "product_id STRING, product_category_name STRING, product_name_lenght STRING, "
        "product_description_lenght STRING, product_photos_qty STRING, product_weight_g STRING, "
        "product_length_cm STRING, product_height_cm STRING, product_width_cm STRING"
    )

    result = clean_products(spark.createDataFrame(rows, schema=schema)).collect()
    assert result[0]["product_category_name"] == "unknown"
    assert result[0]["product_name_length"] == 42
    assert result[0]["product_description_length"] == 300
