"""Testes unitários em PySpark para pipeline/src/transformations/orders.py."""

from __future__ import annotations

from datetime import date

import pytest

pytest.importorskip("pyspark", reason="PySpark não instalado neste ambiente local")

from transformations.orders import clean_orders  # noqa: E402


def test_clean_orders_deduplicates_and_computes_delay_flags(spark) -> None:
    rows = [
        # Pedido duplicado: deve manter o _ingested_at mais recente (delivered, atrasado)
        (
            "ord-1 ",
            "cust-1",
            "PROCESSING",
            "2018-01-10 10:00:00",
            "2018-01-10 11:00:00",
            None,
            None,
            "2018-01-20 00:00:00",
            "2018-01-10 12:00:00",
        ),
        (
            "ord-1",
            "cust-1",
            " DELIVERED ",
            "2018-01-10 10:00:00",
            "2018-01-10 11:00:00",
            "2018-01-12 09:00:00",
            "2018-01-22 15:00:00",
            "2018-01-20 00:00:00",
            "2018-01-23 08:00:00",
        ),
        # Pedido entregue no prazo
        (
            "ord-2",
            "cust-2",
            "delivered",
            "2018-01-10 08:00:00",
            "2018-01-10 09:00:00",
            "2018-01-11 09:00:00",
            "2018-01-15 10:00:00",
            "2018-01-20 00:00:00",
            "2018-01-16 08:00:00",
        ),
    ]
    cols = [
        "order_id",
        "customer_id",
        "order_status",
        "order_purchase_timestamp",
        "order_approved_at",
        "order_delivered_carrier_date",
        "order_delivered_customer_date",
        "order_estimated_delivery_date",
        "_ingested_at",
    ]

    result = {r["order_id"]: r for r in clean_orders(spark.createDataFrame(rows, cols)).collect()}

    assert len(result) == 2

    ord1 = result["ord-1"]
    assert ord1["order_status"] == "delivered"
    assert ord1["order_purchase_date"] == date(2018, 1, 10)
    assert ord1["is_delivered"] is True
    assert ord1["is_delayed"] is True
    assert ord1["delivery_days"] == 12

    ord2 = result["ord-2"]
    assert ord2["is_delivered"] is True
    assert ord2["is_delayed"] is False
    assert ord2["delivery_days"] == 5
