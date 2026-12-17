"""Fixtures compartilhadas de pytest (SparkSession local quando PySpark/Java estão disponíveis)."""

from __future__ import annotations

import pytest


@pytest.fixture(scope="session")
def spark():
    pyspark = pytest.importorskip("pyspark", reason="PySpark não instalado neste ambiente local")
    from pyspark.sql import SparkSession

    try:
        session = (
            SparkSession.builder.master("local[1]")
            .appName("olist-growth-unit-tests")
            .config("spark.ui.enabled", "false")
            .config("spark.sql.shuffle.partitions", "2")
            .getOrCreate()
        )
    except Exception as exc:  # pragma: no cover - fallback quando JVM não está presente localmente
        pytest.skip(f"JVM/Spark local indisponível: {exc}")

    yield session
    session.stop()
