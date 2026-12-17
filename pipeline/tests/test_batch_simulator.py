"""Testes unitários para o simulador de lotes e para a pré-checagem preventiva de schema."""

from __future__ import annotations

import csv
import sys
from pathlib import Path

import pytest

from batch_simulator import ENTITY_FILES, generate_daily_batch

# Permite importar validate_landing_batch de pipeline/jobs
_JOBS_DIR = str(Path(__file__).resolve().parents[1] / "jobs")
if _JOBS_DIR not in sys.path:
    sys.path.insert(0, _JOBS_DIR)

from validate_landing_batch import validate_landing_volume  # noqa: E402


def _write_csv(path: Path, fieldnames: list[str], rows: list[dict[str, str]]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("w", encoding="utf-8", newline="") as handle:
        writer = csv.DictWriter(handle, fieldnames=fieldnames)
        writer.writeheader()
        writer.writerows(rows)


def _create_mini_raw_dataset(raw_dir: Path) -> None:
    _write_csv(
        raw_dir / ENTITY_FILES["orders"],
        [
            "order_id",
            "customer_id",
            "order_status",
            "order_purchase_timestamp",
            "order_approved_at",
            "order_delivered_carrier_date",
            "order_delivered_customer_date",
            "order_estimated_delivery_date",
        ],
        [
            {
                "order_id": "o1",
                "customer_id": "c1",
                "order_status": "delivered",
                "order_purchase_timestamp": "2018-01-10 10:00:00",
                "order_approved_at": "2018-01-10 10:30:00",
                "order_delivered_carrier_date": "2018-01-11 10:00:00",
                "order_delivered_customer_date": "2018-01-15 10:00:00",
                "order_estimated_delivery_date": "2018-01-20 00:00:00",
            },
            {
                "order_id": "o2",
                "customer_id": "c2",
                "order_status": "delivered",
                "order_purchase_timestamp": "2018-01-11 10:00:00",
                "order_approved_at": "2018-01-11 10:30:00",
                "order_delivered_carrier_date": "2018-01-12 10:00:00",
                "order_delivered_customer_date": "2018-01-16 10:00:00",
                "order_estimated_delivery_date": "2018-01-21 00:00:00",
            },
        ],
    )
    _write_csv(
        raw_dir / ENTITY_FILES["order_items"],
        [
            "order_id",
            "order_item_id",
            "product_id",
            "seller_id",
            "shipping_limit_date",
            "price",
            "freight_value",
        ],
        [
            {
                "order_id": "o1",
                "order_item_id": "1",
                "product_id": "p1",
                "seller_id": "s1",
                "shipping_limit_date": "2018-01-15 00:00:00",
                "price": "100.00",
                "freight_value": "15.00",
            },
            {
                "order_id": "o2",
                "order_item_id": "1",
                "product_id": "p2",
                "seller_id": "s2",
                "shipping_limit_date": "2018-01-16 00:00:00",
                "price": "200.00",
                "freight_value": "20.00",
            },
        ],
    )
    _write_csv(
        raw_dir / ENTITY_FILES["order_payments"],
        ["order_id", "payment_sequential", "payment_type", "payment_installments", "payment_value"],
        [
            {
                "order_id": "o1",
                "payment_sequential": "1",
                "payment_type": "credit_card",
                "payment_installments": "2",
                "payment_value": "115.00",
            }
        ],
    )
    _write_csv(
        raw_dir / ENTITY_FILES["order_reviews"],
        [
            "review_id",
            "order_id",
            "review_score",
            "review_comment_title",
            "review_comment_message",
            "review_creation_date",
            "review_answer_timestamp",
        ],
        [
            {
                "review_id": "r1",
                "order_id": "o1",
                "review_score": "5",
                "review_comment_title": "Otimo",
                "review_comment_message": "Muito bom",
                "review_creation_date": "2018-01-16 00:00:00",
                "review_answer_timestamp": "2018-01-17 00:00:00",
            }
        ],
    )
    _write_csv(
        raw_dir / ENTITY_FILES["customers"],
        ["customer_id", "customer_unique_id", "customer_zip_code_prefix", "customer_city", "customer_state"],
        [
            {
                "customer_id": "c1",
                "customer_unique_id": "cu1",
                "customer_zip_code_prefix": "01000",
                "customer_city": "sao paulo",
                "customer_state": "SP",
            }
        ],
    )
    _write_csv(
        raw_dir / ENTITY_FILES["sellers"],
        ["seller_id", "seller_zip_code_prefix", "seller_city", "seller_state"],
        [
            {
                "seller_id": "s1",
                "seller_zip_code_prefix": "02000",
                "seller_city": "sao paulo",
                "seller_state": "SP",
            }
        ],
    )
    _write_csv(
        raw_dir / ENTITY_FILES["products"],
        [
            "product_id",
            "product_category_name",
            "product_name_lenght",
            "product_description_lenght",
            "product_photos_qty",
            "product_weight_g",
            "product_length_cm",
            "product_height_cm",
            "product_width_cm",
        ],
        [
            {
                "product_id": "p1",
                "product_category_name": "informatica",
                "product_name_lenght": "20",
                "product_description_lenght": "100",
                "product_photos_qty": "1",
                "product_weight_g": "300",
                "product_length_cm": "15",
                "product_height_cm": "10",
                "product_width_cm": "10",
            }
        ],
    )


def test_generate_daily_batch_preserves_referential_integrity(tmp_path: Path) -> None:
    raw_dir = tmp_path / "raw"
    out_dir = tmp_path / "batches"
    _create_mini_raw_dataset(raw_dir)

    summary = generate_daily_batch("2018-01-10", raw_dir=raw_dir, out_dir=out_dir)

    assert summary.counts["orders"] == 1
    assert summary.counts["order_items"] == 1
    assert summary.counts["customers"] == 1
    assert summary.counts["sellers"] == 1
    assert summary.counts["products"] == 1

    # A pré-checagem da landing zone deve aprovar o lote limpo
    file_counts = validate_landing_volume(volume_root=out_dir)
    assert all(count == 1 for count in file_counts.values())


def test_inject_incident_is_blocked_by_landing_schema_validator(tmp_path: Path) -> None:
    """Valida a ação preventiva do Postmortem #001: barrar schema drift antes da Bronze."""
    raw_dir = tmp_path / "raw"
    out_dir = tmp_path / "batches"
    _create_mini_raw_dataset(raw_dir)

    summary = generate_daily_batch(
        "2018-01-10", raw_dir=raw_dir, out_dir=out_dir, inject_incident=True
    )
    assert summary.incident_injected is True
    assert summary.counts["order_items"] == 2  # 1 original + 1 duplicada

    with pytest.raises(RuntimeError, match="Schema drift detectado.*price"):
        validate_landing_volume(volume_root=out_dir)
