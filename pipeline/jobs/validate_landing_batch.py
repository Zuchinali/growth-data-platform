"""Tarefa 1 do Lakeflow Job: verifica presença e contrato de schema na landing zone.

Além de garantir que todas as 7 entidades possuem CSVs em /Volumes/workspace/olist_raw/landing/,
valida o cabeçalho obrigatório de cada CSV (ação preventiva do Postmortem 001) para barrar
schema drift em ~15s ANTES de ingerir registros corrompidos na camada Bronze.
"""

from __future__ import annotations

import csv
from pathlib import Path

VOLUME_ROOT = Path("/Volumes/workspace/olist_raw/landing")

REQUIRED_SCHEMAS: dict[str, set[str]] = {
    "orders": {
        "order_id",
        "customer_id",
        "order_status",
        "order_purchase_timestamp",
        "order_delivered_customer_date",
        "order_estimated_delivery_date",
    },
    "order_items": {
        "order_id",
        "order_item_id",
        "product_id",
        "seller_id",
        "shipping_limit_date",
        "price",
        "freight_value",
    },
    "order_payments": {
        "order_id",
        "payment_sequential",
        "payment_type",
        "payment_installments",
        "payment_value",
    },
    "order_reviews": {
        "review_id",
        "order_id",
        "review_score",
        "review_creation_date",
        "review_answer_timestamp",
    },
    "customers": {
        "customer_id",
        "customer_unique_id",
        "customer_zip_code_prefix",
        "customer_city",
        "customer_state",
    },
    "sellers": {
        "seller_id",
        "seller_zip_code_prefix",
        "seller_city",
        "seller_state",
    },
    "products": {
        "product_id",
        "product_category_name",
        "product_name_lenght",
        "product_description_lenght",
    },
}


def _read_csv_header(csv_path: Path) -> set[str]:
    with csv_path.open("r", encoding="utf-8", newline="") as handle:
        reader = csv.reader(handle)
        header = next(reader, [])
    return {col.strip().lstrip("\ufeff") for col in header}


def validate_landing_volume(volume_root: Path = VOLUME_ROOT) -> dict[str, int]:
    """Valida existência de arquivos e colunas obrigatórias de cada entidade na landing zone."""
    if not volume_root.exists():
        raise FileNotFoundError(f"Volume de landing não encontrado: {volume_root}")

    file_counts: dict[str, int] = {}
    errors: list[str] = []

    for entity, required_cols in REQUIRED_SCHEMAS.items():
        entity_dir = volume_root / entity
        csv_files = sorted(entity_dir.rglob("*.csv")) if entity_dir.exists() else []
        file_counts[entity] = len(csv_files)

        if not csv_files:
            errors.append(f"[{entity}] Nenhum arquivo CSV encontrado em {entity_dir}.")
            continue

        for csv_path in csv_files:
            actual_cols = _read_csv_header(csv_path)
            missing_cols = sorted(required_cols - actual_cols)
            if missing_cols:
                errors.append(
                    f"[{entity}] Schema drift detectado em '{csv_path.name}': "
                    f"colunas obrigatórias ausentes: {', '.join(missing_cols)}"
                )

    if errors:
        report = "\n".join(f"  - {err}" for err in errors)
        raise RuntimeError(f"Falha na pré-checagem da landing zone:\n{report}")

    return file_counts


def main() -> None:
    counts = validate_landing_volume()
    print("[OK] Pré-checagem de presença e contrato de schema aprovada:")
    for entity, total_files in counts.items():
        print(f"  - {entity:15s}: {total_files} arquivo(s) CSV válidos")


if __name__ == "__main__":
    main()
