"""Simulador de ingestão diária incremental para o dataset da Olist.

Fatia os CSVs históricos da Olist por data de pedido (order_purchase_timestamp),
mantendo integridade referencial entre pedidos, itens, pagamentos, avaliações,
clientes, vendedores e produtos, e opcionalmente envia os lotes para um Volume
do Unity Catalog no Databricks.

Uso básico (geração local):
    python pipeline/scripts/batch_simulator.py --date 2018-01-10

Uso com upload para o Volume do Unity Catalog:
    python pipeline/scripts/batch_simulator.py --date 2018-01-10 --upload

Uso para simular incidente (Aula 6 — schema drift + duplicação em order_items):
    python pipeline/scripts/batch_simulator.py --date 2018-01-13 --inject-incident --upload
"""

from __future__ import annotations

import argparse
import csv
import subprocess
from collections.abc import Iterable
from dataclasses import dataclass
from datetime import date, timedelta
from pathlib import Path

DEFAULT_RAW_DIR = Path("data/raw")
DEFAULT_OUT_DIR = Path("data/batches")
DEFAULT_VOLUME_ROOT = "dbfs:/Volumes/workspace/olist_raw/landing"

ENTITY_FILES: dict[str, str] = {
    "orders": "olist_orders_dataset.csv",
    "order_items": "olist_order_items_dataset.csv",
    "order_payments": "olist_order_payments_dataset.csv",
    "order_reviews": "olist_order_reviews_dataset.csv",
    "customers": "olist_customers_dataset.csv",
    "sellers": "olist_sellers_dataset.csv",
    "products": "olist_products_dataset.csv",
}


@dataclass(frozen=True)
class BatchSummary:
    batch_date: str
    counts: dict[str, int]
    files: dict[str, Path]
    incident_injected: bool = False


def _read_csv_rows(path: Path) -> tuple[list[str], list[dict[str, str]]]:
    with path.open("r", encoding="utf-8", newline="") as handle:
        reader = csv.DictReader(handle)
        fieldnames = list(reader.fieldnames or [])
        return fieldnames, list(reader)


def _write_csv_rows(path: Path, fieldnames: list[str], rows: Iterable[dict[str, str]]) -> int:
    path.parent.mkdir(parents=True, exist_ok=True)
    count = 0
    with path.open("w", encoding="utf-8", newline="") as handle:
        writer = csv.DictWriter(handle, fieldnames=fieldnames)
        writer.writeheader()
        for row in rows:
            writer.writerow(row)
            count += 1
    return count


def _corrupt_order_items(
    fieldnames: list[str], rows: list[dict[str, str]]
) -> tuple[list[str], list[dict[str, str]]]:
    """Injeta falha realista para a Aula 6: schema drift (price -> item_price) e duplicatas."""
    new_fieldnames = ["item_price" if col == "price" else col for col in fieldnames]
    corrupted_rows: list[dict[str, str]] = []
    for row in rows:
        updated = dict(row)
        if "price" in updated:
            updated["item_price"] = updated.pop("price")
        corrupted_rows.append(updated)

    # Duplica os primeiros 10 itens para simular reenvio duplicado da origem
    duplicated_slice = [dict(r) for r in corrupted_slice(corrupted_rows, limit=10)]
    return new_fieldnames, corrupted_rows + duplicated_slice


def corrupted_slice(rows: list[dict[str, str]], limit: int) -> list[dict[str, str]]:
    return rows[:limit]


def generate_daily_batch(
    batch_date: str,
    raw_dir: Path = DEFAULT_RAW_DIR,
    out_dir: Path = DEFAULT_OUT_DIR,
    inject_incident: bool = False,
) -> BatchSummary:
    """Gera os CSVs de um único dia mantendo integridade referencial entre entidades."""
    orders_fields, orders_all = _read_csv_rows(raw_dir / ENTITY_FILES["orders"])
    orders_day = [
        r for r in orders_all if (r.get("order_purchase_timestamp") or "").startswith(batch_date)
    ]

    order_ids = {r["order_id"] for r in orders_day}
    customer_ids = {r["customer_id"] for r in orders_day}

    items_fields, items_all = _read_csv_rows(raw_dir / ENTITY_FILES["order_items"])
    items_day = [r for r in items_all if r["order_id"] in order_ids]
    seller_ids = {r["seller_id"] for r in items_day}
    product_ids = {r["product_id"] for r in items_day}

    if inject_incident:
        items_fields, items_day = _corrupt_order_items(items_fields, items_day)

    payments_fields, payments_all = _read_csv_rows(raw_dir / ENTITY_FILES["order_payments"])
    payments_day = [r for r in payments_all if r["order_id"] in order_ids]

    reviews_fields, reviews_all = _read_csv_rows(raw_dir / ENTITY_FILES["order_reviews"])
    reviews_day = [r for r in reviews_all if r["order_id"] in order_ids]

    customers_fields, customers_all = _read_csv_rows(raw_dir / ENTITY_FILES["customers"])
    customers_day = [r for r in customers_all if r["customer_id"] in customer_ids]

    sellers_fields, sellers_all = _read_csv_rows(raw_dir / ENTITY_FILES["sellers"])
    sellers_day = [r for r in sellers_all if r["seller_id"] in seller_ids]

    products_fields, products_all = _read_csv_rows(raw_dir / ENTITY_FILES["products"])
    products_day = [r for r in products_all if r["product_id"] in product_ids]

    payloads: dict[str, tuple[list[str], list[dict[str, str]]]] = {
        "orders": (orders_fields, orders_day),
        "order_items": (items_fields, items_day),
        "order_payments": (payments_fields, payments_day),
        "order_reviews": (reviews_fields, reviews_day),
        "customers": (customers_fields, customers_day),
        "sellers": (sellers_fields, sellers_day),
        "products": (products_fields, products_day),
    }

    counts: dict[str, int] = {}
    files: dict[str, Path] = {}
    for entity, (fields, rows) in payloads.items():
        target = out_dir / entity / f"ingestion_date={batch_date}" / f"{entity}_{batch_date}.csv"
        counts[entity] = _write_csv_rows(target, fields, rows)
        files[entity] = target

    return BatchSummary(
        batch_date=batch_date,
        counts=counts,
        files=files,
        incident_injected=inject_incident,
    )


def upload_batch_to_volume(
    summary: BatchSummary,
    volume_root: str = DEFAULT_VOLUME_ROOT,
) -> None:
    """Envia todos os arquivos do lote para o Volume do Unity Catalog via Databricks CLI."""
    root = volume_root.rstrip("/")
    for entity, local_path in summary.files.items():
        remote_dir = f"{root}/{entity}/ingestion_date={summary.batch_date}"
        remote_path = f"{remote_dir}/{local_path.name}"
        subprocess.run(
            ["databricks", "fs", "mkdirs", remote_dir],
            check=True,
        )
        subprocess.run(
            ["databricks", "fs", "cp", str(local_path), remote_path, "--overwrite"],
            check=True,
        )
        print(f"  [UPLOAD] {local_path} -> {remote_path}")


def _date_range(start: str, end: str) -> list[str]:
    current = date.fromisoformat(start)
    last = date.fromisoformat(end)
    if current > last:
        raise ValueError("--start-date deve ser menor ou igual a --end-date")
    days: list[str] = []
    while current <= last:
        days.append(current.isoformat())
        current += timedelta(days=1)
    return days


def main() -> None:
    parser = argparse.ArgumentParser(
        description="Simula chegada diária de lotes da Olist no Unity Catalog Volume."
    )
    group = parser.add_mutually_exclusive_group(required=True)
    group.add_argument("--date", help="Data única do lote (YYYY-MM-DD), ex: 2018-01-10")
    group.add_argument("--start-date", help="Data inicial de um intervalo (YYYY-MM-DD)")
    parser.add_argument("--end-date", help="Data final do intervalo (usada com --start-date)")
    parser.add_argument("--raw-dir", type=Path, default=DEFAULT_RAW_DIR)
    parser.add_argument("--out-dir", type=Path, default=DEFAULT_OUT_DIR)
    parser.add_argument("--volume-root", default=DEFAULT_VOLUME_ROOT)
    parser.add_argument(
        "--upload",
        action="store_true",
        help="Envia os arquivos gerados para o Volume do Unity Catalog via Databricks CLI",
    )
    parser.add_argument(
        "--inject-incident",
        action="store_true",
        help="Injeta falha de schema drift (price -> item_price) e duplicatas em order_items",
    )
    args = parser.parse_args()

    if args.date:
        dates = [args.date]
    else:
        if not args.end_date:
            parser.error("--end-date é obrigatório quando --start-date é informado")
        dates = _date_range(args.start_date, args.end_date)

    for batch_date in dates:
        summary = generate_daily_batch(
            batch_date=batch_date,
            raw_dir=args.raw_dir,
            out_dir=args.out_dir,
            inject_incident=args.inject_incident,
        )
        flag = " [INCIDENTE INJETADO]" if summary.incident_injected else ""
        print(f"\nLote {summary.batch_date}{flag} gerado:")
        for entity, count in summary.counts.items():
            print(f"  - {entity:15s}: {count:4d} registros")

        if args.upload:
            upload_batch_to_volume(summary, volume_root=args.volume_root)


if __name__ == "__main__":
    main()
