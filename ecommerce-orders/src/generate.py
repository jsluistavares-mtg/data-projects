"""Gera dois lotes CSV sintéticos. A semente fixa torna o arquivo reproduzível."""

from __future__ import annotations

import csv
import json
import random
from datetime import date, timedelta
from decimal import Decimal, ROUND_HALF_UP
from pathlib import Path

from src.config import PROJECT_ROOT

SEED = 20260107
N_CUSTOMERS = 40
N_PRODUCTS = 12
N_ORDERS_BATCH_1 = 200
N_ORDERS_BATCH_2 = 20

CITIES = [
    "Sao Paulo",
    "Curitiba",
    "Recife",
    "Belo Horizonte",
    "Porto Alegre",
]
CATEGORIES = ["casa", "eletronicos", "livros", "esporte"]

CUSTOMER_HEADER = ["customer_id", "customer_name", "city", "signup_date"]
PRODUCT_HEADER = ["product_id", "product_name", "category", "unit_price_brl"]
ORDER_HEADER = ["order_id", "customer_id", "order_ts", "status"]
ITEM_HEADER = ["order_item_id", "order_id", "product_id", "quantity", "unit_price_brl"]
PAYMENT_HEADER = ["payment_id", "order_id", "payment_ts", "amount_brl", "status"]
REFUND_HEADER = ["refund_id", "order_id", "refund_ts", "amount_brl"]


def money(value: Decimal) -> Decimal:
    return value.quantize(Decimal("0.01"), rounding=ROUND_HALF_UP)


def fmt(value: Decimal) -> str:
    return f"{value:.2f}"


def write_csv(path: Path, header: list[str], rows: list[list[str]]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("w", encoding="utf-8", newline="") as handle:
        writer = csv.writer(handle, lineterminator="\n")
        writer.writerow(header)
        writer.writerows(rows)


def order_date_for(index: int) -> date:
    if index >= N_ORDERS_BATCH_1:
        return date(2026, 1, 8)
    if index % 10 == 0:
        return date(2026, 1, 5) + timedelta(days=index % 3)
    return date(2026, 1, 1) + timedelta(days=index % 7)


def build_samples(target: Path) -> None:
    rng = random.Random(SEED)
    customers = []
    for index in range(N_CUSTOMERS):
        customers.append(
            {
                "customer_id": f"cus_{index:04d}",
                "customer_name": f"Cliente {index:04d}",
                "city": CITIES[index % len(CITIES)],
                "signup_date": (date(2025, 1, 1) + timedelta(days=index * 3)).isoformat(),
            }
        )
    products = []
    for index in range(N_PRODUCTS):
        products.append(
            {
                "product_id": f"prd_{index:04d}",
                "product_name": f"Produto {index:04d}",
                "category": CATEGORIES[index % len(CATEGORIES)],
                "unit_price_brl": money(Decimal(10 + (index * 7) % 90) + Decimal("0.90")),
            }
        )

    orders: list[dict] = []
    item_seq = 0
    total_orders = N_ORDERS_BATCH_1 + N_ORDERS_BATCH_2
    for index in range(total_orders):
        day = order_date_for(index)
        hour = 8 + (index % 10)
        item_count = rng.randint(1, 3)
        item_rows = []
        amount = Decimal("0.00")
        for offset in range(item_count):
            product = products[(index + offset) % len(products)]
            quantity = rng.randint(1, 3)
            unit = product["unit_price_brl"]
            amount += money(unit * quantity)
            item_rows.append(
                [
                    f"itm_{item_seq:05d}",
                    f"ord_{index:04d}",
                    product["product_id"],
                    str(quantity),
                    fmt(unit),
                ]
            )
            item_seq += 1
        unpaid = index < N_ORDERS_BATCH_1 and index % 10 == 0
        orders.append(
            {
                "index": index,
                "batch": 1 if index < N_ORDERS_BATCH_1 else 2,
                "order_id": f"ord_{index:04d}",
                "customer_id": f"cus_{index % N_CUSTOMERS:04d}",
                "order_ts": f"{day.isoformat()}T{hour:02d}:00:00",
                "order_date": day.isoformat(),
                "items": item_rows,
                "amount": money(amount),
                "unpaid_in_batch_1": unpaid,
            }
        )

    refund_order = next(order for order in orders if order["index"] == 6)
    late_orders = [order for order in orders if order["unpaid_in_batch_1"]]
    sample_late = next(order for order in late_orders if order["order_id"] == "ord_0010")

    batch_rows = {1: _empty_bucket(), 2: _empty_bucket()}
    for order in orders:
        bucket = batch_rows[order["batch"]]
        bucket["orders"].append(
            [order["order_id"], order["customer_id"], order["order_ts"], "placed"]
        )
        bucket["items"].extend(order["items"])
        if order["batch"] == 2 or not order["unpaid_in_batch_1"]:
            paid_on = order["order_date"] if order["batch"] == 1 else "2026-01-08"
            bucket["payments"].append(
                [
                    f"pay_{order['index']:04d}",
                    order["order_id"],
                    f"{paid_on}T15:00:00",
                    fmt(order["amount"]),
                    "paid",
                ]
            )

    for order in late_orders:
        batch_rows[2]["payments"].append(
            [
                f"pay_{order['index']:04d}",
                order["order_id"],
                "2026-01-08T15:00:00",
                fmt(order["amount"]),
                "paid",
            ]
        )
    refund_amount = money(refund_order["amount"] / 2)
    batch_rows[2]["refunds"].append(
        [
            "ref_0001",
            refund_order["order_id"],
            "2026-01-08T16:00:00",
            fmt(refund_amount),
        ]
    )

    city_override = {"cus_0000": "Curitiba"}
    product_rows = [
        [
            product["product_id"],
            product["product_name"],
            product["category"],
            fmt(product["unit_price_brl"]),
        ]
        for product in products
    ]
    for batch, folder in ((1, "batch_2026-01-07"), (2, "batch_2026-01-08")):
        destination = target / folder
        overrides = city_override if batch == 2 else {}
        customer_rows = [
            [
                customer["customer_id"],
                customer["customer_name"],
                overrides.get(customer["customer_id"], customer["city"]),
                customer["signup_date"],
            ]
            for customer in customers
        ]
        write_csv(destination / "customers.csv", CUSTOMER_HEADER, customer_rows)
        write_csv(destination / "products.csv", PRODUCT_HEADER, product_rows)
        write_csv(destination / "orders.csv", ORDER_HEADER, batch_rows[batch]["orders"])
        write_csv(destination / "order_items.csv", ITEM_HEADER, batch_rows[batch]["items"])
        write_csv(destination / "payments.csv", PAYMENT_HEADER, batch_rows[batch]["payments"])
        write_csv(destination / "refunds.csv", REFUND_HEADER, batch_rows[batch]["refunds"])

    manifest = {
        "seed": SEED,
        "batch_1": {
            "dir": "batch_2026-01-07",
            "from": "2026-01-01",
            "to": "2026-01-07",
            "orders": N_ORDERS_BATCH_1,
        },
        "batch_2": {
            "dir": "batch_2026-01-08",
            "from": "2026-01-08",
            "to": "2026-01-08",
            "orders": N_ORDERS_BATCH_2,
        },
        "customer_city_change": {
            "customer_id": "cus_0000",
            "city_batch_1": "Sao Paulo",
            "city_batch_2": "Curitiba",
        },
        "sample_late_order_id": sample_late["order_id"],
        "sample_late_order_date": sample_late["order_date"],
        "late_payment_order_ids": [order["order_id"] for order in late_orders],
        "refund_order_id": refund_order["order_id"],
        "refund_order_date": refund_order["order_date"],
    }
    manifest_path = target / "manifest.json"
    manifest_path.write_text(
        json.dumps(manifest, indent=2) + "\n",
        encoding="utf-8",
    )
    print(f"amostras em {target}")


def _empty_bucket() -> dict[str, list[list[str]]]:
    return {"orders": [], "items": [], "payments": [], "refunds": []}


def main() -> None:
    build_samples(PROJECT_ROOT / "data" / "samples")


if __name__ == "__main__":
    main()
