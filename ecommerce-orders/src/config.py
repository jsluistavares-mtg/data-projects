"""Intervalo, caminho do lake e nomes das tabelas."""

from __future__ import annotations

import os
import re
from dataclasses import dataclass
from datetime import datetime, timedelta
from pathlib import Path

PROJECT_ROOT = Path(__file__).resolve().parents[1]
DATE_PATTERN = re.compile(r"^\d{4}-\d{2}-\d{2}$")

BRONZE_TABLES = (
    "bronze_sales_customers",
    "bronze_sales_products",
    "bronze_sales_orders",
    "bronze_sales_order_items",
    "bronze_sales_payments",
    "bronze_sales_refunds",
)

SILVER_TABLES = (
    "silver_sales_customers",
    "silver_sales_products",
    "silver_sales_orders",
    "silver_sales_order_items",
    "silver_sales_payments",
    "silver_sales_refunds",
)

GOLD_DIMS = (
    "gold_sales_dim_customer",
    "gold_sales_dim_product",
)

GOLD_FACTS = (
    "gold_sales_fct_order_items",
    "gold_sales_fct_orders",
    "gold_sales_fct_daily_revenue",
)


def parse_date(value: str, name: str) -> str:
    if not DATE_PATTERN.match(value):
        raise ValueError(f"{name} deve estar no formato YYYY-MM-DD")
    datetime.strptime(value, "%Y-%m-%d")
    return value


def resolve_lake_path(explicit: str | None) -> Path:
    if explicit is not None and str(explicit).strip():
        return Path(explicit).expanduser().resolve()
    raw = os.environ.get("LAKE_PATH", "").strip()
    if raw:
        return Path(raw).expanduser().resolve()
    return (PROJECT_ROOT / "lake").resolve()


def resolve_late_days(explicit: int | None) -> int:
    if explicit is not None:
        days = explicit
    else:
        raw = os.environ.get("LATE_DAYS", "").strip()
        if not raw:
            days = 3
        else:
            try:
                days = int(raw)
            except ValueError as exc:
                raise ValueError("LATE_DAYS deve ser um inteiro") from exc
    if days < 0:
        raise ValueError("LATE_DAYS nao pode ser negativo")
    return days


@dataclass(frozen=True)
class Run:
    lake: Path
    batch_dir: Path
    date_from: str
    date_to: str
    late_days: int

    @property
    def effective_from(self) -> str:
        start = datetime.strptime(self.date_from, "%Y-%m-%d").date() - timedelta(
            days=self.late_days
        )
        return start.isoformat()

    @property
    def batch_id(self) -> str:
        return f"{self.date_from}_{self.date_to}"

    def table_path(self, layer: str, table: str) -> str:
        return (self.lake / layer / table).resolve().as_posix()

    def replacements(self) -> dict[str, str]:
        tables = {
            "BRONZE_SALES_CUSTOMERS": ("bronze", "bronze_sales_customers"),
            "BRONZE_SALES_PRODUCTS": ("bronze", "bronze_sales_products"),
            "BRONZE_SALES_ORDERS": ("bronze", "bronze_sales_orders"),
            "BRONZE_SALES_ORDER_ITEMS": ("bronze", "bronze_sales_order_items"),
            "BRONZE_SALES_PAYMENTS": ("bronze", "bronze_sales_payments"),
            "BRONZE_SALES_REFUNDS": ("bronze", "bronze_sales_refunds"),
            "SILVER_SALES_CUSTOMERS": ("silver", "silver_sales_customers"),
            "SILVER_SALES_PRODUCTS": ("silver", "silver_sales_products"),
            "SILVER_SALES_ORDERS": ("silver", "silver_sales_orders"),
            "SILVER_SALES_ORDER_ITEMS": ("silver", "silver_sales_order_items"),
            "SILVER_SALES_PAYMENTS": ("silver", "silver_sales_payments"),
            "SILVER_SALES_REFUNDS": ("silver", "silver_sales_refunds"),
            "GOLD_SALES_DIM_CUSTOMER": ("gold", "gold_sales_dim_customer"),
            "GOLD_SALES_DIM_PRODUCT": ("gold", "gold_sales_dim_product"),
            "GOLD_SALES_FCT_ORDER_ITEMS": ("gold", "gold_sales_fct_order_items"),
            "GOLD_SALES_FCT_ORDERS": ("gold", "gold_sales_fct_orders"),
            "GOLD_SALES_FCT_DAILY_REVENUE": ("gold", "gold_sales_fct_daily_revenue"),
        }
        values = {
            f"__{name}__": self.table_path(layer, table)
            for name, (layer, table) in tables.items()
        }
        values["__FROM_DATE__"] = self.date_from
        values["__TO_DATE__"] = self.date_to
        values["__EFFECTIVE_FROM__"] = self.effective_from
        values["__BATCH_ID__"] = self.batch_id
        return values


def make_run(
    *,
    lake: str | None,
    batch_dir: str,
    date_from: str,
    date_to: str,
    late_days: int | None,
) -> Run:
    parsed_from = parse_date(date_from, "--from")
    parsed_to = parse_date(date_to, "--to")
    if parsed_from > parsed_to:
        raise ValueError("--from nao pode ser maior que --to")
    batch = Path(batch_dir).expanduser().resolve()
    if not batch.is_dir():
        raise ValueError(f"batch-dir nao encontrado: {batch}")
    return Run(
        lake=resolve_lake_path(lake),
        batch_dir=batch,
        date_from=parsed_from,
        date_to=parsed_to,
        late_days=resolve_late_days(late_days),
    )
