"""Comando da carga. Reprocessar é repetir o mesmo intervalo."""

from __future__ import annotations

import argparse
import sys

from src.bronze import load_bronze
from src.config import make_run
from src.gold import load_gold
from src.quality import QualityError, assert_silver_quality
from src.session import get_spark
from src.silver import load_silver


def publish_gold(spark, run) -> None:
    assert_silver_quality(spark, run)
    load_gold(spark, run)


def run_load(
    spark,
    *,
    lake: str | None,
    batch_dir: str,
    date_from: str,
    date_to: str,
    late_days: int | None,
) -> None:
    run = make_run(
        lake=lake,
        batch_dir=batch_dir,
        date_from=date_from,
        date_to=date_to,
        late_days=late_days,
    )
    print(
        f"intervalo solicitado {run.date_from}..{run.date_to}; "
        f"janela efetiva {run.effective_from}..{run.date_to}; "
        f"lote {run.batch_id}"
    )
    try:
        load_bronze(spark, run)
    except Exception as exc:
        raise RuntimeError(
            f"falha na bronze; intervalo {run.date_from}..{run.date_to} "
            "nao foi publicado na silver nem na gold"
        ) from exc
    try:
        load_silver(spark, run)
    except Exception as exc:
        raise RuntimeError(
            f"falha na silver; intervalo {run.effective_from}..{run.date_to} "
            "nao foi publicado na gold"
        ) from exc
    publish_gold(spark, run)


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(
        description="Carga bronze, silver e gold de pedidos"
    )
    parser.add_argument("--from", dest="date_from", required=True)
    parser.add_argument("--to", dest="date_to", required=True)
    parser.add_argument("--batch-dir", required=True)
    parser.add_argument("--lake-path", default=None)
    parser.add_argument("--late-days", type=int, default=None)
    args = parser.parse_args(argv)
    try:
        run_load(
            get_spark(),
            lake=args.lake_path,
            batch_dir=args.batch_dir,
            date_from=args.date_from,
            date_to=args.date_to,
            late_days=args.late_days,
        )
    except (QualityError, ValueError, RuntimeError) as exc:
        print(f"falha: {exc}", file=sys.stderr)
        if exc.__cause__ is not None:
            print(f"causa: {type(exc.__cause__).__name__}", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
