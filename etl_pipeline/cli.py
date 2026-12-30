
"""CLI: python -m etl_pipeline run | report | generate"""
from __future__ import annotations

import argparse
import logging
import sys

from .generate_data import main as generate_main
from .pipeline import run_pipeline
from .report import format_reports, run_reports


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(prog="etl_pipeline",
                                     description="ETL sales warehouse pipeline")
    sub = parser.add_subparsers(dest="command", required=True)

    p_run = sub.add_parser("run", help="extract -> transform -> load")
    p_run.add_argument("--raw", default="data/raw/sales_raw.csv")
    p_run.add_argument("--db", default="warehouse.db")
    p_run.add_argument("--rejects", default="data/rejects.csv")

    p_rep = sub.add_parser("report", help="run reporting queries")
    p_rep.add_argument("--db", default="warehouse.db")
    p_rep.add_argument("--customer-lifetime-value", action="store_true",
                       help="show only order count and total recorded revenue per customer")
    p_rep.add_argument("--monthly", action="store_true",
                       help="print only the monthly revenue report")

    p_gen = sub.add_parser("generate", help="regenerate fictional raw data")
    p_gen.add_argument("--out", default="data/raw/sales_raw.csv")

    args = parser.parse_args(argv)
    logging.basicConfig(level=logging.INFO, format="%(levelname)s %(message)s")

    if args.command == "generate":
        generate_main(args.out)
        return 0
    if args.command == "run":
        result = run_pipeline(args.raw, args.db, args.rejects)
        print(f"\nPipeline complete: raw={result.raw_rows} clean={result.clean_rows} "
              f"rejected={result.rejected_rows} "
              f"facts_inserted={result.load.fact_inserted} "
              f"facts_skipped_existing={result.load.fact_skipped_existing} "
              f"watermark={result.load.watermark}")

        # Display rejected-record counts by rejection category.
        print("\nData Quality Summary:")
        if result.rejection_counts:
            for reason, count in sorted(result.rejection_counts.items()):
                print(f"  {reason}: {count}")
        else:
            print("  No rejected records.")

        print(f"Warehouse: {args.db} | Rejects: {args.rejects}")
        return 0
    if args.command == "report":
        results = run_reports(args.db, customer_lifetime_value=args.customer_lifetime_value, monthly_only=args.monthly)
        print(format_reports(results))
        return 0
    return 1


if __name__ == "__main__":
    sys.exit(main())
