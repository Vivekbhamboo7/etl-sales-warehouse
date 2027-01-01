
from contextlib import redirect_stdout
import io
import sqlite3
import subprocess
import sys
import tempfile
import unittest
from datetime import date
from pathlib import Path
from unittest.mock import patch

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from etl_pipeline.cli import main
from etl_pipeline.generate_data import generate_rows
from etl_pipeline.load import load_warehouse
from etl_pipeline.pipeline import run_pipeline
from etl_pipeline.report import run_reports
from etl_pipeline.transform import transform_rows, write_rejects


def raw_row(**over):
    row = {
        "order_id": "ORD-1", "customer_id": "C100", "customer_name": "aarav sharma",
        "product_id": "P01", "product_name": "Wireless Headphones",
        "category": "electronics", "region": " north ",
        "order_date": "2025-01-15", "quantity": "2", "unit_price": "2999",
    }
    row.update(over)
    return row


class TestTransform(unittest.TestCase):
    def test_clean_row_is_typed_and_standardised(self):
        clean, rejects = transform_rows([raw_row()])
        self.assertEqual(len(clean), 1)
        self.assertEqual(rejects, [])
        self.assertEqual(clean[0]["customer_name"], "Aarav Sharma")
        self.assertEqual(clean[0]["region"], "North")
        self.assertEqual(clean[0]["category"], "Electronics")
        self.assertEqual(clean[0]["revenue"], 5998.0)
        self.assertEqual(clean[0]["order_date"].isoformat(), "2025-01-15")

    def test_alternate_date_format_parsed(self):
        clean, _ = transform_rows([raw_row(order_date="15/01/2025")])
        self.assertEqual(clean[0]["order_date"].isoformat(), "2025-01-15")

    def test_duplicate_order_rejected(self):
        clean, rejects = transform_rows([raw_row(), raw_row()])
        self.assertEqual(len(clean), 1)
        self.assertEqual(len(rejects), 1)
        self.assertIn("duplicate", rejects[0].reason)

    def test_missing_value_rejected(self):
        _, rejects = transform_rows([raw_row(customer_name="")])
        self.assertIn("missing", rejects[0].reason)

    def test_bad_date_rejected(self):
        _, rejects = transform_rows([raw_row(order_date="32/13/2025")])
        self.assertIn("order_date", rejects[0].reason)

    def test_negative_quantity_rejected(self):
        _, rejects = transform_rows([raw_row(quantity="-2")])
        self.assertIn("positive", rejects[0].reason)

    def test_bad_price_rejected(self):
        _, rejects = transform_rows([raw_row(unit_price="free")])
        self.assertIn("unit_price", rejects[0].reason)

    def test_generated_data_counts(self):
        rows = generate_rows()
        clean, rejects = transform_rows(rows)
        self.assertEqual(len(rows), 128)
        self.assertEqual(len(clean), 120)
        self.assertEqual(len(rejects), 8)

    def test_write_rejects(self):
        _, rejects = transform_rows([raw_row(quantity="-1")])
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / "rejects.csv"
            write_rejects(rejects, path)
            text = path.read_text()
            self.assertIn("_reject_reason", text)
            self.assertIn("positive", text)


class TestLoad(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.db = str(Path(self.tmp.name) / "wh.db")
        clean, _ = transform_rows(generate_rows())
        self.clean = clean

    def tearDown(self):
        self.tmp.cleanup()

    def test_non_positive_quantities_rejected_before_dimension_writes(self):
        valid = self.clean[0]
        bad = [dict(valid, order_id=f"bad-{qty}", quantity=qty, customer_id="unused",
                    product_id="unused", region="unused", order_date=date(2030, 1, 1))
               for qty in (0, -2)]
        stats = load_warehouse(self.db, [bad[0], valid, bad[1]])
        self.assertEqual((stats.fact_inserted, stats.fact_skipped_existing), (1, 0))
        self.assertEqual((stats.dim_customers, stats.dim_products,
                          stats.dim_regions, stats.dim_dates), (1, 1, 1, 1))
        self.assertEqual(stats.watermark, valid["order_date"].isoformat())
        self.assertEqual([reject.row for reject in stats.rejects], bad)
        for reject in stats.rejects:
            self.assertEqual(reject.category, "non_positive_quantity")
            self.assertIn("quantity must be positive", reject.reason)
            self.assertIn(str(reject.row["quantity"]), reject.reason)

        rerun = load_warehouse(self.db, [*bad, valid])
        self.assertEqual((rerun.fact_inserted, rerun.fact_skipped_existing), (0, 1))
        self.assertEqual(len(rerun.rejects), 2)

    def test_star_schema_loaded(self):
        stats = load_warehouse(self.db, self.clean)
        self.assertEqual(stats.fact_inserted, 120)
        self.assertEqual(stats.fact_skipped_existing, 0)
        self.assertGreater(stats.dim_customers, 0)
        self.assertEqual(stats.dim_products, 10)
        self.assertEqual(stats.dim_regions, 5)
        conn = sqlite3.connect(self.db)
        tables = {r[0] for r in conn.execute(
            "SELECT name FROM sqlite_master WHERE type='table'")}
        self.assertTrue({"fact_sales", "dim_customer", "dim_product",
                         "dim_date", "dim_region", "etl_watermark"} <= tables)
        # Referential integrity: every fact joins to all dims.
        orphans = conn.execute("""
            SELECT COUNT(*) FROM fact_sales f
            LEFT JOIN dim_customer c ON c.customer_key = f.customer_key
            LEFT JOIN dim_product p ON p.product_key = f.product_key
            LEFT JOIN dim_date d ON d.date_key = f.date_key
            LEFT JOIN dim_region r ON r.region_key = f.region_key
            WHERE c.customer_key IS NULL OR p.product_key IS NULL
               OR r.region_key IS NULL OR d.date_key IS NULL
        """).fetchone()[0]
        self.assertEqual(orphans, 0)
        conn.close()

    def test_rerun_is_idempotent_incremental(self):
        load_warehouse(self.db, self.clean)
        stats = load_warehouse(self.db, self.clean)
        self.assertEqual(stats.fact_inserted, 0)
        self.assertEqual(stats.fact_skipped_existing, 120)
        conn = sqlite3.connect(self.db)
        self.assertEqual(conn.execute("SELECT COUNT(*) FROM fact_sales").fetchone()[0], 120)
        conn.close()

    def test_incremental_new_rows_only(self):
        load_warehouse(self.db, self.clean[:100])
        stats = load_warehouse(self.db, self.clean)
        self.assertEqual(stats.fact_inserted, 20)
        self.assertEqual(stats.fact_skipped_existing, 100)

    def test_watermark_recorded(self):
        stats = load_warehouse(self.db, self.clean)
        self.assertIsNotNone(stats.watermark)
        conn = sqlite3.connect(self.db)
        row = conn.execute(
            "SELECT last_order_date, rows_loaded_total FROM etl_watermark").fetchone()
        self.assertEqual(row[0], stats.watermark)
        self.assertEqual(row[1], 120)
        conn.close()

    def test_revenue_integrity(self):
        load_warehouse(self.db, self.clean)
        conn = sqlite3.connect(self.db)
        bad = conn.execute(
            "SELECT COUNT(*) FROM fact_sales WHERE ABS(revenue - quantity*unit_price) > 0.01"
        ).fetchone()[0]
        self.assertEqual(bad, 0)
        conn.close()


class TestReportAndPipeline(unittest.TestCase):
    def test_reject_write_failure_prevents_load(self):
        with tempfile.TemporaryDirectory() as tmp:
            db = Path(tmp) / "wh.db"
            with patch("etl_pipeline.pipeline.extract_csv", return_value=[raw_row()]):
                # A directory cannot be opened as the reject CSV.
                with self.assertRaises(OSError):
                    run_pipeline("sales.csv", db, tmp)
            self.assertFalse(db.exists())

    def test_load_rejects_join_transform_rejects_in_csv_and_summary(self):
        import csv

        rows = [raw_row(), raw_row(order_id="ORD-2", quantity="bad")]
        clean, rejects = transform_rows(rows)
        # Simulate a bad quantity reaching the load stage despite transformation.
        clean[0]["quantity"] = 0
        with tempfile.TemporaryDirectory() as tmp:
            folder = Path(tmp)
            path = folder / "rejects.csv"
            with patch("etl_pipeline.pipeline.extract_csv", return_value=rows), \
                    patch("etl_pipeline.pipeline.transform_rows", return_value=(clean, rejects)):
                result = run_pipeline("sales.csv", folder / "wh.db", path)
            self.assertEqual((result.raw_rows, result.clean_rows, result.rejected_rows), (2, 0, 2))
            self.assertEqual(result.rejection_counts, {"non_integer_quantity": 1, "non_positive_quantity": 1})
            with path.open(newline="", encoding="utf-8") as fh:
                reasons = {r["order_id"]: r["_reject_reason"] for r in csv.DictReader(fh)}
            self.assertIn("quantity must be positive", reasons["ORD-1"])
            self.assertIn("not an integer", reasons["ORD-2"])

    def test_reports_return_rows_and_totals_match(self):
        with tempfile.TemporaryDirectory() as tmp:
            db = str(Path(tmp) / "wh.db")
            clean, _ = transform_rows(generate_rows())
            load_warehouse(db, clean)
            results = run_reports(db)
            for name, rows in results.items():
                self.assertTrue(rows, f"{name} returned no rows")
            total_by_region = sum(r[2] for r in results["revenue_by_region"])
            total = results["average_order_value"][0][1]
            self.assertAlmostEqual(total_by_region, total, places=2)
            self.assertEqual(results["average_order_value"][0][0], 120)

    def test_customer_lifetime_value_keeps_namesakes_separate(self):
        with tempfile.TemporaryDirectory() as tmp:
            db = str(Path(tmp) / "wh.db")
            orders, rejects = transform_rows([
                raw_row(unit_price="10.25"),
                raw_row(order_id="ORD-2", order_date="2025-02-12", quantity="1", unit_price="5"),
                raw_row(order_id="ORD-3", customer_id="C200", unit_price="8"),
            ])
            self.assertEqual(rejects, [])
            load_warehouse(db, orders)
            load_warehouse(db, orders)
            self.assertNotIn("customer_lifetime_value", run_reports(db))
            self.assertEqual(run_reports(db, customer_lifetime_value=True), {
                "customer_lifetime_value": [
                    ("C100", "Aarav Sharma", 2, 25.5),
                    ("C200", "Aarav Sharma", 1, 16.0),
                ],
            })

    def test_customer_lifetime_value_cli_lists_every_customer(self):
        with tempfile.TemporaryDirectory() as tmp:
            db = str(Path(tmp) / "wh.db")
            orders, _ = transform_rows([
                raw_row(order_id=f"ORD-{i}", customer_id=f"C{i}") for i in reversed(range(6))
            ])
            load_warehouse(db, orders)
            output = io.StringIO()
            with redirect_stdout(output):
                self.assertEqual(main(["report", "--db", db, "--customer-lifetime-value"]), 0)
            lines = output.getvalue().strip().splitlines()
            self.assertEqual(lines[0], "== Customer Lifetime Value ==")
            self.assertEqual([line.split("|")[0].strip() for line in lines[1:]],
                             [f"C{i}" for i in range(6)])

    def test_monthly_report_groups_by_year_and_month(self):
        # Deliberately insert out of chronological order and span years.
        raw = [
            raw_row(order_id="M1", order_date="2025-12-03", quantity="1", unit_price="5.50"),
            raw_row(order_id="M2", order_date="2025-01-15", quantity="2", unit_price="10.10"),
            raw_row(order_id="M3", order_date="2024-12-31", quantity="3", unit_price="7.00"),
            raw_row(order_id="M4", order_date="2025-01-28", quantity="1", unit_price="7.25"),
        ]
        clean, rejects = transform_rows(raw)
        self.assertEqual(rejects, [])
        with tempfile.TemporaryDirectory() as tmp:
            db = Path(tmp) / "wh.db"
            load_warehouse(db, clean)
            results = run_reports(db, monthly_only=True)
            self.assertEqual(list(results), ["revenue_by_month"])
            self.assertEqual(results["revenue_by_month"], [
                (2024, 12, date(2024, 12, 1).strftime("%B"), 1, 21.0),
                (2025, 1, date(2025, 1, 1).strftime("%B"), 2, 27.45),
                (2025, 12, date(2025, 12, 1).strftime("%B"), 1, 5.5),
            ])
            all_reports = run_reports(db)
            self.assertEqual(all_reports["revenue_by_month"], results["revenue_by_month"])
            self.assertIn("revenue_by_region", all_reports)
            self.assertAlmostEqual(
                sum(row[4] for row in results["revenue_by_month"]),
                all_reports["average_order_value"][0][1],
                places=2,
            )

    def test_cli_monthly_flag_prints_only_monthly_report(self):
        with tempfile.TemporaryDirectory() as tmp:
            db = Path(tmp) / "wh.db"
            clean, _ = transform_rows([raw_row(order_id="M1")])
            load_warehouse(db, clean)
            command = [sys.executable, "-m", "etl_pipeline", "report", "--db", str(db)]
            cwd = Path(__file__).resolve().parents[1]
            result = subprocess.run(
                [*command, "--monthly"], capture_output=True, text=True, check=True, cwd=cwd,
            )
            self.assertEqual(result.stdout.strip().splitlines(), [
                "== Revenue By Month ==",
                f"  2025 | 1 | {date(2025, 1, 1).strftime('%B')} | 1 | 5998.0",
            ])
            default = subprocess.run(command, capture_output=True, text=True, check=True, cwd=cwd)
            self.assertIn("== Revenue By Month ==", default.stdout)
            self.assertIn("== Revenue By Region ==", default.stdout)

    def test_cli_monthly_flag_handles_empty_warehouse(self):
        with tempfile.TemporaryDirectory() as tmp:
            db = Path(tmp) / "wh.db"
            load_warehouse(db, [])
            result = subprocess.run(
                [sys.executable, "-m", "etl_pipeline", "report", "--db", str(db), "--monthly"],
                capture_output=True, text=True, check=True,
                cwd=Path(__file__).resolve().parents[1],
            )
            self.assertEqual(result.stdout.strip().splitlines(), [
                "== Revenue By Month ==",
                "  (no rows)",
            ])

    def test_full_pipeline_end_to_end(self):
        with tempfile.TemporaryDirectory() as tmp:
            tmp = Path(tmp)
            raw = tmp / "sales_raw.csv"
            from etl_pipeline.generate_data import main as gen
            gen(str(raw))
            result = run_pipeline(raw, tmp / "wh.db", tmp / "rejects.csv")
            self.assertEqual(result.raw_rows, 128)
            self.assertEqual(result.clean_rows, 120)
            self.assertEqual(result.rejected_rows, 8)
            self.assertEqual(result.load.fact_inserted, 120)
            self.assertTrue((tmp / "rejects.csv").exists())
            # Second run: nothing new inserted.
            result2 = run_pipeline(raw, tmp / "wh.db", tmp / "rejects.csv")
            self.assertEqual(result2.load.fact_inserted, 0)
            self.assertEqual(result2.load.fact_skipped_existing, 120)

    def test_pipeline_rejection_counts(self):
        with tempfile.TemporaryDirectory() as tmp:
            tmp = Path(tmp)
            raw = tmp / "sales_raw.csv"

            from etl_pipeline.generate_data import main as gen
            gen(str(raw))

            result = run_pipeline(raw, tmp / "wh.db", tmp / "rejects.csv")

            expected_counts = {
                "duplicate_order_id": 1,
                "missing_values": 2,
                "non_integer_quantity": 1,
                "non_numeric_unit_price": 1,
                "non_positive_quantity": 1,
                "non_positive_unit_price": 1,
                "unparseable_order_date": 1,
            }

            self.assertEqual(result.rejection_counts, expected_counts)
            self.assertEqual(sum(result.rejection_counts.values()),
                             result.rejected_rows)
            self.assertEqual(result.rejected_rows, 8)

    def test_cli_data_quality_summary(self):
        with tempfile.TemporaryDirectory() as tmp:
            tmp = Path(tmp)
            raw = tmp / "sales_raw.csv"

            from etl_pipeline.generate_data import main as gen
            gen(str(raw))

            output = io.StringIO()
            with redirect_stdout(output):
                exit_code = main([
                    "run",
                    "--raw", str(raw),
                    "--db", str(tmp / "wh.db"),
                    "--rejects", str(tmp / "rejects.csv"),
                ])

            self.assertEqual(exit_code, 0)
            lines = output.getvalue().splitlines()
            start = lines.index("Data Quality Summary:")

            self.assertEqual(lines[start + 1:start + 8], [
                "  duplicate_order_id: 1",
                "  missing_values: 2",
                "  non_integer_quantity: 1",
                "  non_numeric_unit_price: 1",
                "  non_positive_quantity: 1",
                "  non_positive_unit_price: 1",
                "  unparseable_order_date: 1",
            ])

    def test_data_quality_summary_no_rejects(self):
        import csv

        with tempfile.TemporaryDirectory() as tmp:
            tmp = Path(tmp)
            raw = tmp / "sales_raw.csv"
            row = raw_row()

            with raw.open("w", newline="", encoding="utf-8") as fh:
                writer = csv.DictWriter(fh, fieldnames=list(row))
                writer.writeheader()
                writer.writerow(row)

            result = run_pipeline(raw, tmp / "wh.db", tmp / "rejects.csv")
            self.assertEqual(result.rejected_rows, 0)
            self.assertEqual(result.rejection_counts, {})

            output = io.StringIO()
            with redirect_stdout(output):
                exit_code = main([
                    "run",
                    "--raw", str(raw),
                    "--db", str(tmp / "wh.db"),
                    "--rejects", str(tmp / "rejects.csv"),
                ])

            self.assertEqual(exit_code, 0)
            self.assertIn("Data Quality Summary:\n  No rejected records.",
                          output.getvalue())


if __name__ == "__main__":
    unittest.main()
