"""Load stage: star schema in SQLite with surrogate keys and a watermark.

Schema
------
fact_sales(order_id UNIQUE, date_key, customer_key, product_key,
           region_key, quantity, unit_price, revenue)
dim_customer(customer_key PK, customer_id UNIQUE, customer_name)
dim_product(product_key PK, product_id UNIQUE, product_name, category)
dim_region(region_key PK, region_name UNIQUE)
dim_date(date_key PK YYYYMMDD, full_date, year, month, month_name, quarter, day_of_week)
etl_watermark(id=1, last_order_date, last_run_at, rows_loaded_total)

Incremental behaviour: fact_sales.order_id is UNIQUE and inserts use
INSERT OR IGNORE, so re-running the pipeline never duplicates facts.
The watermark records the newest order_date loaded and the last run time,
the same idea as a high-water mark in Informatica / Snowflake tasks.
"""
from __future__ import annotations

import sqlite3
from dataclasses import dataclass, field
from datetime import datetime, timezone
from pathlib import Path

from .transform import Reject, quantity_reject

DDL = """
CREATE TABLE IF NOT EXISTS dim_customer (
    customer_key INTEGER PRIMARY KEY AUTOINCREMENT,
    customer_id  TEXT NOT NULL UNIQUE,
    customer_name TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS dim_product (
    product_key  INTEGER PRIMARY KEY AUTOINCREMENT,
    product_id   TEXT NOT NULL UNIQUE,
    product_name TEXT NOT NULL,
    category     TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS dim_region (
    region_key  INTEGER PRIMARY KEY AUTOINCREMENT,
    region_name TEXT NOT NULL UNIQUE
);
CREATE TABLE IF NOT EXISTS dim_date (
    date_key    INTEGER PRIMARY KEY,
    full_date   TEXT NOT NULL UNIQUE,
    year        INTEGER NOT NULL,
    month       INTEGER NOT NULL,
    month_name  TEXT NOT NULL,
    quarter     INTEGER NOT NULL,
    day_of_week TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS fact_sales (
    order_id     TEXT NOT NULL UNIQUE,
    date_key     INTEGER NOT NULL REFERENCES dim_date(date_key),
    customer_key INTEGER NOT NULL REFERENCES dim_customer(customer_key),
    product_key  INTEGER NOT NULL REFERENCES dim_product(product_key),
    region_key   INTEGER NOT NULL REFERENCES dim_region(region_key),
    quantity     INTEGER NOT NULL,
    unit_price   REAL NOT NULL,
    revenue      REAL NOT NULL
);
CREATE TABLE IF NOT EXISTS etl_watermark (
    id INTEGER PRIMARY KEY CHECK (id = 1),
    last_order_date TEXT,
    last_run_at TEXT,
    rows_loaded_total INTEGER NOT NULL DEFAULT 0
);
"""


@dataclass
class LoadStats:
    fact_inserted: int = 0
    fact_skipped_existing: int = 0
    dim_customers: int = 0
    dim_products: int = 0
    dim_regions: int = 0
    dim_dates: int = 0
    watermark: str | None = None
    rejects: list[Reject] = field(default_factory=list)


def connect(db_path: str | Path) -> sqlite3.Connection:
    conn = sqlite3.connect(str(db_path))
    conn.execute("PRAGMA foreign_keys = ON")
    return conn


def _dim_key(conn, table, key_col, natural_col, natural_value, extra_cols=(), extra_vals=()):
    conn.execute(
        f"INSERT OR IGNORE INTO {table} ({natural_col}{''.join(', '+c for c in extra_cols)}) "
        f"VALUES (?{''.join(', ?' for _ in extra_cols)})",
        (natural_value, *extra_vals),
    )
    row = conn.execute(
        f"SELECT {key_col} FROM {table} WHERE {natural_col} = ?", (natural_value,)
    ).fetchone()
    return row[0]


def _date_key(conn, d) -> int:
    key = int(d.strftime("%Y%m%d"))
    conn.execute(
        "INSERT OR IGNORE INTO dim_date VALUES (?,?,?,?,?,?,?)",
        (key, d.isoformat(), d.year, d.month, d.strftime("%B"),
         (d.month - 1) // 3 + 1, d.strftime("%A")),
    )
    return key


def load_warehouse(db_path: str | Path, clean_rows: list[dict]) -> LoadStats:
    """Load typed rows idempotently, returning non-positive quantities in stats.rejects."""
    Path(db_path).parent.mkdir(parents=True, exist_ok=True)
    conn = connect(db_path)
    stats = LoadStats()
    try:
        conn.executescript(DDL)
        for row in clean_rows:
            reject = quantity_reject(row, row["quantity"])
            if reject is not None:
                stats.rejects.append(reject)
                continue

            customer_key = _dim_key(conn, "dim_customer", "customer_key",
                                    "customer_id", row["customer_id"],
                                    ("customer_name",), (row["customer_name"],))
            product_key = _dim_key(conn, "dim_product", "product_key",
                                   "product_id", row["product_id"],
                                   ("product_name", "category"),
                                   (row["product_name"], row["category"]))
            region_key = _dim_key(conn, "dim_region", "region_key",
                                  "region_name", row["region"])
            date_key = _date_key(conn, row["order_date"])

            cur = conn.execute(
                "INSERT OR IGNORE INTO fact_sales VALUES (?,?,?,?,?,?,?,?)",
                (row["order_id"], date_key, customer_key, product_key,
                 region_key, row["quantity"], row["unit_price"], row["revenue"]),
            )
            if cur.rowcount == 1:
                stats.fact_inserted += 1
            else:
                stats.fact_skipped_existing += 1

        stats.dim_customers = conn.execute("SELECT COUNT(*) FROM dim_customer").fetchone()[0]
        stats.dim_products = conn.execute("SELECT COUNT(*) FROM dim_product").fetchone()[0]
        stats.dim_regions = conn.execute("SELECT COUNT(*) FROM dim_region").fetchone()[0]
        stats.dim_dates = conn.execute("SELECT COUNT(*) FROM dim_date").fetchone()[0]

        max_date = conn.execute(
            "SELECT MAX(full_date) FROM dim_date d JOIN fact_sales f ON f.date_key = d.date_key"
        ).fetchone()[0]
        total = conn.execute("SELECT COUNT(*) FROM fact_sales").fetchone()[0]
        conn.execute(
            "INSERT INTO etl_watermark (id, last_order_date, last_run_at, rows_loaded_total) "
            "VALUES (1, ?, ?, ?) ON CONFLICT(id) DO UPDATE SET "
            "last_order_date = excluded.last_order_date, "
            "last_run_at = excluded.last_run_at, "
            "rows_loaded_total = excluded.rows_loaded_total",
            (max_date, datetime.now(timezone.utc).isoformat(timespec="seconds"), total),
        )
        stats.watermark = max_date
        conn.commit()
    finally:
        conn.close()
    return stats
