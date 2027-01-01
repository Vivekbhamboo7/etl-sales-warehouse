
"""Transform stage: clean, standardise, validate and dedupe raw rows.

Every rejected row is returned with a human-readable reason and a
standardised rejection category. The reason is written to the reject
file, while the category supports data quality summary reporting.
"""
from __future__ import annotations

from dataclasses import dataclass
from datetime import date, datetime

REQUIRED = ["order_id", "customer_id", "customer_name", "product_id",
            "product_name", "category", "region", "order_date",
            "quantity", "unit_price"]

_DATE_FORMATS = ("%Y-%m-%d", "%d/%m/%Y", "%d-%m-%Y")


@dataclass
class Reject:
    row: dict
    reason: str
    category: str


def quantity_reject(row: dict, quantity: int) -> Reject | None:
    if quantity <= 0:
        return Reject(row, f"quantity must be positive, got {quantity}",
                      category="non_positive_quantity")
    return None


def _clean_text(value: str | None) -> str:
    return " ".join((value or "").split())


def _parse_date(value: str) -> date | None:
    for fmt in _DATE_FORMATS:
        try:
            return datetime.strptime(value, fmt).date()
        except ValueError:
            continue
    return None


def transform_rows(raw_rows: list[dict]) -> tuple[list[dict], list[Reject]]:
    """Return (clean_rows, rejects). Clean rows are typed and standardised."""
    clean: list[dict] = []
    rejects: list[Reject] = []
    seen_order_ids: set[str] = set()

    for raw in raw_rows:
        row = {k: _clean_text(v) for k, v in raw.items()}

        missing = [f for f in REQUIRED if not row.get(f)]
        if missing:
            rejects.append(Reject(
                raw,
                f"missing value(s): {', '.join(missing)}",
                category="missing_values"
            ))
            continue

        if row["order_id"] in seen_order_ids:
            rejects.append(Reject(
                raw,
                f"duplicate order_id: {row['order_id']}",
                category="duplicate_order_id"
            ))
            continue

        order_date = _parse_date(row["order_date"])
        if order_date is None:
            rejects.append(Reject(
                raw,
                f"unparseable order_date: {row['order_date']!r}",
                category="unparseable_order_date"
            ))
            continue

        try:
            quantity = int(row["quantity"])
        except ValueError:
            rejects.append(Reject(
                raw,
                f"quantity is not an integer: {row['quantity']!r}",
                category="non_integer_quantity"
            ))
            continue

        reject = quantity_reject(raw, quantity)
        if reject is not None:
            rejects.append(reject)
            continue

        try:
            unit_price = float(row["unit_price"].replace(",", "").replace("₹", "").strip())
        except ValueError:
            rejects.append(Reject(
                raw,
                f"unit_price is not a number: {row['unit_price']!r}",
                category="non_numeric_unit_price"
            ))
            continue

        if unit_price <= 0:
            rejects.append(Reject(
                raw,
                f"unit_price must be positive, got {unit_price}",
                category="non_positive_unit_price"
            ))
            continue

        seen_order_ids.add(row["order_id"])
        clean.append({
            "order_id": row["order_id"],
            "customer_id": row["customer_id"],
            "customer_name": row["customer_name"].title(),
            "product_id": row["product_id"],
            "product_name": row["product_name"].title(),
            "category": row["category"].title(),
            "region": row["region"].title(),
            "order_date": order_date,
            "quantity": quantity,
            "unit_price": round(unit_price, 2),
            "revenue": round(quantity * unit_price, 2),
        })

    return clean, rejects


def write_rejects(rejects: list[Reject], path) -> None:
    """Write rejected rows to CSV with a _reject_reason column."""
    import csv
    from pathlib import Path

    path = Path(path)
    path.parent.mkdir(parents=True, exist_ok=True)
    fieldnames = REQUIRED + ["_reject_reason"]
    with path.open("w", newline="", encoding="utf-8") as fh:
        writer = csv.DictWriter(fh, fieldnames=fieldnames, extrasaction="ignore")
        writer.writeheader()
        for reject in rejects:
            out = {k: reject.row.get(k, "") for k in REQUIRED}
            out["_reject_reason"] = reject.reason
            writer.writerow(out)
