
"""Pipeline runner: extract -> transform -> load, with stage counts."""
from __future__ import annotations

import logging
from collections import Counter
from dataclasses import dataclass, field
from pathlib import Path

from .extract import extract_csv
from .load import LoadStats, load_warehouse
from .transform import transform_rows, write_rejects

log = logging.getLogger("etl_pipeline")


@dataclass
class PipelineResult:
    raw_rows: int
    clean_rows: int
    rejected_rows: int
    load: LoadStats
    rejection_counts: dict[str, int] = field(default_factory=dict)


def run_pipeline(raw_path, db_path, reject_path) -> PipelineResult:
    log.info("EXTRACT  reading %s", raw_path)
    raw = extract_csv(raw_path)
    log.info("EXTRACT  %d raw rows", len(raw))

    clean, rejects = transform_rows(raw)
    log.info("TRANSFORM %d clean, %d rejected", len(clean), len(rejects))

    # Fail before loading if the reject file cannot be written.
    write_rejects(rejects, reject_path)
    log.info("TRANSFORM rejects written to %s", reject_path)

    stats = load_warehouse(db_path, clean)
    log.info("LOAD     %d facts inserted, %d already present (skipped), watermark=%s",
             stats.fact_inserted, stats.fact_skipped_existing, stats.watermark)
    if stats.rejects:
        rejects.extend(stats.rejects)
        write_rejects(rejects, reject_path)
        log.info("LOAD     %d additional rejects written to %s", len(stats.rejects), reject_path)

    # Aggregate rejected records by rejection category.
    rejection_counts = dict(Counter(
        reject.category for reject in rejects
    ))

    return PipelineResult(
        len(raw),
        len(clean) - len(stats.rejects),
        len(rejects),
        stats,
        rejection_counts=rejection_counts
    )
