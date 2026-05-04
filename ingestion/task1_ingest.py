"""Task 1 entry point: raw ingestion with data-quality handling.

Pipeline:
1. Fetch all transactions from the chosen source (API or CSV fallback).
2. Validate each record against the JSON Schema + extra business rules.
3. Detect duplicates by natural key; route losers to quarantine.
4. MERGE valid rows into raw.transactions, quarantined rows into
   raw.transactions_quarantine. The MERGE makes re-runs idempotent.
5. Print a summary and export a quarantine sample for the reviewer.

Run:
    python -m ingestion.task1_ingest                # API source (default)
    python -m ingestion.task1_ingest --source csv   # offline fallback
    python -m ingestion.task1_ingest --dry-run      # validate only, skip writes
"""

from __future__ import annotations

import argparse
import csv
import json
import logging
from datetime import datetime, timezone

from ingestion.config import (
    QUARANTINE_SAMPLE_PATH,
    load_databricks_config,
)
from ingestion.source import make_source
from ingestion.databricks import DeltaStorage, ORIGINAL_COLUMNS
from ingestion.validation import detect_duplicates, validate_record

log = logging.getLogger("task1_ingest")


def _parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Task 1: raw ingestion with DQ handling")
    parser.add_argument(
        "--source",
        choices=("api", "csv"),
        default="api",
        help="Where to read transactions from (default: api)",
    )
    parser.add_argument(
        "--dry-run",
        action="store_true",
        help="Run validation + dedup but do not write to Databricks",
    )
    return parser.parse_args()


def _setup_logging() -> None:
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s %(levelname)s %(name)s: %(message)s",
        datefmt="%Y-%m-%dT%H:%M:%S",
    )


def main() -> None:
    args = _parse_args()
    _setup_logging()

    ingestion_timestamp = datetime.now(timezone.utc).replace(tzinfo=None)
    log.info(
        "Starting batch (source=%s, ingestion_timestamp=%s)",
        args.source,
        ingestion_timestamp.isoformat(),
    )

    source = make_source(args.source)

    valid_candidates: list[dict] = []
    quarantine: list[dict] = []
    fetched = 0

    for record in source.fetch_all():
        fetched += 1
        result = validate_record(record)
        if result.is_valid:
            valid_candidates.append(
                _attach_metadata(record=result.record, ts=ingestion_timestamp)
            )
        else:
            quarantine.append(
                _quarantine_payload(
                    record=result.record,
                    error_reasons=result.errors,
                    ts=ingestion_timestamp,
                )
            )

    dedup = detect_duplicates(valid_candidates)
    valid = dedup.canonical
    for dup_record, kept_id in dedup.duplicates:
        quarantine.append(
            _quarantine_payload(
                record=dup_record,
                error_reasons=[f"duplicate of {kept_id}"],
                ts=ingestion_timestamp,
            )
        )

    invalid_count = len(quarantine) - len(dedup.duplicates)
    duplicate_count = len(dedup.duplicates)

    log.info(
        "fetched=%d  valid=%d  quarantined=%d (invalid=%d, duplicates=%d)",
        fetched,
        len(valid),
        len(quarantine),
        invalid_count,
        duplicate_count,
    )

    _export_quarantine_sample(quarantine)

    if args.dry_run:
        log.info("Dry run requested — skipping Databricks writes.")
        return

    databricks_client = DeltaStorage(load_databricks_config())
    with databricks_client.connect():
        databricks_client.ensure_schema()
        merged_valid = databricks_client.merge_transactions(valid)
        merged_quarantine = databricks_client.merge_quarantine(quarantine)

    log.info(
        "Wrote %d valid rows and %d quarantine rows to Databricks.",
        merged_valid,
        merged_quarantine,
    )

def _attach_metadata(record: dict, ts: datetime) -> dict:
    enriched = dict(record)
    enriched["ingestion_timestamp"] = ts
    return enriched

def _quarantine_payload(
    record: dict,
    error_reasons: list[str],
    ts: datetime,
) -> dict:
    raw_payload = json.dumps(record, default=str, sort_keys=True)
    enriched = dict(record)
    enriched["error_reasons"] = error_reasons
    enriched["raw_payload"] = raw_payload
    enriched["ingestion_timestamp"] = ts
    return enriched

def _export_quarantine_sample(rows: list[dict]) -> None:
    QUARANTINE_SAMPLE_PATH.parent.mkdir(parents=True, exist_ok=True)
    fieldnames = ORIGINAL_COLUMNS + ("error_reasons",)
    with open(QUARANTINE_SAMPLE_PATH, "w", newline="") as f:
        writer = csv.DictWriter(f, fieldnames=fieldnames)
        writer.writeheader()
        for row in rows:
            write_row = {}
            for field in fieldnames:
                if field == "error_reasons":
                    write_row[field] = "; ".join(row.get("error_reasons", []))
                else:
                    write_row[field] = row.get(field)
            writer.writerow(write_row)

    log.info("Wrote quarantine sample (%d rows) to %s", len(rows), QUARANTINE_SAMPLE_PATH)


if __name__ == "__main__":
    main()
