"""Task 3: incremental ingestion with watermark logic.

Pipeline:
1. Read the last persisted watermark (max successfully-ingested
   transaction_date).
2. Compute `since = watermark - lookback`. Pass it to the source so the
   API only returns records on or after that timestamp. 
3. Validate + dedup (intra-batch) — same logic as Task 1.
4. MERGE into raw.transactions (and quarantine). Re-fetched rows in the
   lookback window are no-ops because MERGE keys on transaction_id.
5. Update the watermark table with the new watermark value.
7. Dump the watermark row to outputs/watermark_latest.json.

Run:
    python -m ingestion.task3_incremental
    python -m ingestion.task3_incremental --lookback-hours 6
    python -m ingestion.task3_incremental --output outputs/watermark_run1.json
    python -m ingestion.task3_incremental --source csv --dry-run
"""

from __future__ import annotations

import argparse
import json
import logging
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Optional

from ingestion.config import (
    WATERMARK_OUTPUT_PATH,
    load_databricks_config,
)
from ingestion.databricks import DeltaStorage
from ingestion.source import make_source
from ingestion.task1_ingest import _attach_metadata, _quarantine_payload
from ingestion.validation import detect_duplicates, validate_record

DEFAULT_LOOKBACK_HOURS = 24.0

log = logging.getLogger("task3_incremental")


def _parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Task 3: incremental ingestion with watermark + lookback"
    )
    parser.add_argument(
        "--source",
        choices=("api", "csv"),
        default="api",
        help="Where to read transactions from (default: api)",
    )
    parser.add_argument(
        "--lookback-hours",
        type=float,
        default=DEFAULT_LOOKBACK_HOURS,
        help=(
            "Hours to subtract from the persisted watermark when querying the "
            "source. Catches late-arriving rows whose transaction_date is "
            "slightly behind the watermark. Default: 24h."
        ),
    )
    parser.add_argument(
        "--output",
        type=Path,
        default=WATERMARK_OUTPUT_PATH,
        help=(
            "Where to write the watermark JSON deliverable. For Task 3's "
            "two-run demo, point this at outputs/watermark_run1.json then "
            "outputs/watermark_run2.json."
        ),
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


def _max_transaction_date(records: list[dict]) -> Optional[datetime]:
    """Max transaction_date across already-validated records."""
    if not records:
        return None
    parsed = (
        datetime.strptime(r["transaction_date"], "%Y-%m-%dT%H:%M:%SZ")
        for r in records
    )
    return max(parsed)


def _dump_watermark_json(
    *,
    path: Path,
    previous_watermark: Optional[datetime],
    new_watermark: Optional[datetime],
    since: Optional[datetime],
    lookback_hours: float,
    last_run_at: datetime,
) -> None:
    payload = {
        "previous_watermark_value": previous_watermark.isoformat() if previous_watermark else None,
        "watermark_value": new_watermark.isoformat() if new_watermark else None,
        "since": since.isoformat() if since else None,
        "lookback_hours": lookback_hours,
        "last_run_at": last_run_at.isoformat(),
    }
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("w") as f:
        json.dump(payload, f, indent=2)
    log.info("Wrote watermark JSON to %s", path)


def main() -> None:
    args = _parse_args()
    _setup_logging()

    cfg = load_databricks_config()
    storage = DeltaStorage(cfg)
    last_run_at = datetime.now(timezone.utc).replace(tzinfo=None)

    with storage.connect():
        storage.ensure_schema()

        previous_watermark = storage.read_watermark()

        if previous_watermark is None:
            log.info("First run: no prior watermark — ingesting all available records.")
            since: Optional[datetime] = None
        else:
            lookback = timedelta(hours=args.lookback_hours)
            since = previous_watermark - lookback
            log.info(
                "Prior watermark=%s, lookback=%.1fh, fetching since=%s",
                previous_watermark.isoformat(),
                args.lookback_hours,
                since.isoformat(),
            )

        source = make_source(args.source)

        valid_candidates: list[dict] = []
        quarantine: list[dict] = []
        fetched = 0
        for record in source.fetch_all(since=since):
            fetched += 1
            result = validate_record(record)
            if result.is_valid:
                valid_candidates.append(
                    _attach_metadata(record=result.record, ts=last_run_at)
                )
            else:
                quarantine.append(
                    _quarantine_payload(
                        record=result.record,
                        error_reasons=result.errors,
                        ts=last_run_at,
                    )
                )

        dedup = detect_duplicates(valid_candidates)
        valid = dedup.canonical
        for dup_record, kept_id in dedup.duplicates:
            quarantine.append(
                _quarantine_payload(
                    record=dup_record,
                    error_reasons=[f"duplicate of {kept_id}"],
                    ts=last_run_at,
                )
            )

        log.info(
            "fetched=%d  valid=%d  quarantined=%d",
            fetched,
            len(valid),
            len(quarantine),
        )

        if args.dry_run:
            log.info("Dry run requested — skipping Databricks writes and watermark update.")
            return

        storage.merge_transactions(valid)
        storage.merge_quarantine(quarantine)

        # Advance the watermark only if this batch had a higher transaction_date
        # than what we already had. Empty/late-only batches leave it unchanged.
        batch_max = _max_transaction_date(valid)
        if batch_max is None:
            new_watermark = previous_watermark
        elif previous_watermark is None or batch_max > previous_watermark:
            new_watermark = batch_max
        else:
            new_watermark = previous_watermark

        if new_watermark is not None:
            storage.write_watermark(
                watermark_value=new_watermark,
                last_run_at=last_run_at,
            )

        log.info(
            "Watermark: %s -> %s",
            previous_watermark.isoformat() if previous_watermark else "<none>",
            new_watermark.isoformat() if new_watermark else "<unchanged>",
        )

    _dump_watermark_json(
        path=args.output,
        previous_watermark=previous_watermark,
        new_watermark=new_watermark,
        since=since,
        lookback_hours=args.lookback_hours,
        last_run_at=last_run_at,
    )


if __name__ == "__main__":
    main()
