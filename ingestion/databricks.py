"""
Connects to a Databricks SQL warehouse via ``databricks-sql-connector`` and
writes valid + quarantined records to Delta tables. 
Uses ``MERGE INTO`` for idempotency: re-running ingestion against the same data is a no-op because
existing ``transaction_id`` rows are not re-inserted.
"""

from __future__ import annotations

import hashlib
import json
import logging
import uuid
from contextlib import contextmanager
from datetime import datetime
from typing import Iterator, Optional

from databricks import sql

from ingestion.config import DatabricksConfig

log = logging.getLogger(__name__)

ORIGINAL_COLUMNS = (
    "transaction_id",
    "account_id",
    "transaction_date",
    "amount",
    "currency",
    "transaction_type",
    "merchant_name",
    "merchant_category",
    "status",
    "country_code",
)

TRANSACTION_COLUMNS = ORIGINAL_COLUMNS + (
    "ingestion_timestamp",
)

QUARANTINE_COLUMNS = ORIGINAL_COLUMNS + (
    "error_reasons",
    "raw_payload",
    "ingestion_timestamp",
)

INSERT_CHUNK_SIZE = 500

class DeltaStorage:
    def __init__(self, config: DatabricksConfig):
        self._cfg = config
        self._connection = None

    @contextmanager
    def connect(self) -> Iterator["DeltaStorage"]:
        log.info("Connecting to Databricks SQL warehouse at %s", self._cfg.host)
        self._connection = sql.connect(
            server_hostname=self._cfg.host,
            http_path=self._cfg.http_path,
            access_token=self._cfg.token,
        )
        try:
            yield self
        finally:
            self._connection.close()
            self._connection = None

    def _cursor(self):
        if self._connection is None:
            raise RuntimeError("DeltaStorage.connect() context not entered.")
        return self._connection.cursor()

    def ensure_schema(self) -> None:
        """
        The schema is created if it doesn't exist; tables use ``CREATE TABLE
        IF NOT EXISTS`` so re-running the script never alters live tables.
        """
        with self._cursor() as cur:
            cur.execute(
                f"CREATE SCHEMA IF NOT EXISTS {self._cfg.catalog}.{self._cfg.schema}"
            )
            cur.execute(self._transactions_ddl())
            cur.execute(self._quarantine_ddl())
            cur.execute(self._watermark_ddl())

    def _transactions_ddl(self) -> str:
        return f"""
            CREATE TABLE IF NOT EXISTS {self._cfg.transactions_table} (
                transaction_id      STRING,
                account_id          STRING,
                transaction_date    TIMESTAMP,
                amount              DECIMAL(18, 2),
                currency            STRING,
                transaction_type    STRING,
                merchant_name       STRING,
                merchant_category   STRING,
                status              STRING,
                country_code        STRING,
                ingestion_timestamp TIMESTAMP
            ) USING DELTA
        """

    def _quarantine_ddl(self) -> str:
        # All payload fields are STRING here so we can store malformed values
        return f"""
            CREATE TABLE IF NOT EXISTS {self._cfg.quarantine_table} (
                transaction_id      STRING,
                account_id          STRING,
                transaction_date    STRING,
                amount              STRING,
                currency            STRING,
                transaction_type    STRING,
                merchant_name       STRING,
                merchant_category   STRING,
                status              STRING,
                country_code        STRING,
                error_reasons       ARRAY<STRING>,
                raw_payload         STRING,
                ingestion_timestamp TIMESTAMP
            ) USING DELTA
        """

    def _watermark_ddl(self) -> str:
        return f"""
            CREATE TABLE IF NOT EXISTS {self._cfg.watermark_table} (
                watermark_value TIMESTAMP,
                last_run_at     TIMESTAMP
            ) USING DELTA
        """

    def read_watermark(self) -> Optional[datetime]:
        """Return the persisted watermark, or None on first run (empty table).
        """
        with self._cursor() as cur:
            cur.execute(f"SELECT watermark_value FROM {self._cfg.watermark_table} LIMIT 1")
            row = cur.fetchone()
        if row is None or row[0] is None:
            return None
        value = row[0]
        return value.replace(tzinfo=None) if value.tzinfo is not None else value

    def write_watermark(
        self,
        *,
        watermark_value: datetime,
        last_run_at: datetime,
    ) -> None:
        """Single-row overwrite of the watermark table.
        DELETE-then-INSERT keeps the table at exactly one row.
        """
        with self._cursor() as cur:
            cur.execute(f"DELETE FROM {self._cfg.watermark_table}")
            cur.execute(
                f"""
                INSERT INTO {self._cfg.watermark_table}
                    (watermark_value, last_run_at)
                VALUES (?, ?)
                """,
                (watermark_value, last_run_at),
            )

    def merge_transactions(self, rows: list[dict]) -> int:
        """MERGE valid records into raw.transactions. Returns rows merged."""
        if not rows:
            return 0
        prepared = [self._prepare_transaction_row(r) for r in rows]
        return self._merge_via_staging(
            target=self._cfg.transactions_table,
            columns=TRANSACTION_COLUMNS,
            rows=prepared,
            staging_ddl=self._transactions_staging_ddl,
            join_columns=("transaction_id",),
        )

    def merge_quarantine(self, rows: list[dict]) -> int:
        """MERGE quarantined records into raw.transactions_quarantine.
        """
        if not rows:
            return 0
        prepared = [self._prepare_quarantine_row(r) for r in rows]
        return self._merge_via_staging(
            target=self._cfg.quarantine_table,
            columns=QUARANTINE_COLUMNS,
            rows=prepared,
            staging_ddl=self._quarantine_staging_ddl,
            join_columns=("transaction_id",),
        )

    def _merge_via_staging(
        self,
        target: str,
        columns: tuple[str, ...],
        rows: list[tuple],
        staging_ddl,
        join_columns: tuple[str, ...] = ("transaction_id",),
    ) -> int:
        staging = f"{self._cfg.catalog}.{self._cfg.schema}._staging_{uuid.uuid4().hex}"
        column_list = ", ".join(columns)
        row_placeholder = "(" + ", ".join(self._placeholder_for(c) for c in columns) + ")"
        on_clause = " AND ".join(f"target.{c} = staging.{c}" for c in join_columns)

        with self._cursor() as cur:
            cur.execute(staging_ddl(staging))
            try:
                for start in range(0, len(rows), INSERT_CHUNK_SIZE):
                    chunk = rows[start : start + INSERT_CHUNK_SIZE]
                    values_clause = ", ".join([row_placeholder] * len(chunk))
                    flat_params = [v for row in chunk for v in row]
                    cur.execute(
                        f"INSERT INTO {staging} ({column_list}) VALUES {values_clause}",
                        flat_params,
                    )
                cur.execute(
                    f"""
                    MERGE INTO {target} AS target
                    USING {staging} AS staging
                    ON {on_clause}
                    WHEN NOT MATCHED THEN INSERT *
                    """
                )
            finally:
                cur.execute(f"DROP TABLE IF EXISTS {staging}")
        return len(rows)

    @staticmethod
    def _transactions_staging_ddl(name: str) -> str:
        return f"""
            CREATE TABLE {name} (
                transaction_id      STRING,
                account_id          STRING,
                transaction_date    TIMESTAMP,
                amount              DECIMAL(18, 2),
                currency            STRING,
                transaction_type    STRING,
                merchant_name       STRING,
                merchant_category   STRING,
                status              STRING,
                country_code        STRING,
                ingestion_timestamp TIMESTAMP
            ) USING DELTA
        """

    @staticmethod
    def _quarantine_staging_ddl(name: str) -> str:
        return f"""
            CREATE TABLE {name} (
                transaction_id      STRING,
                account_id          STRING,
                transaction_date    STRING,
                amount              STRING,
                currency            STRING,
                transaction_type    STRING,
                merchant_name       STRING,
                merchant_category   STRING,
                status              STRING,
                country_code        STRING,
                error_reasons       ARRAY<STRING>,
                raw_payload         STRING,
                ingestion_timestamp TIMESTAMP
            ) USING DELTA
        """

    @staticmethod
    def _prepare_transaction_row(record: dict) -> tuple:
        return (
            record.get("transaction_id"),
            record.get("account_id"),
            datetime.strptime(record["transaction_date"], "%Y-%m-%dT%H:%M:%SZ"),
            record.get("amount"),
            record.get("currency"),
            record.get("transaction_type"),
            record.get("merchant_name"),
            record.get("merchant_category"),
            record.get("status"),
            record.get("country_code"),
            record["ingestion_timestamp"],
        )

    @staticmethod
    def _prepare_quarantine_row(record: dict) -> tuple:
        raw_payload = record.get("raw_payload") or ""
        amount = record.get("amount")
        return (
            # Records without a transaction_id get a stable
            # hash of their payload so re-runs MERGE-match instead of duplicating.
            record.get("transaction_id") or (
                f"__no_id__/{hashlib.sha256(raw_payload.encode('utf-8')).hexdigest()[:16]}"
            ),
            record.get("account_id"),
            record.get("transaction_date"),
            str(amount) if amount is not None else None,
            record.get("currency"),
            record.get("transaction_type"),
            record.get("merchant_name"),
            record.get("merchant_category"),
            record.get("status"),
            record.get("country_code"),
            json.dumps(list(record.get("error_reasons", []))),
            raw_payload,
            record["ingestion_timestamp"],
        )

    @staticmethod
    def _placeholder_for(column: str) -> str:
        if column == "error_reasons":
            return "from_json(?, 'ARRAY<STRING>')"
        return "?"
