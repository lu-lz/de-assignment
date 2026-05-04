"""Data source abstraction.

The pipeline can ingest from either the live Supabase REST API or the
provided CSV fallback.
"""

from __future__ import annotations

import csv
import json
import logging
from datetime import datetime
from decimal import Decimal, InvalidOperation
from typing import Iterator, Optional

import requests
from tenacity import (
    retry,
    retry_if_exception_type,
    stop_after_attempt,
    wait_exponential,
    before_sleep_log,
)

from ingestion.config import ApiConfig, CSV_FALLBACK_PATH

log = logging.getLogger(__name__)


class _RetryableHttpError(Exception):
    """Raised for HTTP responses that are worth retrying (429, 5xx, timeouts)."""


class ApiSource:
    def __init__(self, config: ApiConfig):
        self._config = config
        self._session = requests.Session()
        self._session.headers.update(
            {
                "apikey": config.key,
                "Authorization": f"Bearer {config.key}",
                "Accept": "application/json",
            }
        )

    def fetch_all(self, since: Optional[datetime] = None) -> Iterator[dict]:
        offset = 0
        page_size = self._config.page_size
        while True:
            page = self._fetch_page(offset=offset, limit=page_size, since=since)
            if not page:
                return
            for record in page:
                yield record
            if len(page) < page_size:
                return
            offset += page_size

    def _fetch_page(
        self,
        offset: int,
        limit: int,
        since: Optional[datetime],
    ) -> list[dict]:
        params: dict[str, str] = {
            "limit": str(limit),
            "offset": str(offset),
            "order": "transaction_date.asc",
        }
        if since is not None:
            params["transaction_date"] = f"gte.{since.strftime('%Y-%m-%dT%H:%M:%SZ')}"
        page = self._request(params)
        for record in page:
            self._normalize_transaction_date(record)
        return page

    @retry(
        retry=retry_if_exception_type((_RetryableHttpError, requests.Timeout, requests.ConnectionError)),
        stop=stop_after_attempt(5),
        wait=wait_exponential(multiplier=1, min=1, max=30),
        before_sleep=before_sleep_log(log, logging.WARNING),
        reraise=True,
    )
    def _request(self, params: dict[str, str]) -> list[dict]:
        url = f"{self._config.base_url}/transactions"
        response = self._session.get(
            url, params=params, timeout=self._config.request_timeout_seconds
        )
        if response.status_code == 200:
            return json.loads(response.text, parse_float=Decimal)
        if response.status_code == 429 or 500 <= response.status_code < 600:
            raise _RetryableHttpError(
                f"Transient HTTP {response.status_code} from {url}: {response.text[:200]}"
            )
        response.raise_for_status()
        return []  # unreachable, raise_for_status will raise

    @staticmethod
    def _normalize_transaction_date(record: dict) -> None:
        """Supabase returns '...+00:00'; the schema regex requires '...Z'."""
        raw = record.get("transaction_date")
        if isinstance(raw, str) and raw.endswith("+00:00"):
            log.info("Normalizing transaction_date: %s", raw)
            record["transaction_date"] = raw[:-6] + "Z"


class CsvSource:
    def __init__(self, path=CSV_FALLBACK_PATH):
        self._path = path

    def fetch_all(self, since: Optional[datetime] = None) -> Iterator[dict]:
        with open(self._path, "r", newline="") as f:
            reader = csv.DictReader(f)
            for row in reader:
                if since is not None:
                    raw_date = row.get("transaction_date", "")
                    try:
                        parsed = datetime.strptime(raw_date, "%Y-%m-%dT%H:%M:%SZ")
                        if parsed < since:
                            continue
                    except ValueError:
                        pass
                yield self._cast_amount(row)

    @staticmethod
    def _cast_amount(row: dict) -> dict:
        # csv.DictReader returns strings. Parse via Decimal
        amount = row.get("amount")
        if amount:
            try:
                row["amount"] = Decimal(amount)
            except (InvalidOperation, TypeError, ValueError):
                # Leave as-is; validation will catch it.
                pass
        return row


def make_source(source: str):
    if source == "api":
        from ingestion.config import load_api_config
        return ApiSource(load_api_config())
    if source == "csv":
        return CsvSource()
    raise ValueError(f"Unknown source kind: {source!r}. Expected 'api' or 'csv'.")
