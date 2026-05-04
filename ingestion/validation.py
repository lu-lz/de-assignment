"""Per-record validation and duplicate detection.

Two validation layers:

1. JSON Schema (Draft-07) defined in ``transactions_schema.json`` — handles
   types, regex, enums, length, exclusiveMinimum.

2. Extra rules that the JSON Schema cannot fully express:
   - country_code must be a real ISO 3166-1 alpha-2 code (e.g. "UK" matches
     the regex but is not assigned).
   - transaction_date must be a real calendar date (e.g. "2024-02-30" passes
     the regex but is not a valid date).

Duplicates are detected by hashing the natural key — every field except
``transaction_id``. Duplicates are routed to the quarantine layer rather than
silently dropped, so the reviewer can see them.
"""

from __future__ import annotations

import hashlib
import json
from dataclasses import dataclass
from datetime import datetime
from decimal import Decimal
from typing import Iterable, Optional

import pycountry
from jsonschema import Draft7Validator

from ingestion.config import SCHEMA_PATH

NATURAL_KEY_FIELDS = (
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


@dataclass
class ValidationResult:
    record: dict
    errors: list[str]

    @property
    def is_valid(self) -> bool:
        return not self.errors


def _load_validator() -> Draft7Validator:
    with open(SCHEMA_PATH, "r") as f:
        schema = json.load(f, parse_float=Decimal)
    return Draft7Validator(schema)


_VALIDATOR = _load_validator()
_VALID_COUNTRY_CODES = {c.alpha_2 for c in pycountry.countries}


def validate_record(record: dict) -> ValidationResult:
    """Validate a single record against the schema plus extra business rules."""
    errors: list[str] = []

    # 1. JSON Schema validation
    for err in _VALIDATOR.iter_errors(record):
        path = ".".join(str(p) for p in err.absolute_path) or "<root>"
        errors.append(f"{path}: {err.message}")

    # 2. Real ISO 3166-1 alpha-2 code
    country = record.get("country_code")
    if isinstance(country, str) and country and country not in _VALID_COUNTRY_CODES:
        errors.append(
            f"country_code: {country!r} matches the alpha-2 pattern but is not an "
            f"officially assigned ISO 3166-1 code"
        )

    # 3. Real calendar date
    raw_date = record.get("transaction_date")
    if isinstance(raw_date, str) and raw_date:
        try:
            datetime.strptime(raw_date, "%Y-%m-%dT%H:%M:%SZ")
        except ValueError:
            # Avoid duplicating the schema's pattern error if it already fired.
            if not any(e.startswith("transaction_date:") for e in errors):
                errors.append(
                    f"transaction_date: {raw_date!r} is not a valid calendar date"
                )

    return ValidationResult(record=record, errors=errors)


def natural_key_hash(record: dict) -> str:
    """SHA-256 hash of the record's natural key (all fields except transaction_id)."""
    parts = []
    for field in NATURAL_KEY_FIELDS:
        value = record.get(field)
        parts.append(str(value))
    payload = "|".join(parts)
    return hashlib.sha256(payload.encode("utf-8")).hexdigest()


@dataclass
class DedupResult:
    canonical: list[dict]
    duplicates: list[tuple[dict, str]]  # (record, kept_transaction_id)


def detect_duplicates(records: Iterable[dict]) -> DedupResult:
    """Group by natural key; keep lexicographically smallest transaction_id.

    Other rows in each group become quarantine candidates with a marker that
    points back to the surviving record.
    """
    groups: dict[str, list[dict]] = {}
    for r in records:
        h = natural_key_hash(r)
        if h not in groups:
            groups[h] = []
        groups[h].append(r)

    canonical: list[dict] = []
    duplicates: list[tuple[dict, str]] = []
    for group in groups.values():
        if len(group) == 1:
            canonical.append(group[0])
            continue
        group_sorted = sorted(group, key=lambda r: str(r.get("transaction_id", "")))
        kept = group_sorted[0]
        canonical.append(kept)
        for dup in group_sorted[1:]:
            duplicates.append((dup, str(kept.get("transaction_id", ""))))
    return DedupResult(canonical=canonical, duplicates=duplicates)
