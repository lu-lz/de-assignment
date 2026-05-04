# Runtime configuration loaded from environment variables.

from __future__ import annotations

import os
from dataclasses import dataclass
from pathlib import Path
from dotenv import load_dotenv

REPO_ROOT = Path(__file__).resolve().parent.parent
load_dotenv(REPO_ROOT / ".env")


def _required(name: str) -> str:
    value = os.environ.get(name)
    if not value:
        raise RuntimeError(
            f"Missing required environment variable: {name}. "
            f"Copy .env.example to .env and fill in the values."
        )
    return value


@dataclass(frozen=True)
class DatabricksConfig:
    host: str
    http_path: str
    token: str
    catalog: str
    schema: str

    @property
    def transactions_table(self) -> str:
        return f"{self.catalog}.{self.schema}.transactions"

    @property
    def quarantine_table(self) -> str:
        return f"{self.catalog}.{self.schema}.transactions_quarantine"

    @property
    def watermark_table(self) -> str:
        return f"{self.catalog}.{self.schema}.ingestion_watermark"


@dataclass(frozen=True)
class ApiConfig:
    base_url: str
    key: str
    page_size: int = 1000
    request_timeout_seconds: int = 30
    max_retries: int = 5


def load_databricks_config() -> DatabricksConfig:
    return DatabricksConfig(
        host=_required("DBX_HOST"),
        http_path=_required("DBX_HTTP_PATH"),
        token=_required("DBX_TOKEN"),
        catalog=os.environ.get("DBX_CATALOG", "workspace"),
        schema=os.environ.get("DBX_SCHEMA", "raw"),
    )


def load_api_config() -> ApiConfig:
    return ApiConfig(
        base_url=_required("SUPABASE_BASE_URL"),
        key=_required("SUPABASE_KEY"),
    )


CSV_FALLBACK_PATH = REPO_ROOT / "transactions.csv"
SCHEMA_PATH = REPO_ROOT / "transactions_schema.json"
QUARANTINE_SAMPLE_PATH = REPO_ROOT / "outputs" / "quarantine_sample.csv"
WATERMARK_OUTPUT_PATH = REPO_ROOT / "outputs" / "watermark_latest.json"
DAILY_SUMMARY_OUTPUT_PATH = REPO_ROOT / "outputs" / "daily_summary_output.csv"
