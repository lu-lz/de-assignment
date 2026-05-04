"""Pull daily_account_summary from Databricks and write it to
outputs/daily_summary_output.csv. Run after `dbt run` to refresh the deliverable.
"""

from __future__ import annotations

import csv

from databricks import sql

from ingestion.config import DAILY_SUMMARY_OUTPUT_PATH, load_databricks_config


def main():
    cfg = load_databricks_config()
    table = f"{cfg.catalog}.marts.daily_account_summary"

    with sql.connect(
        server_hostname=cfg.host,
        http_path=cfg.http_path,
        access_token=cfg.token,
    ) as conn, conn.cursor() as cur:
        cur.execute(
            f"select * from {table} "
            f"where transaction_date between date '2024-01-01' and date '2024-03-31' "
            f"order by account_id, transaction_date"
        )
        columns = [c[0] for c in cur.description]
        rows = cur.fetchall()

    DAILY_SUMMARY_OUTPUT_PATH.parent.mkdir(parents=True, exist_ok=True)
    with DAILY_SUMMARY_OUTPUT_PATH.open("w", newline="") as f:
        writer = csv.writer(f)
        writer.writerow(columns)
        writer.writerows(rows)

    print(f"wrote {len(rows)} rows from {table} -> {DAILY_SUMMARY_OUTPUT_PATH}")


if __name__ == "__main__":
    main()
