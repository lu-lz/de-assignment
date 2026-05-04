{{ config(materialized='view') }}

select
    transaction_id,
    account_id,
    transaction_date,
    amount,
    currency,
    transaction_type,
    merchant_name,
    merchant_category,
    status,
    country_code,
    ingestion_timestamp
from {{ source('raw', 'transactions') }}
