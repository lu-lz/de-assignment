{{ config(materialized='table') }}

{#
    One row per (account_id, transaction_date). Only `completed` transactions
    are aggregated, per assignment Section 4 / Task 2.

    Caveat: amounts span multiple currencies (USD/EUR/GBP/CHF/JPY/AUD/CAD)
    and are summed without FX conversion — the spec explicitly asks for
    `total_debit_amount`, `total_credit_amount`, and a `currencies` field
    listing the day's distinct currencies, so the consumer is expected to
    interpret the totals alongside that list. A production version would
    either pivot per-currency or join to an FX-rate table.
#}

with completed as (
    select
        account_id,
        cast(transaction_date as date) as transaction_date,
        amount,
        currency,
        transaction_type,
        merchant_name,
        merchant_category
    from {{ ref('stg_transactions') }}
    where status = 'completed'
),

per_category as (
    select
        account_id,
        transaction_date,
        merchant_category,
        sum(amount) as category_amount
    from completed
    group by 1, 2, 3
),

top_category_per_day as (
    select
        account_id,
        transaction_date,
        merchant_category as top_category
    from per_category
    qualify row_number() over (
        partition by account_id, transaction_date 
        order by category_amount desc, merchant_category
    ) = 1
),

daily as (
    select
        account_id,
        transaction_date,
        coalesce(sum(case when transaction_type = 'debit'  then amount end), 0) as total_debit_amount,
        coalesce(sum(case when transaction_type = 'credit' then amount end), 0) as total_credit_amount,
        count(*)                          as transaction_count,
        count(distinct merchant_name)     as distinct_merchants,
        concat_ws(',', sort_array(collect_set(currency))) as currencies
    from completed
    group by 1, 2
)

select
    d.account_id,
    d.transaction_date,
    d.total_debit_amount,
    d.total_credit_amount,
    d.total_credit_amount - d.total_debit_amount as net_amount,
    d.transaction_count,
    d.distinct_merchants,
    tc.top_category,
    d.currencies,
    current_timestamp() as updated_at
from daily d
left join top_category_per_day tc
  on  d.account_id       = tc.account_id
  and d.transaction_date = tc.transaction_date
