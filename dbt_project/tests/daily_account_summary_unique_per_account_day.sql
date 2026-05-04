{#
    Composite uniqueness: (account_id, transaction_date) is the natural key
    of daily_account_summary. dbt's built-in `unique` test only handles
    single columns, so this singular test asserts the combination.
#}

select
    account_id,
    transaction_date,
    count(*) as row_count
from {{ ref('daily_account_summary') }}
group by 1, 2
having count(*) > 1
