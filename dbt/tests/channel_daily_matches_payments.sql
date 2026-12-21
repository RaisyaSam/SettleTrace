-- Check for missing, duplicated or stale channel groups after a mixed-batch update.
with expected as (
    select business_date, channel, count(*) as orders, sum(sen) as gross_sen
    from {{ source('bank','silver_payments') }}
    group by business_date, channel
), actual as (
    select business_date, channel, count(*) as copies,
           sum(orders) as orders, sum(gross_sen) as gross_sen
    from {{ ref('channel_daily') }}
    group by business_date, channel
)
select business_date, channel
from expected e full outer join actual a using (business_date, channel)
where a.copies is distinct from 1
   or e.orders is distinct from a.orders
   or e.gross_sen is distinct from a.gross_sen
