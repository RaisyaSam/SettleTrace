-- The same ID on another snapshot date must not mask a missing parent.
select 'payments' as feed, p.business_date, p.id
from {{ source('bank','silver_payments') }} p
left join {{ source('bank','silver_accounts') }} a
  on a.business_date=p.business_date and a.account_id=p.account_id
left join {{ source('bank','silver_merchants') }} m
  on m.business_date=p.business_date and m.merchant_id=p.merchant_id
left join {{ source('bank','silver_reference') }} r
  on r.business_date=p.business_date and r.channel=p.channel and r.currency=p.currency
where a.account_id is null or m.merchant_id is null or r.scale_digits is distinct from 2
union all
select 'merchant_sales', s.business_date, s.id
from {{ source('bank','silver_merchant_sales') }} s
left join {{ source('bank','silver_merchants') }} m
  on m.business_date=s.business_date and m.merchant_id=s.merchant_id
where m.merchant_id is null
