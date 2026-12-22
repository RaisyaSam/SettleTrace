{# A final payment deletion emits no replacement group for delete+insert. #}
{{ config(materialized='incremental', unique_key='business_date',
          incremental_strategy='delete+insert',
          post_hook="delete from {{ this }} where run_id not in (select run_id from {{ source('bank','payment_revisions') }})") }}
-- A single payment revision can contain rows from many source batches.
select p.business_date,r.run_id,p.channel,count(*) as orders,sum(p.sen) as gross_sen
from {{ source('bank','silver_payments') }} p
join {{ source('bank','payment_revisions') }} r on r.business_date=p.business_date
{% if is_incremental() %}
where not exists (select 1 from {{ this }} d where d.business_date=r.business_date and d.run_id=r.run_id)
{% endif %}
group by p.business_date,r.run_id,p.channel
