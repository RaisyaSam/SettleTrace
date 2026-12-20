{{ config(materialized='incremental',unique_key='business_date',incremental_strategy='delete+insert') }}
select business_date,run_id,channel,count(*) as orders,sum(sen) as gross_sen
from {{ source('bank','silver_payments') }} p
{% if is_incremental() %}
where not exists (select 1 from {{ this }} d where d.run_id=p.run_id)
{% endif %}
group by business_date,run_id,channel
