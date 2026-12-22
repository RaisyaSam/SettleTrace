-- Missing keys imply closure only at a full snapshot or an explicit delete.
create or replace view dim_account as
with events as (
    select business_date,run_id,account_id,alias,city from silver_accounts
    union all
    select distinct c.business_date,null,c.record_key::bigint,null,null
    from transaction_changes c
    where c.source='accounts' and c.operation='DELETE' and c.outcome='APPLIED'
      and not exists (select 1 from silver_accounts a where a.business_date=c.business_date
                      and a.account_id=c.record_key::bigint)
), intervals as (
    select e.*,least(lead(e.business_date) over (
        partition by e.account_id order by e.business_date
    ), s.business_date) as until_date
    from events e asof left join snapshot_controls s on e.business_date<s.business_date
), segments as (
    select *,sum(boundary) over (partition by account_id order by business_date) segment
    from (
        select *,case when lag(until_date) over w=business_date
                       and lag(city) over w=city and lag(alias) over w=alias
                      then 0 else 1 end boundary
        from intervals where city is not null
        window w as (partition by account_id order by business_date)
    ) marked
)
select min(business_date) as business_date,
       first(run_id order by business_date) as run_id,account_id,alias,city,
       first(until_date order by business_date desc) as valid_until
from segments group by account_id,alias,city,segment;
