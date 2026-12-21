-- Only published daily snapshots establish account presence or absence.
-- A change of attributes or a gap in the snapshot sequence starts a new interval.
create or replace view dim_account as
with calendar as (
    select business_date, row_number() over w as snapshot_no,
           lead(business_date) over w as next_date
    from payment_revisions
    window w as (order by business_date)
), versions as (
    select a.*, d.next_date,
           d.snapshot_no - row_number() over (
               partition by account_id, alias, city order by a.business_date
           ) as segment
    from silver_accounts a join calendar d using (business_date)
)
select min(business_date) as business_date,
       first(run_id order by business_date) as run_id,
       account_id, alias, city,
       first(next_date order by business_date desc) as valid_until
from versions
group by account_id, alias, city, segment;
