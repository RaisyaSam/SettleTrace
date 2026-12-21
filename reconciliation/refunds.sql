-- Keep every delivery in Silver. Count identical references once, using the
-- earliest delivery for lineage, independent of the order batches arrived.
create temp table allocations as
with receipts as (
    select * from deliveries
    qualify row_number() over(partition by reference_id order by business_date,is_supplement)=1
)
select coalesce(p.business_date,r.business_date) business_date,
       r.business_date delivery_date,r.run_id delivery_run_id,
       r.id,r.reference_id,r.sen,r.kind
from receipts r left join silver_payments p
  on p.id=r.id and p.business_date<=r.business_date;

-- Compare both directions: removing a delivery or moving an orphan must also
-- invalidate its old report. Replays change run IDs but not the business rows.
create temp table changed_dates as
with active as (
    select batch from audit where state in ('OK','REVIEW')
    qualify row_number() over(partition by day order by started desc)=1
), previous as (
    select business_date,delivery_date,id,reference_id,sen,kind
    from report_refunds where run_id in (select batch from active)
), upcoming as (
    select business_date,delivery_date,id,reference_id,sen,kind from allocations
)
select distinct business_date from (
    (select * from previous except select * from upcoming)
    union all
    (select * from upcoming except select * from previous)
);
