-- Only changed references (including those whose payment appeared or disappeared)
-- compete for ownership. Ignore a different batch ID on an identical replay.
create temp table next_allocations as
with receipts as (
    select * from deliveries semi join changed_refs using(reference_id)
    qualify row_number() over(partition by reference_id order by business_date,is_supplement)=1
)
select coalesce(p.business_date,r.business_date) business_date,
       r.business_date delivery_date,r.run_id delivery_run_id,
       r.id,r.reference_id,r.sen,r.kind
from receipts r left join silver_payments p
  on p.id=r.id and p.business_date<=r.business_date;

-- Compare both sides so moving a reference also removes the old orphan or owner.
create temp table allocation_diff as
with previous as (
    select * exclude(delivery_run_id) from active_refunds semi join changed_refs using(reference_id)
), upcoming as (
    select * exclude(delivery_run_id) from next_allocations
)
(select * from previous except select * from upcoming)
union all
(select * from upcoming except select * from previous);

insert into dirty select business_date,id from allocation_diff;
delete from active_refunds where reference_id in (select reference_id from allocation_diff);
insert into active_refunds
select * from next_allocations semi join allocation_diff using(reference_id);
