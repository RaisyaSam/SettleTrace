create or replace temp table matched as
with s as (select id,count(*) payouts,sum(sen) paid,max(settled_at) last_paid from settlements group by id),
l as (select id,count(*) legs,sum(signed_sen) balance,max(signed_sen) debit from ledger group by id),
r as (select id,count(*) refunds,sum(sen) returned from refunds group by id)
select id,p.sen expected,coalesce(payouts,0) payouts,coalesce(paid,0) actual,
last_paid,p.event_at,p.status bank_status,g.status gateway_status,g.sen gateway_sen,
legs,balance,debit,needs_refund,refunds,returned,m.sen merchant_sen
from payments p full join s using(id) full join gateway g using(id)
full join l using(id) full join r using(id) full join merchant_sales m using(id);

create or replace temp table issues as
select md5(id||category) exception_id,id,category,want::bigint expected_sen,
got::bigint actual_sen,(got-want)::bigint difference_sen,severity,
current_timestamp detected_at,src source_system,'OPEN' resolution_status,
concat('payouts=',payouts,', gateway=',gateway_status,', legs=',legs,', refunds=',refunds,', latest=',last_paid) evidence
from matched cross join lateral (values
('missing settlement','settlements','HIGH',expected,actual,payouts=0),
('duplicate settlement','settlements','HIGH',expected,actual,payouts>1),
('amount mismatch','settlements','HIGH',expected,actual,payouts=1 and actual<>expected),
('delayed settlement','settlements','MEDIUM',expected,actual,last_paid>event_at+ $sla * interval 1 hour),
('missing transaction','gateway','HIGH',expected,0,gateway_sen is null),
('gateway amount','gateway','HIGH',expected,gateway_sen,expected<>gateway_sen),
('incorrect status','gateway','HIGH',expected,gateway_sen,gateway_status<>bank_status or bank_status<>'SUCCESS'),
('missing refund','refunds','HIGH',expected,0,needs_refund and refunds is null),
('double refund','refunds','HIGH',expected,returned,refunds>1),
('missing ledger','ledger','HIGH',expected,0,legs is null),
('unbalanced ledger','ledger','CRITICAL',0,balance,balance<>0 or legs<>2),
('merchant mismatch','merchant_sales','HIGH',expected,coalesce(merchant_sen,0),merchant_sen is distinct from expected),
('orphan transaction','external','HIGH',0,coalesce(if(payouts>0,actual,null),gateway_sen,merchant_sen,returned,debit,0),expected is null)
) rules(category,src,severity,want,got,failed)
where failed and (expected is not null or category='orphan transaction')
