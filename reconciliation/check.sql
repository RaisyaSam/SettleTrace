create or replace temp table matched_detail as
with s as (select id,count(*) payouts,sum(sen) paid,max(settled_at) last_paid from settlements group by id),
-- Silver enforces uniqueness by (id, leg). Read each labelled leg before checking signs.
l as (
    select id, count(*) legs, sum(signed_sen) balance,
           max(signed_sen) filter (where leg = 1) debit,
           max(signed_sen) filter (where leg = -1) credit
    from ledger group by id
),
r as (select id,count(*) refunds,sum(sen) returned,
             countif(kind='REVERSAL') reversals from refunds group by id)
select id,p.sen expected,coalesce(payouts,0) payouts,coalesce(paid,0) actual,
last_paid,p.event_at,p.status bank_status,g.status gateway_status,g.sen gateway_sen,
legs,balance,debit,credit,needs_refund,refunds,returned,m.sen merchant_sen,refund_due_sen,reversals,
-- One finding per payment. A reversal must cancel the whole payment in one entry.
case
    when not needs_refund and refunds>0 then 'unexpected refund'
    when needs_refund and refunds is null then 'missing refund'
    when refunds>1 and (reversals>0 or returned>refund_due_sen) then 'double refund'
    when reversals=1 and refund_due_sen<p.sen then 'invalid reversal'
    when returned<>refund_due_sen then 'refund amount mismatch'
end refund_issue
from payments p full join s using(id) full join gateway g using(id)
full join l using(id) full join r using(id) full join merchant_sales m using(id);

-- The authorization is independent of both the payment principal and the payouts.
create or replace temp view matched as select * exclude (credit,reversals,refund_issue) from matched_detail;

create or replace temp table issues as
select md5(id||category) exception_id,id,category,want::bigint expected_sen,
got::bigint actual_sen,(got-want)::bigint difference_sen,severity,
current_timestamp detected_at,src source_system,'OPEN' resolution_status,
concat('payouts=',payouts,', gateway=',gateway_status,', legs=',legs,
       ', debit_sen=',coalesce(debit::varchar,'missing'),
       ', credit_sen=',coalesce(credit::varchar,'missing'),
       ', needs_refund=',needs_refund,', refund_due_sen=',refund_due_sen,
       ', refunds=',coalesce(refunds,0),', reversals=',coalesce(reversals,0),
       ', returned_sen=',coalesce(returned,0),', latest=',last_paid) evidence
from matched_detail cross join lateral (values
('missing settlement','settlements','HIGH',expected,actual,payouts=0),
('duplicate settlement','settlements','HIGH',expected,actual,payouts>1),
('amount mismatch','settlements','HIGH',expected,actual,payouts=1 and actual<>expected),
('delayed settlement','settlements','MEDIUM',expected,actual,last_paid>event_at+ $sla * interval 1 hour),
('missing transaction','gateway','HIGH',expected,0,gateway_sen is null),
('gateway amount','gateway','HIGH',expected,gateway_sen,expected<>gateway_sen),
('incorrect status','gateway','HIGH',expected,gateway_sen,gateway_status<>bank_status or bank_status<>'SUCCESS'),
(refund_issue,'refunds','HIGH',refund_due_sen,coalesce(returned,0),refund_issue is not null),
('missing ledger','ledger','HIGH',expected,0,legs is null),
('unbalanced ledger','ledger','CRITICAL',0,balance,balance<>0 or legs<>2),
-- For balanced pairs, report the first bad signed leg, then check the principal once.
('invalid ledger direction','ledger','CRITICAL',
 if(coalesce(debit,0)<=0,expected,-expected),
 if(coalesce(debit,0)<=0,coalesce(debit,0),coalesce(credit,0)),
 legs=2 and balance=0 and (coalesce(debit,0)<=0 or coalesce(credit,0)>=0)),
('ledger amount mismatch','ledger','CRITICAL',expected,debit,
 legs=2 and balance=0 and debit>0 and credit<0 and debit<>expected),
('merchant mismatch','merchant_sales','HIGH',expected,coalesce(merchant_sen,0),merchant_sen is distinct from expected),
('orphan transaction','external','HIGH',0,coalesce(if(payouts>0,actual,null),gateway_sen,merchant_sen,returned,debit,0),expected is null)
) rules(category,src,severity,want,got,failed)
where failed and (expected is not null or category='orphan transaction')
