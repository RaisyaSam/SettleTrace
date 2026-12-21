-- Run in SETTLETRACE.MART after creating the read-only storage integration ST_READ.
create stage if not exists exports url='s3://REPLACE_BUCKET/exports/'
 storage_integration=ST_READ file_format=(type=parquet);
create or replace view silver_payments as
select $1:business_date::date business_date,$1:run_id::varchar run_id,
 $1:id::varchar id,$1:account_id::number account_id,$1:channel::varchar channel,
 $1:merchant_id::number merchant_id,$1:currency::varchar currency,
 $1:sen::number(38,0) sen from @exports/silver_payments.parquet;
create or replace view silver_accounts as
select $1:business_date::date business_date,$1:account_id::number account_id
from @exports/silver_accounts.parquet;
create or replace view silver_merchants as
select $1:business_date::date business_date,$1:merchant_id::number merchant_id
from @exports/silver_merchants.parquet;
create or replace view silver_merchant_sales as
select $1:business_date::date business_date,$1:id::varchar id,$1:merchant_id::number merchant_id
from @exports/silver_merchant_sales.parquet;
create or replace view silver_reference as
select $1:business_date::date business_date,$1:channel::varchar channel,
 $1:currency::varchar currency,$1:scale_digits::number scale_digits
from @exports/silver_reference.parquet;
create or replace view files as
select $1:received::timestamp_tz received from @exports/files.parquet;
create or replace view payment_revisions as
select $1:business_date::date business_date,$1:run_id::varchar run_id
from @exports/payment_revisions.parquet;
