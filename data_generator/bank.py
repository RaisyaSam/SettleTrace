from faker import Faker
import duckdb
from pathlib import Path


def generate(folder, day, n=100000, mystery=False):
    folder.mkdir(parents=True, exist_ok=True)
    f = Faker("en_US")
    f.seed_instance(42)
    with duckdb.connect() as c:
        c.execute("create table accounts(account_id bigint,alias varchar,city varchar)")
        c.executemany(
            "insert into accounts values (?,?,?)",
            [
                (
                    i,
                    "SIM-" + f.bothify("??####"),
                    f.random_element(["Ipoh", "Johor Bahru", "Kuala Lumpur", "Penang"]),
                )
                for i in range(500)
            ],
        )
        c.execute(
            f"""create table payments as select '{day}-'||lpad(i::varchar,7,'0') id,
        i%500 account_id,i%80 merchant_id,
        ['DuitNow','FPX','Card','QR'][1+i%4] channel,
        case when i<=2 then 12500 when i*7919%90000=12400 then 12501 else 100+i*7919%90000 end sen,
        'MYR' currency,'SUCCESS' status,date '{day}' + (i%86400)*interval 1 second event_at,
        i>2 and i%101=0 needs_refund from range(1,{n+1}) t(i)"""
        )
        models = {
            "accounts": "select * from accounts",
            "payments": "select * from payments",
            "merchants": "select i merchant_id,'Kedai '||i merchant_name from range(80) t(i)",
            "reference": "select distinct channel,currency,2 scale_digits from payments",
            "merchant_sales": "select id, merchant_id,sen from payments",
            "gateway": "select id,sen,status from payments",
            "ledger": "select id,leg,sen*leg signed_sen from payments cross join (values (1),(-1)) l(leg)",
            "refunds": "select id,'R'||id as reference_id,sen,if(account_id%2=0,'REFUND','REVERSAL') kind from payments where needs_refund",
            "settlements": "select id,'S'||id as reference_id,sen,event_at+interval 1 day settled_at from payments",
        }
        for name, q in models.items():
            c.sql(q).write_parquet(str(folder / (name + ".parquet")))
        if mystery:
            c.sql(models["settlements"]).write_parquet(
                str(folder / "corrected.parquet")
            )
            c.sql(
                f"""select * from ({models['settlements']}) where id!='{day}-0000001'
            union all select id,'EXTRA-'||id,sen,settled_at from ({models['settlements']}) where id='{day}-0000002'"""
            ).write_parquet(str(folder / "settlements.parquet"))
