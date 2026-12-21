from faker import Faker
import duckdb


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
        i>2 and i%101=0 needs_refund,
        case when i%606 in (202,404) then sen//3 end refund_due_sen,
        i%606=202 split_refund
        from range(1,{n+1}) t(i)"""
        )
        models = {
            "accounts": "select * from accounts",
            "payments": "select * exclude (split_refund) from payments",
            "merchants": "select i merchant_id,'Kedai '||i merchant_name from range(80) t(i)",
            "reference": "select distinct channel,currency,2 scale_digits from payments",
            "merchant_sales": "select id, merchant_id,sen from payments",
            "gateway": "select id,sen,status from payments",
            "ledger": "select id,leg,sen*leg signed_sen from payments cross join (values (1),(-1)) l(leg)",
            # In each group of six returns, split one partial into two distinct references.
            "refunds": """
                with due as (
                    select id, coalesce(refund_due_sen,sen) authorized,
                           if(account_id%2=0,'REFUND','REVERSAL') kind,
                           if(split_refund,refund_due_sen//2,0) second_sen
                    from payments where needs_refund
                )
                select id,'R'||id as reference_id,authorized-second_sen sen,kind from due
                union all
                select id,'R2-'||id,second_sen,kind from due where second_sen>0
            """,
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


def defer_instalment(source, destination, payment_day, *, refund_only=False):
    """Move payment 202's second reference between generated delivery snapshots."""
    first = source / "refunds.parquet"
    later = destination / "refunds.parquet"
    ref = f"R2-{payment_day}-0000202"
    with duckdb.connect() as db:
        db.read_parquet(str(first)).create("original")
        if refund_only:
            destination.mkdir(parents=True, exist_ok=True)
            db.execute("create table delivery as select * from original limit 0")
        else:
            db.read_parquet(str(later)).create("delivery")
        row = db.execute(
            "select * from original where reference_id=?", [ref]
        ).fetchone()
        if row is None:
            raise ValueError("missing second instalment in synthetic fixture")
        db.execute("insert into delivery values (?,?,?,?)", row)
        db.execute("delete from original where reference_id=?", [ref])
        db.table("original").write_parquet(str(first))
        db.table("delivery").write_parquet(str(later))
