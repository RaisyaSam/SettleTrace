import streamlit as st
import pipeline as p
import duckdb
from decimal import Decimal

st.set_page_config(page_title="SettleTrace · Operations", layout="wide")
st.markdown(
    """<style>
header{visibility:hidden} .block-container{padding:2.6rem 3rem}
[data-testid=stSidebar]{border-right:1px solid #25374b}
[data-testid=stMetric]{background:#102034;border:1px solid #23384c;border-radius:14px;padding:16px}
[data-testid=stMetricValue]{font-size:1.55rem;font-weight:600}
h1{letter-spacing:-1.5px}h3{font-size:1.1rem}
.tag{color:#46dbbb;letter-spacing:2px;font-size:12px;font-weight:bold}
</style>""",
    unsafe_allow_html=True,
)


def q(query, *args):
    with duckdb.connect(str(p.ROOT / "bank.db"), read_only=True) as c:
        return c.execute(query, args).df()


def money(x):
    return f"RM{Decimal(int(x))/100:,.2f}"


def cards(**items):
    for col, (k, v) in zip(st.columns(len(items)), items.items()):
        col.metric(k.replace("_", " "), v)


def table(df):
    st.dataframe(df, hide_index=True, width="stretch")


def tag(t):
    st.markdown(f'<div class="tag">{t}</div>', unsafe_allow_html=True)


pages = [
    "Executive Overview",
    "Pipeline Health",
    "Financial Reconciliation",
    "Data Quality",
    "Exception Investigation",
    "Data Lineage",
    "Incident Simulator",
    "Recovery History",
]
if not (p.ROOT / "bank.db").exists():
    st.info("Submit a transaction or refund change, or run make demo.")
    st.stop()
tables = q("show tables").name.tolist()
dates = []
if "audit" in tables:
    dates.append("select day::varchar d from audit")
if "producer_status" in tables:
    dates.append("select day::varchar d from producer_status")
if not dates:
    st.stop()
days = q("select distinct d from (" + " union all ".join(dates) + ") order by 1 desc").d
if days.empty:
    st.stop()
with st.sidebar:
    st.markdown("## :green[◈] SettleTrace")
    st.caption("FINANCIAL OPERATIONS")
    page = st.radio("Navigation", pages, label_visibility="collapsed")
    st.divider()
    day = str(
        st.selectbox(
            "Business date",
            days,
        )
    )
    st.caption("Synthetic bank  /  MYR  /  Malaysia")
i = pages.index(page)
tag("OPERATIONS   /   " + day + "   ·   MYR")
st.title(page)
if "producer_status" in tables:
    producers = q(
        """
        select source,status,incident,deliveries,required_deliveries,received_rows,last_sequence,
               close_due at time zone 'Asia/Kuala_Lumpur' as close_due_myt,
               changed_at at time zone 'Asia/Kuala_Lumpur' as changed_myt, signal
        from producer_status where day=? order by incident desc,source""",
        day,
    )
    if not producers.empty:
        count = int(producers.incident.sum())
        if count:
            st.warning(
                f"{count} open producer {'finding' if count == 1 else 'findings'}. See Pipeline Health for delivery evidence."
            )
        if i in [1, 3] or "audit" not in tables:
            st.subheader("Scheduled deliveries")
            st.caption(
                "Malaysia time · Only committed, non-replayed manifests count. A close signal can confirm zero changes."
            )
            table(producers)
        if i in [1, 7]:
            st.subheader("Producer history")
            table(
                q(
                    """select event_id,source,transition,status,changed_at,notified_at
                       from delivery_events where day=? order by event_id desc limit 100""",
                    day,
                )
            )
if "audit" not in tables:
    st.stop()
a = q("select * from audit where day=? order by started desc", day)
if a.empty:
    st.info("No ingestion attempts on this date.")
    st.stop()
if i == 6:
    scenario = st.selectbox("Fault injection", p.SCENARIOS)
    st.warning(
        "Simulation replaces the selected synthetic input with a new 100,000-payment fixture. Audit history is retained."
    )
    if st.button("Run simulation"):
        try:
            p.simulate(day, scenario)
        except Exception as e:
            st.error(str(e))
        else:
            st.rerun()
    if (p.inbox(day) / "count").exists() and st.button(
        "Recover selected date", type="primary"
    ):
        p.main("recover", day)
        st.rerun()
    table(a)
    st.stop()
if i == 1:
    cards(
        Attempts=len(a),
        Failed=(a.state == "FAILED").sum(),
        Last_duration=f"{a.duration.iloc[0]:.2f} s",
        Last_state=a.state.iloc[0],
    )
    st.bar_chart(a.set_index("started").duration, color="#36dabc")
    table(a)
    st.stop()
if i == 3 and "source_checks" in tables:
    checks = q(
        """select started,action,seq,is_replay,source,c.expected_rows,received_rows,
                  expected_sha256=received_sha256 as checksum_ok,state,error,a.batch
           from audit a left join delta_manifests using(batch)
           left join source_checks c using(batch)
           where day=? and action in ('transaction-delta','refund-delta')
           order by started desc,source limit 100""",
        day,
    )
    if not checks.empty:
        st.subheader("Incremental source checks")
        st.caption(
            "Latest 100 entries. Blank sequence means no valid manifest. File counts include waiting records. REVIEW can indicate a complete delivery with unresolved findings."
        )
        if checks.state.iloc[0] == "FAILED":
            st.error(checks.error.iloc[0])
        table(checks)
if "reports" not in tables:
    st.stop()
history = q(
    "select * from reports join audit on batch=run_id where day=? order by started desc",
    day,
)
if history.empty:
    st.warning("No committed report for this date.")
    st.stop()
r = history.iloc[0]
source_batch = r.batch
if r.action == "refund_refresh":
    link = q("select * from refund_refreshes where run_id=?", r.batch).iloc[0]
    source_batch = link.source_batch
    st.caption(f"Refunds updated automatically by delivery batch {link.trigger_batch}.")
successful = a[a.state.isin(["OK", "REVIEW"])]
daily = successful[
    ~successful.action.isin(
        ["refunds", "refund-delta", "refund_refresh", "transaction-delta"]
    )
]
deliveries = successful[successful.action.isin(["refunds", "refund-delta"])]
deltas = successful[successful.action == "refund-delta"]
transactions = successful[successful.action == "transaction-delta"]
expected_rows = daily.expected_rows.iloc[0] if len(daily) else 0
if len(daily):
    source_batch = daily.batch.iloc[0]
refund_batch = deliveries.batch.iloc[0] if len(deliveries) else source_batch
if "refund_refreshes" in tables:
    updates = q(
        """select day::varchar as payment_date, state, problems
           from refund_refreshes join audit on batch=run_id
           join reports using(run_id) where trigger_batch=?""",
        r.batch,
    )
    if not updates.empty:
        st.subheader("Related reports updated")
        table(updates)
if a.batch.iloc[0] != r.batch:
    st.warning("Latest attempt failed or is running. Showing last committed report.")
issue_table = "report_exceptions" if "report_exceptions" in tables else "exceptions"
refund_table = (
    "report_refund_history" if "report_refund_history" in tables else "report_refunds"
)
issues = q(f"select * from {issue_table} where run_id=? order by id", r.batch)
if i == 2 and "reconciliation_runs" in tables:
    runs = q(
        """
        select business_date, checked, upserts, removed
        from reconciliation_runs where run_id=? or run_id in
            (select run_id from refund_refreshes where trigger_batch=?)
        order by business_date
    """,
        r.batch,
        r.batch,
    )
    st.subheader("Reconciliation work")
    table(runs)
    st.caption(
        "Checked counts distinct transaction IDs evaluated for each report. Replays with no changes check zero IDs."
    )
if i in [2, 7] and not transactions.empty:
    st.subheader("Incremental transaction history")
    table(
        q(
            """select a.started,c.source,c.record_key,c.version,c.operation,
                    c.outcome,c.run_id
               from transaction_changes c join audit a on a.batch=c.run_id
               where c.business_date=? order by a.started desc,c.source,c.record_key""",
            day,
        )
    )
if i in [0, 2, 7] and not deltas.empty:
    st.subheader("Incremental refund history")
    table(
        q(
            """select a.started,c.reference_id,c.id,c.feed,c.version,c.operation,
                  c.sen,c.outcome,c.run_id
           from refund_changes c join audit a on a.batch=c.run_id
           where c.business_date=? order by a.started desc,c.reference_id""",
            day,
        )
    )
if i in [0, 2, 3, 7] and "pending_records" in tables:
    waiting = q(
        "select source,id,reason,run_id from pending_records where business_date=? order by source,id",
        day,
    )
    if not waiting.empty:
        st.warning(
            f"{len(waiting)} records awaiting same-day reference data. Excluded from published totals."
        )
        table(waiting)
    if i == 7:
        releases = q(
            "select source,id,original_batch,run_id from deferred_releases where business_date=?",
            day,
        )
        if not releases.empty:
            st.subheader("Released records")
            table(releases)
if i in [0, 2] and not deliveries.empty:
    incoming = q(
        """select d.id,d.reference_id,d.kind,d.sen,p.business_date as payment_date
           from silver_refund_only d left join silver_payments p
             on p.id=d.id and p.business_date<=d.business_date
           where d.business_date=? order by d.id,d.reference_id""",
        day,
    )
    st.subheader("Standalone refund delivery")
    cards(
        Accepted_references=len(incoming),
        Delivered=money(sum(map(int, incoming.sen))),
        Unlinked_references=int(incoming.payment_date.isna().sum()),
    )
    st.caption(
        "Delivery totals precede cross-file deduplication. Investigate the linked payment date for the reconciled total."
    )
    table(incoming)
if i in [0, 2] and not r.transactions:
    st.info("No published payments for this date.")
    table(issues)
    st.stop()
if i in [0, 2]:
    cards(
        Payments=f"{r.transactions:,}",
        Payment_value=money(r.gross),
        Settlements=f"{int(r.settlements):,}",
        Matched=f"{100*(1-r.affected/r.transactions):.2f}%",
    )
    with st.container(border=True):
        st.subheader(
            "The RM0.00 Mystery" if r.action == "demo" else "Settlement controls"
        )
        cards(
            Net_difference=money(r.net),
            Gross_discrepancy=money(r.discrepancy),
            Missing=int(r.missing),
            Duplicates=int(r.duplicates),
        )
        if r.net == 0 and r.discrepancy:
            st.warning(
                "Totals agree. Opposing differences cancel out. Open Exception Investigation to inspect the payment references."
            )
        table(
            issues[
                ["id", "category", "severity", "difference_sen", "source_system"]
            ].head(15)
        )
    st.subheader("Payment volume by channel")
    st.bar_chart(
        q(
            "select channel,count(*) payments from silver_payments where business_date=? group by 1",
            day,
        ).set_index("channel"),
        color="#36dabc",
        horizontal=True,
        height=200,
    )
elif i == 3:
    controlled = False
    if "delta_manifests" in tables:
        control = q(
            """select expected_payments,started from delta_manifests join audit using(batch)
               where day=? and action='transaction-delta' and not is_replay
                 and state in ('OK','REVIEW') order by started desc limit 1""",
            day,
        )
        if not control.empty and (
            daily.empty or control.started.iloc[0] > daily.started.iloc[0]
        ):
            expected_rows = int(control.expected_payments.iloc[0])
            controlled = True
            st.caption(
                f"Producer expects {expected_rows:,} active payments. Payment completeness counts published payments only."
            )
    payment_ratio = (
        f"{100*r.transactions/expected_rows:.2f}%"
        if expected_rows
        else ("0 of 0" if controlled else "—")
    )
    age = q(
        "select round(epoch(now()-max(received))/60,1) mins from files where batch=?",
        source_batch,
    ).mins[0]
    cards(
        Rejected=r.rejected,
        Payment_completeness=payment_ratio,
        Ingestion_age=f"{age} min",
        Quality_score=(
            f"{100*r.transactions/(r.transactions+r.rejected):.2f}%"
            if r.transactions
            else "—"
        ),
    )
    st.caption(
        "Quality score uses accepted payments divided by accepted payments plus all quarantined records."
    )
    table(q("select * from quarantine where day=?", day))
    table(
        q(
            "select source,checksum,received from files where batch in (?,?)",
            source_batch,
            refund_batch,
        )
    )
elif i in [4, 5]:
    if i == 5:
        st.markdown(
            "**Bronze**  →  Typed silver snapshots  →  **Payment fact**  →  Reconciliation report"
        )
    ids = issues.id.unique().tolist()
    chosen = st.selectbox("Flagged payment", ids) if ids else ""
    tx = st.text_input("Search transaction ID", key="lookup").strip() or chosen
    if tx:
        refund = q(
            """select * replace (coalesce(returned,0)::bigint as returned,
                                 coalesce(refunds,0) as refunds)
               from fact where business_date=? and id=? and expected is not null
               and (needs_refund or refunds>0)""",
            day,
            tx,
        )
        if not refund.empty:
            row = refund.iloc[0]
            # Old warehouses can still be opened before the first upgraded run.
            due = int(
                row.get("refund_due_sen", row.expected if row.needs_refund else 0)
            )
            returned = int(row.returned)
            st.subheader("Refund reconciliation")
            cards(
                Approved=money(due),
                Returned=money(returned),
                Difference=money(returned - due),
                References=int(row.refunds),
            )
        table(
            issues[issues.id == tx][
                ["category", "expected_sen", "actual_sen", "difference_sen", "evidence"]
            ]
        )
        for src in [
            "payments",
            "settlements",
            "gateway",
            "ledger",
            "refunds",
            "merchant_sales",
        ]:
            st.subheader(src.title())
            if src == "refunds" and "report_refunds" in tables:
                table(
                    q(
                        f"""select delivery_date,reference_id,kind,sen,delivery_run_id
                       from {refund_table} where run_id=? and id=?
                       order by delivery_date,reference_id""",
                        r.batch,
                        tx,
                    )
                )
                continue
            table(
                q(
                    f"select * exclude(business_date) from silver_{src} where business_date=? and id=?",
                    day,
                    tx,
                )
            )
        if i == 5:
            table(
                q(
                    "select * from files where batch in (?,?)",
                    source_batch,
                    refund_batch,
                )
            )
            if not transactions.empty:
                st.subheader("Incremental source files for this transaction")
                table(
                    q(
                        """with payment as (
                        select * from silver_payments where business_date=$1 and id=$2
                    ), sale as (
                        select * from silver_merchant_sales where business_date=$1 and id=$2
                    ), sources as (
                        select 'payments' as source,run_id from payment
                        union all select 'settlements',run_id from silver_settlements where business_date=$1 and id=$2
                        union all select 'gateway',run_id from silver_gateway where business_date=$1 and id=$2
                        union all select 'ledger',run_id from silver_ledger where business_date=$1 and id=$2
                        union all select 'merchant_sales',run_id from sale
                        union all select 'accounts',run_id from silver_accounts
                            semi join payment using(business_date,account_id)
                        union all select 'reference',run_id from silver_reference
                            semi join payment using(business_date,channel,currency)
                        union all select 'merchants',run_id from silver_merchants
                            where business_date=$1 and merchant_id in (
                                select merchant_id from payment union select merchant_id from sale)
                    )
                    select f.source,f.batch,f.checksum,f.received from files f
                    join audit a using(batch) where a.action='transaction-delta'
                    and (f.source,f.batch) in (select source,run_id from sources)
                    order by f.source""",
                        day,
                        tx,
                    )
                )
            if "report_refunds" in tables:
                st.subheader("Refund delivery files")
                table(
                    q(
                        f"""select distinct delivery_date,f.batch,f.path,f.checksum
                       from {refund_table} rr join files f on rr.delivery_run_id=f.batch
                       where rr.run_id=? and rr.id=? and f.source='refunds'
                       order by delivery_date""",
                        r.batch,
                        tx,
                    )
                )
else:
    rec = a[a.action == "recover"]
    cards(
        Recoveries=len(rec),
        Success_rate=f"{100*(rec.state=='OK').mean():.1f}%" if len(rec) else "—",
    )
    table(
        history[
            [
                "started",
                "action",
                "scenario",
                "transactions",
                "settlements",
                "net",
                "discrepancy",
                "problems",
                "state",
                "batch",
            ]
        ]
    )
    st.caption("Amounts in sen. Failed attempts appear in Pipeline Health.")
    if not transactions.empty:
        if len(daily):
            st.caption(
                "Full date recovery replaces transaction changes with the daily files. Replay the archived change batch to preserve the current snapshot."
            )
        if st.button("Replay latest archived transaction changes"):
            p.main("transaction-delta", day, replay_batch=transactions.batch.iloc[0])
            st.rerun()
    if not deltas.empty and st.button("Replay latest archived refund changes"):
        p.main("refund-delta", day, replay_batch=deltas.batch.iloc[0])
        st.rerun()
    if (
        not deliveries.empty
        and deliveries.action.iloc[0] == "refunds"
        and st.button("Replay standalone refunds")
    ):
        p.main("refunds", day)
        st.rerun()
    if len(daily) and st.button("Recover selected date"):
        p.main("recover", day)
        st.rerun()
