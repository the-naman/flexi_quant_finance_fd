"""Scenario test, run by tests/test_scenarios.py in its own process: python <this file> <repo copy> <work dir>.
33a: the FQF payment stream in the BHG group view (gold/sql/group/group_payment_risk.sql, lh/gold_sql.pay_windows).
Planted on local Spark: a person with two FQF customer ids who is also a BHG patient, an FQF-only person, a customer
with an old and a current version, a customer missing from the group map, and an old made-up reference (SC...).
Checks: one row per person, nothing double counted, unmatched references left out, the SQL pseudonym = lh.payref,
an empty table while the stream has not run, and the BI view. Prints a last line "... -> PASS" or "-> FAIL".
Synthetic values only. A company without the group SQL (FQF) prints SKIP and passes."""

import datetime as dt
import json
import os
import sys
from decimal import Decimal as D

REPO = sys.argv[1]
if not os.path.exists(os.path.join(REPO, "gold", "sql", "group", "group_payment_risk.sql")):
    print("SKIP group_payments: this company has no group view -> PASS")
    sys.exit(0)
sys.path.insert(0, REPO + "/src")
from pyspark.sql import SparkSession

spark = (
    SparkSession.builder.master("local[2]")
    .config("spark.sql.session.timeZone", "UTC")
    .config("spark.sql.warehouse.dir", sys.argv[2] + "/wh")
    .config("spark.ui.enabled", "false")
    .getOrCreate()
)
spark.sparkContext.setLogLevel("ERROR")
from lh import bi, gold_sql, payref

ok = []


def check(n, c, d=""):
    ok.append(bool(c))
    print(("PASS " if c else "FAIL ") + n + ("" if c else f" -> {d}"))


CAT = "spark_catalog"
cfg = {"code": "bhg", "catalog": CAT}
rule = payref.rule(REPO)
params = {"fqf_catalog": CAT, **payref.sql_params(rule)}
ref = lambda cid: payref.ref(cid, rule)  # noqa: E731
spark.sql("DROP DATABASE IF EXISTS gold CASCADE")
spark.sql("CREATE DATABASE gold")

# FQF Gold (same catalog here): 001A survives 001B (a duplicate), 001D has an old and a current version,
# 001E is a real customer the group map does not know (e.g. deleted before the group run)
spark.createDataFrame(
    [
        (-1, "-1", "-1", True),
        (1, "001A", "001A", True),
        (2, "001B", "001A", True),
        (3, "001C", "001C", True),
        (4, "001D", "001D", False),
        (5, "001D", "001D", True),
        (6, "001E", "001E", True),
    ],
    "customer_key bigint, customer_id string, master_customer_id string, is_current boolean",
).write.saveAsTable("gold.dim_customer")
# BHG group: K1 = 001A (+ its duplicate 001B) and BHG patient P-1; K2 = 001C only; K3 = 001D only
spark.createDataFrame(
    [("fqf", "001A", 11), ("bhg", "P-1", 11), ("fqf", "001C", 12), ("fqf", "001D", 13), ("bhg", "P-9", 19)],
    "company_code string, member_id string, group_customer_key bigint",
).write.saveAsTable("gold.map_group_customer")
spark.createDataFrame(
    [(-1, False, "Unknown"), (11, True, "Pune"), (12, False, "Pune"), (13, False, "Delhi"), (19, False, "Pune")],
    "group_customer_key bigint, is_shared boolean, city string",
).write.saveAsTable("gold.dim_group_customer")

# 1. the SQL pseudonym is the producer's pseudonym
sql_ref = spark.sql(
    "SELECT concat(:ref_prefix, substr(sha2(concat(:ref_salt, '001A'), 256), 1, :ref_digits)) AS r",
    args=payref.sql_params(rule),
).first()["r"]
check("SQL pseudonym = lh.payref.ref (producer)", sql_ref == ref("001A"), f"{sql_ref} vs {ref('001A')}")
check("the pseudonym does not show the id", "001A" not in ref("001A") and ref("001A").startswith(rule["prefix"]))

# 2. the stream has not run in this environment: an empty table, the run does not fail
table = f"{CAT}.{gold_sql.PAY_WINDOWS}"
gold_sql.pay_windows(spark, table)
built = gold_sql.run(spark, cfg, ["group/group_payment_risk"], params)
check("no stream table yet: group_payment_risk built, empty", built == {"group_payment_risk": 0}, built)

# 3. planted windows
now = dt.datetime.now(dt.UTC).replace(tzinfo=None, microsecond=0)
old = now - dt.timedelta(days=10)
# the real table's columns, in its own order (window_end and _gold_ts are not read by the group)
WIN = (
    "window_start timestamp, window_end timestamp, customer_ref string, failed_payments int, "
    "failed_amount decimal(28,2), first_failed_ts timestamp, last_failed_ts timestamp, is_alert boolean, _gold_ts timestamp"
)
w = lambda cref, start, n, amount, alert: (  # noqa: E731
    start,
    start + dt.timedelta(minutes=10),
    cref,
    n,
    D(amount),
    start,
    start + dt.timedelta(minutes=9),
    alert,
    now,
)
spark.createDataFrame(
    [
        w(ref("001A"), now - dt.timedelta(hours=5), 3, "4500.00", True),
        w(ref("001A"), now - dt.timedelta(hours=2), 1, "1500.00", False),
        w(ref("001B"), now - dt.timedelta(hours=1), 2, "3000.00", False),  # the duplicate id: same person K1
        w(ref("001C"), old, 4, "8000.00", True),  # older than 7 days
        w(ref("001D"), now - dt.timedelta(hours=3), 1, "700.00", False),  # two versions of 001D: counted once
        w(ref("001E"), now - dt.timedelta(hours=3), 5, "9999.00", True),  # not in the group map: left out
        w("SC0042", now - dt.timedelta(hours=4), 6, "1234.00", True),  # made-up reference from before 33a
    ],
    WIN,
).write.saveAsTable("gold.payment_failure_windows")
gold_sql.pay_windows(spark, table)
check("_pay_windows reads the stream table", spark.table("_pay_windows").count() == 7)
built = gold_sql.run(spark, cfg, ["group/group_payment_risk"], params)
rows = {r["group_customer_key"]: r for r in spark.table("gold.group_payment_risk").collect()}
check(
    "one row per person: K1, K2, K3 (no second row for the duplicate id or the BHG patient)",
    sorted(rows) == [11, 12, 13] and built == {"group_payment_risk": 3},
    sorted(rows),
)
k1, k2, k3 = rows.get(11), rows.get(12), rows.get(13)
check(
    "K1 = 001A + its duplicate 001B merged",
    k1 and (k1["failure_windows"], k1["failed_payments"]) == (3, 6),
    k1 and (k1["failure_windows"], k1["failed_payments"]),
)
check("K1 amount and alerts", k1 and k1["failed_amount"] == D("9000.00") and k1["alert_windows"] == 1, k1)
check("K1 is shared with BHG", k1 and k1["is_shared"] is True)
check(
    "K2: old window in totals, not in the last 7 days",
    k2
    and (k2["failed_payments"], k2["alert_windows"], k2["failed_payments_7d"], k2["alert_windows_7d"]) == (4, 1, 0, 0),
    k2,
)
check(
    "K3: a customer with two versions counted once", k3 and (k3["failure_windows"], k3["failed_payments"]) == (1, 1), k3
)
total = sum(r["failed_payments"] for r in rows.values())
check("unmatched references (SC..., not in the group map) left out of every total", total == 11, total)
cols = spark.table("gold.group_payment_risk").columns
check(
    "no id or reference column in the table",
    not {"customer_id", "master_customer_id", "member_id", "customer_ref"} & set(cols),
    cols,
)

# 4. the BI view: no person-level rows, people add up
view = bi.VIEWS["group"]["v_group_payment_risk"].format(cat=CAT)
spark.sql(f"CREATE OR REPLACE VIEW gold.v_group_payment_risk AS {view}")
v = spark.table("gold.v_group_payment_risk")
check("v_group_payment_risk people = table rows", sum(r["people"] for r in v.collect()) == 3)
check("v_group_payment_risk failed payments = table", sum(r["failed_payments"] for r in v.collect()) == total)
check(
    "v_group_payment_risk has no key or id column",
    not {"group_customer_key", "customer_ref"} & set(v.columns),
    v.columns,
)
empty = spark.sql(bi.EMPTY_UNTIL["v_group_payment_risk"][1])
check(
    "empty fallback view has the same columns and types as the view",
    [(f.name, f.dataType) for f in empty.schema] == [(f.name, f.dataType) for f in v.schema],
    (empty.schema.simpleString(), v.schema.simpleString()),
)
d = json.load(open(os.path.join(REPO, "bi", "group_overview.lvdash.json")))
ds = next((x for x in d["datasets"] if x["name"] == "payments"), None)
check(
    "dashboard dataset 'payments' reads v_group_payment_risk",
    ds and "bhg_dev.gold.v_group_payment_risk" in "".join(ds["queryLines"]),
)
q = spark.sql("".join(ds["queryLines"]).replace("bhg_dev.gold.", "gold.")) if ds else None
got = {r["relationship"]: r["failed_payments_7d"] for r in q.collect()} if q else {}
check(
    "dashboard query runs: failed payments (7 days) by relationship", got == {"both companies": 6, "FQF only": 1}, got
)
tiles = [w["widget"] for p in d["pages"] for w in p["layout"] if w["widget"].get("queries")]
bad = [
    (t["name"], f["expression"])
    for t in tiles
    for qq in t["queries"]
    if qq["query"]["datasetName"] == "payments"
    for f in qq["query"]["fields"]
    if f["expression"].split("`")[1] not in (q.columns if q else [])
]
check("every field of the payments tile exists in its dataset", q is not None and not bad, bad)

print("group_payments:", f"{sum(ok)} of {len(ok)} ->", "PASS" if all(ok) else "FAIL")
