"""Scenario test, run by tests/test_scenarios.py in its own process: python <this file> <repo copy> <work dir>.
32a: a Silver table whose prepare step needs an outside service that is not available waits instead of failing the
whole run. Prints PASS/FAIL per step and a last line "... -> PASS" or "-> FAIL". Synthetic values only."""

import sys

import yaml

REPO = sys.argv[1]
sys.path.insert(0, REPO + "/src")
from pyspark.sql import SparkSession

spark = (
    SparkSession.builder.master("local[2]")
    .config("spark.sql.session.timeZone", "UTC")
    .config("spark.sql.legacy.createHiveTableByDefault", "false")
    .config("spark.ui.enabled", "false")
    .getOrCreate()
)
spark.sparkContext.setLogLevel("ERROR")
from lh import silver

code = yaml.safe_load(open(REPO + "/config/company.yml"))["code"]
cat = "spark_catalog"
cfg = {"catalog": cat, "code": code, "env": "dev"}
for s in ["bronze", "silver", "ops", "gold"]:
    spark.sql(f"CREATE DATABASE IF NOT EXISTS {s}")
silver.ensure_tables(spark, cfg)
results = []


def step(name, ok, detail=""):
    results.append(ok)
    print(("PASS " if ok else "FAIL ") + name + (f" ({detail})" if detail else ""))


# 1. Any table: a Waiting from its load is caught, recorded, and the checkpoint shows "wait" (not a failure).
spec = {"key": ["id"], "order": "last_modified", "mode": "latest", "columns": {"id": "string"}}
real_latest = silver.load_latest


def needs_outside_service(*_):
    raise silver.Waiting("test service is unavailable")


silver.load_latest = needs_outside_service
silver.add_new_columns = lambda *a: None
r = silver.load_table(spark, cfg, "waiting_table", spec)
step("load_table returns zero counts and waiting=1", r["waiting"] == 1 and r["rows"] == 0 and r["inserted"] == 0, r)
audit = spark.table(f"{cat}.ops.audit_runs").filter("job = 'silver.waiting_table'").collect()
step(
    "audit_runs has one 'waiting' row with the reason",
    len(audit) == 1 and audit[0].status == "waiting" and "test service" in audit[0].message,
)
state = spark.table(f"{cat}.ops.silver_state").filter("table_name = 'waiting_table'").count()
step("watermark not moved", state == 0)
ok = silver.checkpoint(spark, cfg, {"waiting_table": spec})
dq = spark.table(f"{cat}.ops.dq_results").filter("table_name = 'waiting_table'").collect()
step("checkpoint passes a waiting table that does not exist yet", ok and dq[0].status == "wait", dq[0].status)

# 2. The next run, with the service back: the table is no longer waiting and the normal rules apply again.
silver.load_latest = lambda *a: {
    "rows": 0,
    "quarantined": 0,
    "orphan_wait": 0,
    "orphan_accepted": 0,
    "inserted": 0,
    "updated": 0,
}
silver.load_table(spark, cfg, "waiting_table", spec)
spark.createDataFrame([("a", None)], "id string, last_modified timestamp").write.saveAsTable(
    f"{cat}.silver.waiting_table"
)
ok = silver.checkpoint(spark, cfg, {"waiting_table": spec})
step("after access returns the table is checked normally", ok and "waiting_table" not in silver.WAITING)
silver.load_latest = real_latest

# 3. Lending company only: the deposit-slip OCR step turns "model not available" into Waiting, anything else is raised.
if code == "fqf":
    from lh import prepare

    slips = spark.createDataFrame([("s1", bytearray(b"png"))], "_source_file string, content binary")
    sspec = {"min_confidence": 0.9}

    def ocr_fails_with(text):  # a stand-in for the Databricks AI function that fails with the given answer
        def fake_ocr(content):
            raise RuntimeError(text)

        spark.udf.register("ai_parse_document", fake_ocr, "string")

    ocr_fails_with(
        "[INTERNAL_ERROR] Remote session creation failed: PERMISSION_DENIED: Access to this model is disabled for "
        "your workspace. Your Databricks account may require verification or additional model-access approval."
    )
    try:
        prepare.deposit_slip(spark, slips, sspec)
        step("model not available -> Waiting", False, "no exception")
    except silver.Waiting as w:
        step("model not available -> Waiting", "deposit slips wait" in str(w))
    ocr_fails_with("some other failure")
    try:
        prepare.deposit_slip(spark, slips, sspec)
        step("other errors are not hidden", False, "no exception")
    except silver.Waiting:
        step("other errors are not hidden", False, "turned into Waiting")
    except Exception:  # noqa: BLE001
        step("other errors are not hidden", True)

print("silver_wait ->", "PASS" if all(results) else "FAIL")
