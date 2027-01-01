"""BI layer: views on Gold for dashboards and Power BI (same file in both repos).

A view joins a fact to its dimensions and uses readable names, so a dashboard never needs a join.
Views hold no personal columns, and the masks and row filters of the tables underneath still apply
to whoever reads the view (Unity Catalog checks the reader, not the view). They live in
<catalog>.gold with the prefix v_ and are recreated on every run.

  BHG    v_bhg_revenue_daily     day x hospital x event type x payer x age band
  FQF    v_fqf_portfolio_daily   day x product x branch x event type
         v_fqf_loan_book         loans today by status, overdue bucket, product, branch
         v_fqf_payments_live     5.14 stream: payment events per IST day, hour, method, status, reason (no customer)
         v_fqf_payment_alerts    5.14 stream: closed 10-minute windows with 3+ failed payments (customer_ref masked
                                 as a token in test/prod by config/privacy.yml)
  health v_health_runs           last run of each job, runs and failures in the last 7 days
         v_health_freshness      how far the company fact reaches and how many days it is behind
         v_health_dq             latest data-quality result per table and rule
         v_health_quarantine     rows held in quarantine per table and rule (no row keys or raw rows)
         v_health_quarantine_daily  new quarantine rows per IST day, table and rule (5.12 spike alert)
         v_health_rescued        column names found in Bronze _rescued_data, planned or new (5.12, ops.rescued_keys)
         v_health_merge          group merge runs, newest first (BHG only)
  group  v_group_daily           day x company x measure, intercompany removed (BHG only)
         v_group_kpi             headline numbers
         v_group_exposure        people owing the group, by city and flags
         v_group_customers       people by match method, shared or not, city
         v_group_payment_risk    33a: people with failed loan payments (FQF payment stream), by city and flags
"""

from lh import dictionary

VIEWS = {
    "bhg": {
        "v_bhg_revenue_daily": """
            SELECT d.date, d.year_month, d.fiscal_year, d.fiscal_quarter,
                   coalesce(h.hospital_name, 'unknown') AS hospital, coalesce(h.city, 'unknown') AS city,
                   f.event_group, f.event_type, coalesce(p.payer_type, 'unknown') AS payer_type, f.age_band,
                   count(*) AS events, sum(f.amount) AS amount
            FROM {cat}.gold.fact_bhg_event f
            JOIN {cat}.gold.dim_date d USING (date_key)
            LEFT JOIN {cat}.gold.dim_hospital h USING (hospital_key)
            LEFT JOIN {cat}.gold.dim_payer p USING (payer_key)
            GROUP BY ALL""",
    },
    "fqf": {
        "v_fqf_portfolio_daily": """
            SELECT d.date, d.year_month, d.fiscal_year, d.fiscal_quarter,
                   coalesce(p.product_name, 'unknown') AS product, coalesce(p.loan_type, 'unknown') AS loan_type,
                   coalesce(b.branch_name, 'unknown') AS branch, coalesce(b.city, 'unknown') AS city,
                   f.event_group, f.event_type, f.is_hospital_bill,
                   count(*) AS events, sum(f.amount) AS amount,
                   sum(f.principal_part) AS principal, sum(f.interest_part) AS interest
            FROM {cat}.gold.fact_fqf_event f
            JOIN {cat}.gold.dim_date d USING (date_key)
            LEFT JOIN {cat}.gold.dim_product p USING (product_key)
            LEFT JOIN {cat}.gold.dim_branch b USING (branch_key)
            GROUP BY ALL""",
        "v_fqf_loan_book": """
            WITH repaid AS (SELECT loan_key, sum(principal_part) AS repaid
                            FROM {cat}.gold.fact_fqf_event WHERE event_type = 'repayment' GROUP BY loan_key),
                 owner AS (SELECT DISTINCT loan_key, product_key, branch_key
                           FROM {cat}.gold.fact_fqf_event WHERE event_type = 'disbursement')
            SELECT l.status, l.dpd_bucket, l.score_band, l.is_hospital_bill,
                   coalesce(p.product_name, 'unknown') AS product, coalesce(b.branch_name, 'unknown') AS branch,
                   count(*) AS loans, sum(l.principal) AS principal,
                   sum(CASE WHEN l.status = 'active'
                            THEN greatest(l.principal - coalesce(r.repaid, 0), 0) ELSE 0 END) AS outstanding
            FROM {cat}.gold.dim_loan l
            LEFT JOIN repaid r USING (loan_key)
            LEFT JOIN owner o USING (loan_key)
            LEFT JOIN {cat}.gold.dim_product p USING (product_key)
            LEFT JOIN {cat}.gold.dim_branch b USING (branch_key)
            WHERE l.loan_key <> -1
            GROUP BY ALL""",
        "v_fqf_payments_live": """
            SELECT to_date(from_utc_timestamp(event_ts, 'Asia/Kolkata')) AS day,
                   hour(from_utc_timestamp(event_ts, 'Asia/Kolkata')) AS hour_ist,
                   method, status, coalesce(reason, 'none') AS reason,
                   count(*) AS events, sum(amount) AS amount
            FROM {cat}.silver.payment_events
            GROUP BY ALL""",
        "v_fqf_payment_alerts": """
            SELECT from_utc_timestamp(window_start, 'Asia/Kolkata') AS window_start_ist,
                   from_utc_timestamp(window_end, 'Asia/Kolkata') AS window_end_ist,
                   customer_ref, failed_payments, failed_amount
            FROM {cat}.gold.payment_failure_windows
            WHERE is_alert""",
    },
    "group": {
        "v_group_daily": """
            SELECT d.date, d.year_month, d.fiscal_year, d.fiscal_quarter, c.company_name, g.company_code,
                   g.measure, g.events, g.amount, g.intercompany, g.group_amount
            FROM {cat}.gold.fact_group_daily g
            JOIN {cat}.gold.dim_date d USING (date_key)
            JOIN {cat}.gold.dim_company c USING (company_key)""",
        "v_group_kpi": """
            SELECT kpi, value, as_of_date FROM {cat}.gold.fact_group_kpi""",
        "v_group_exposure": """
            SELECT c.city, c.is_shared, e.over_limit, e.is_late,
                   count(*) AS people, sum(e.open_loans) AS open_loans,
                   sum(e.fqf_outstanding) AS fqf_outstanding, sum(e.bhg_unpaid) AS bhg_unpaid,
                   sum(e.total_exposure) AS total_exposure, max(e.as_of_date) AS as_of_date
            FROM {cat}.gold.group_exposure e
            JOIN {cat}.gold.dim_group_customer c USING (group_customer_key)
            GROUP BY ALL""",
        "v_group_customers": """
            SELECT match_method, is_bhg_patient, is_fqf_customer, is_shared, city, count(*) AS people
            FROM {cat}.gold.dim_group_customer WHERE group_customer_key <> -1
            GROUP BY ALL""",
        "v_group_payment_risk": """
            SELECT c.city, c.is_shared, r.alert_windows_7d > 0 AS alert_7d,
                   count(*) AS people, sum(r.failure_windows) AS failure_windows,
                   sum(r.failed_payments) AS failed_payments, sum(r.failed_amount) AS failed_amount,
                   sum(r.alert_windows) AS alert_windows, sum(r.failed_payments_7d) AS failed_payments_7d,
                   sum(r.alert_windows_7d) AS alert_windows_7d, max(r.as_of_date) AS as_of_date
            FROM {cat}.gold.group_payment_risk r
            JOIN {cat}.gold.dim_group_customer c USING (group_customer_key)
            GROUP BY ALL""",
    },
}


# A view whose source table may not exist yet (the stream job creates it on its first run; 33a: the group run creates
# group_payment_risk) is built empty, with the same columns, so dashboards, t00 and t26 keep working in a new environment.
EMPTY_UNTIL = {
    "v_fqf_payments_live": (
        "silver.payment_events",
        """
        SELECT CAST(NULL AS DATE) AS day, CAST(NULL AS INT) AS hour_ist, CAST(NULL AS STRING) AS method,
               CAST(NULL AS STRING) AS status, CAST(NULL AS STRING) AS reason, CAST(0 AS BIGINT) AS events,
               CAST(NULL AS DECIMAL(28,2)) AS amount WHERE FALSE""",
    ),
    "v_fqf_payment_alerts": (
        "gold.payment_failure_windows",
        """
        SELECT CAST(NULL AS TIMESTAMP) AS window_start_ist, CAST(NULL AS TIMESTAMP) AS window_end_ist,
               CAST(NULL AS STRING) AS customer_ref, CAST(NULL AS INT) AS failed_payments,
               CAST(NULL AS DECIMAL(28,2)) AS failed_amount WHERE FALSE""",
    ),
    "v_group_payment_risk": (  # 33a: built by the group run; empty only before its first run after the deploy
        "gold.group_payment_risk",
        """
        SELECT CAST(NULL AS STRING) AS city, CAST(NULL AS BOOLEAN) AS is_shared, CAST(NULL AS BOOLEAN) AS alert_7d,
               CAST(0 AS BIGINT) AS people, CAST(0 AS BIGINT) AS failure_windows, CAST(0 AS BIGINT) AS failed_payments,
               CAST(NULL AS DECIMAL(28,2)) AS failed_amount, CAST(0 AS BIGINT) AS alert_windows,
               CAST(0 AS BIGINT) AS failed_payments_7d, CAST(0 AS BIGINT) AS alert_windows_7d,
               CAST(NULL AS DATE) AS as_of_date WHERE FALSE""",
    ),
}

FACTS = {"bhg": ("fact_bhg_event", ""), "fqf": ("fact_fqf_event", "AND event_type <> 'emi_due'")}

HEALTH = {
    "v_health_runs": """
        WITH r AS (SELECT job, status, run_ts, rows, message,
                          row_number() OVER (PARTITION BY job ORDER BY run_ts DESC) AS n,
                          sum(CASE WHEN run_ts >= current_timestamp() - INTERVAL 7 DAYS THEN 1 ELSE 0 END)
                              OVER (PARTITION BY job) AS runs_7d,
                          sum(CASE WHEN run_ts >= current_timestamp() - INTERVAL 7 DAYS AND status <> 'success'
                                   THEN 1 ELSE 0 END) OVER (PARTITION BY job) AS failures_7d
                   FROM {cat}.ops.audit_runs)
        SELECT job, status AS last_status, run_ts AS last_run, rows AS last_rows,
               left(message, 300) AS last_message, runs_7d, failures_7d
        FROM r WHERE n = 1""",
    "v_health_freshness": """
        SELECT '{fact}' AS fact, to_date(CAST(max(date_key) AS STRING), 'yyyyMMdd') AS data_to,
               datediff(current_date(), to_date(CAST(max(date_key) AS STRING), 'yyyyMMdd')) AS days_behind,
               max(_gold_ts) AS built_at
        FROM {cat}.gold.{fact}
        WHERE date_key <= CAST(date_format(current_date(), 'yyyyMMdd') AS INT) {extra}""",
    "v_health_dq": """
        WITH d AS (SELECT *, max(run_ts) OVER (PARTITION BY table_name) AS last_ts FROM {cat}.ops.dq_results)
        SELECT table_name, rule, checked, failed, status, run_ts FROM d WHERE run_ts = last_ts""",
    "v_health_quarantine": """
        SELECT table_name, rule, status, count(*) AS rows, min(first_seen) AS oldest, max(last_seen) AS latest
        FROM {cat}.silver.quarantine GROUP BY ALL""",
    "v_health_quarantine_daily": """
        SELECT table_name, rule, to_date(from_utc_timestamp(first_seen, 'Asia/Kolkata')) AS day, count(*) AS rows
        FROM {cat}.silver.quarantine GROUP BY ALL""",
    "v_health_rescued": """
        SELECT table_name, key, rows, first_seen, last_seen, planned FROM {cat}.ops.rescued_keys""",
}
MERGE = {
    "v_health_merge": """
        SELECT run_ts, env, bhg_data_to, fqf_data_to, new_fqf_days, backlog_days, status
        FROM {cat}.ops.merge_log""",
}


def wanted(cfg):
    """The views this catalog gets: its own company's and health views, plus the group views in the parent."""
    fact, extra = FACTS[cfg["code"]]
    out = dict(VIEWS.get(cfg["code"], {}))
    out.update({n: sql.replace("{fact}", fact).replace("{extra}", extra) for n, sql in HEALTH.items()})
    if cfg["code"] == "bhg":
        out.update(MERGE)
        out.update(VIEWS["group"])
    return out


def build(spark, cfg):
    """Create or replace every view of this catalog, with its description from config/dictionary.yml.
    Returns {view: rows}."""
    cat, out, words = cfg["catalog"], {}, dictionary.load()
    for name, sql in wanted(cfg).items():
        if name in EMPTY_UNTIL and not spark.catalog.tableExists(f"{cat}.{EMPTY_UNTIL[name][0]}"):
            sql = EMPTY_UNTIL[name][1]
        about = dictionary.view_comment(name, words)
        note = f" COMMENT '{about}'" if about else ""
        spark.sql(f"CREATE OR REPLACE VIEW {cat}.gold.{name}{note} AS {sql.format(cat=cat)}")
        out[name] = spark.table(f"{cat}.gold.{name}").count()
    return out
