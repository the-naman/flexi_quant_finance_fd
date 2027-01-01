# Changelog

Notable changes to this platform, newest first (same file in both repos). Format based on Keep a Changelog; dates in IST.

## Unreleased (dev)
### Added (33a)
- Failed loan payments from the FQF payment stream in the group view. The producer used made-up references
  (`SC0001`...), so no payment event could be tied to a customer. It now picks real customers of the same environment
  (the simulator's customers up to yesterday, IST, deleted ones left out) and sends each one as a pseudonym, never the
  id: `customer_ref = CR + first 16 hex of sha256("lh-pay-" + customer_id)` (config/stream.yml `customer_ref`,
  `lh/payref.py`, same rule in SQL). The stream's Bronze and Silver carry no masks (a streaming source cannot), so
  real ids stay out of them. BHG's nightly group run turns the pseudonym back into the FQF customer, then into the group
  person: new Gold table `group_payment_risk` (one row per person: a person with two FQF customer ids, or who is also a
  BHG patient, is one row), view `v_group_payment_risk` and a tile on `group_overview`. Built in the nightly BHG run
  (prod 04:00, test 06:00 IST), so it shows the stream up to that night; the velocity alert mail stays as it was (right away). Events sent before
  33a match no customer and are left out. No new grant: `sp_bhg_<env>` already reads `fqf_<env>.gold`, where
  `payment_failure_windows` lives (clear for `lh_group_reader` in test and prod). While the stream has not run in an
  environment the table is built empty (`lh/gold_sql.pay_windows`); `t00_job_smoke` allows it to be empty. Checks:
  `t34_group_payments` (BHG), `t26_bi_views`, a `t00_job_smoke` WARN when new events exist but nobody matched; tests: `tests/test_payref.py`, producer test, scenario `group_payments`.
### Fixed (32b)
- `t00_job_smoke` (FQF) counts the Silver status `waiting` (32a) as a WARN ("no table waiting for an outside
  service"), not as a failed stage: the first run after 32a (18 Dec) failed only in the smoke for that reason.
### Fixed (32a)
- One unavailable outside service no longer stops the whole night. On 17 and 18 Dec 2026 `lh_fqf_prod_daily` and
  `lh_fqf_test_daily` failed in Silver with `InternalError`: Databricks had switched off the AI model behind
  `ai_parse_document` for the workspace ("Access to this model is disabled for your workspace"), so the deposit slips
  (`cash_deposit_slips`, PNG images read by OCR) could not be read; `silver_rebuild` hit the same wall and Gold,
  the group merge and the dashboards stayed on 16 Dec. Now a prepare step may raise `silver.Waiting`: that table writes
  nothing, keeps its watermark (the same Bronze rows are read again on the next run), records status `waiting` in
  `ops.audit_runs` and shows `wait` in the checkpoint; every other table, the reconciliations and Gold run as usual.
  Only the "model not available" answer waits (`lh/prepare.py` MODEL_OFF); any other error still fails the task.
  `ci/alerts.py` mails a waiting table once per table and day ("Tables waiting"). Cash-vs-slip reconciliation
  compares only slip periods already read, so waiting slips make no false differences. Tests: scenario
  `silver_wait` (both repos; the OCR part runs in FQF only) and the alerts scenario.
### Changed (31a)
- Business notices and the Monday digest on time: on 8 Dec the group merge notice for 07 Dec went out at 13:07
  (the group run had finished at 04:08) and the 7 Dec weekly report at 19:45 (planned 09:17), because both were still
  left to GitHub's scheduler. Every `alerts timer prod` run (VPS timer, 04:53-20:53 IST) now starts `notices.yml`
  right after its check (workflow_dispatch, `timed=true`, run name `notices timer prod`; `alerts.yml` gets
  `actions: write` for that), and its Monday 08:53 IST run also sends the weekly digest. A timed notices run behaves
  like a scheduled one (env prod, mode send, watchdog). GitHub's schedules stay as fallbacks: the new notices gate job
  skips a scheduled run when a timer run started in the last 125 minutes; notices and digest are sent once anyway
  (`ops.notice_log`). No VPS change.
### Added
- Nightly simulator on the VPS timer `lh-tick` (30a, `docs/runbook.md` section 7): GitHub started the 00:01 IST
  simulator 4-7.5 h late on 15-18 Nov, so the 03:00/04:00 daily jobs read an empty landing folder and the chain job then
  started all four daily jobs at once in the morning (one `masks` step timed out on 18 Nov). `simulator.yml` now takes
  `timed=true` (run name `simulator timer`) and the timer starts it at 00:01 IST in both repos. GitHub's schedule stays
  as the fallback; a late run writes nothing once the day is written, so its chain has nothing to start.
### Changed (30a)
- `retry_on_timeout` for `bronze`, `masks` and `stream_bronze` (config/jobs.yml, config/stream.yml): these steps
  retry once after a timeout too, 5 minutes later. 5 of 7 failures in the week to 18 Nov were timeouts with no retry.
- Velocity alert volume: scheduled and timed producer sends plant the failure burst only at 08:xx and 16:xx IST
  (config/stream.yml producer.burst_hours_ist), so about 2 velocity alerts a day per environment instead of 8-9; a
  send by hand always plants it. Test alerts go to the Developer only (config/alerts.yml roles.test).
- Runbook: the `lh-tick` token has no expiration (it was listed as expiring 16 Jan 2027).
- VPS timer `lh-tick` (29a, `docs/runbook.md` section 7): GitHub's scheduler skipped most runs on 11-12 Nov (3 of 16
  producer runs, so most prod stream runs read no events; 4 of 18 prod alert checks, up to 3.5 h late). The portfolio
  VPS now starts the producer (06:34-20:34 IST) and the prod and test alert checks with workflow_dispatch and
  `timed=true`, which runs exactly like a scheduled run (run names `stream timer`, `alerts timer <env>`). GitHub's
  schedules stay as the fallback: the stream gate job skips a late scheduled send when a timer run started in the last
  125 minutes; alerts send each finding once anyway. The watchdog counts timer runs as scheduled runs.
- `.gitattributes` (shared): the Gold-layer `.sql` files now count in GitHub's language statistics
  (`linguist-detectable`); SQL is otherwise treated as data and left out of the language bar.
- HTML mails (28d, `ci/mailer.py`, same file in both repos): every mail the platform sends itself (promotion,
  deploy, back-merge, data alerts, digest, dev activity, business notices, watchdog) has a coloured header with a small
  animated status icon (`ci/mail_assets/*.gif`, made by `ci/mail_icons.py`), the company, an env badge, numbered steps,
  tables and buttons. Green = done, amber = warning, red = failure, blue = info; an urgent hotfix approval is yellow
  with black text on red. The plain text stays the first part of every mail; no remote images, no tracking, no scripts.
  Databricks' own task-failure mails keep the Databricks look.
- Monitoring watchdog (28a, `ci/watchdog.py`, roles `config/ci.yml` -> watchdog): when a scheduled alerts or notices run
  fails (for example the Databricks Free Edition workspace paused after days without a sign-in, 29 Oct - 2 Nov), the
  fixers and Management get one mail at once, one reminder per day while it stays down, and "monitoring back" when it
  works again. The main step has its own 12-minute limit so a hang still reaches the watchdog; manual runs send nothing.
- Sign-in rule (28b, `docs/runbook.md` maintenance): sign in with the workspace owner account every 3 days, because
  Free Edition pauses after a few days without a sign-in and job runs do not count as activity.
### Changed
- Failed-payment velocity (FQF) is always its own red mail (28d), never mixed into the amber data alert, so a
  customer's failed payments are not buried under file and quarantine alerts.
- Alerts and notices start at odd minutes (28c): notices :11 (03:41-19:41 IST), prod alerts :23 (04:53-20:53), test
  alerts 07:07, Monday digest 09:17, dev activity 20:49. GitHub delayed or dropped about half of the :15 runs on 3 Nov.
- Repo standards: ruff lint and format (`pyproject.toml`) enforced by `ci/checks.py`, PR template, CODEOWNERS,
  `.editorconfig`, decision records in `docs/adr/`, this changelog.
- Tests in the repo (`tests/`, pytest): config rules, simulator determinism and end-to-end scenarios on local Spark
  (mail routing, dev activity, alerts, new-column watch, stream logic and views); run on every pull request.
- Shared-code drift guard (`ci/shared.py`, rules in `config/ci.yml` -> shared): every pull request compares the shared
  files with the other repo's branch for the same environment and fails on any difference or undeclared file.
- Data dictionary (`config/dictionary.yml`, `src/lh/dictionary.py`): every Silver table, Gold table and column and BI
  view carries a plain-language description in Unity Catalog (Catalog Explorer, Genie, Power BI). Set by the BI step
  after Gold, only where it changed; checked by `checks/t33_dictionary` and the tests.
- Payment stream health alert (FQF, `ci/alerts.py`, rules `config/alerts.yml` -> stream_health): one mail when the
  stream stops finishing runs, runs without Kafka events, or leaves out an unusual share of messages; weekly digest
  line with stream runs and events. Failed stream tasks are still mailed by Databricks.
- Operations runbook (`docs/runbook.md`) and disaster-recovery note (`docs/disaster_recovery.md`: RPO/RTO per asset,
  scenarios, known gaps, drills).
- Access matrix in one place (`src/lh/access.py`), used by `01_grant_access` and the refreshed read-only
  `02_verify_setup` (groups, admins, service principals, grants incl. refresh, volumes, secret scopes, own tokens).
- Performance (`docs/performance.md`, `config/performance.yml`): Bronze loads 4 tables side by side; the BI step
  compacts small-file tables (run logs, payment stream) only when needed.
- Gold column descriptions are written with the data (`gold.save`), so the BI step no longer sets them again every run.
- Simulator chain (`ci/chain.py`, chain job in `simulator.yml`): when GitHub starts the simulator after the daily job
  already ran, the job runs again for the new files (FQF, then BHG for the group view); never twice for the same files.
- Smoke check WARN when a test/prod run loads no new source files.
- Supply chain: GitHub actions pinned to commit hashes, pip packages to exact versions, checked by `ci/checks.py`;
  Dependabot (`.github/dependabot.yml`) proposes action updates weekly; CodeQL code scanning on.
- `checks/t29_role_access` reads its expectations from the access matrix (`src/lh/access.py`).
- Keyed token masks in test/prod (ADR 0010): catalog `lh_vault` holds a random key and the token function, readable
  only by the job account; readers still get tokens through the masks but can no longer rebuild ids by guessing.
  One-time setup `setup_once/notebook/04_vault_setup`; checked by `t15_masks_applied`.
- `SECURITY.md`: how to report a security problem (private vulnerability reporting).
- Databricks Asset Bundle: `databricks.yml` (test and prod jobs) generated from `config/jobs.yml` by
  `python ci/bundle.py --write`; CI fails if it is out of date and validates it against the schema of a pinned
  Databricks CLI (ADR 0011). Jobs are still deployed by our own deployer.
- Bronze lists the landing folders level by level in parallel and reads file contents only when there are files
  (prod listing with 0 files took about 2.5 min); each run prints how long the listing took.
- The token vault is part of the regular access checks: `02_verify_setup` (grants exactly as planned, one schema per
  job account, key present) and `t29_role_access` (no working role reads the key or calls the token function).
### Fixed
- `ci/flow.py` asks GitHub up to 3 times (busy, network, merge not linked yet) before mailing a deploy as a promotion.
- `01_grant_access` prints job-account names, never their application ids.

## 2026-10-23 - go-live and real-time stream
### Added
- 5.13 go-live: schedules on (prod FQF 03:00, BHG 04:00; test 05:00, 06:00 IST), simulator 00:01 with a 01:01 safety run.
- 5.14 real-time payment events (FQF): Kafka -> Bronze -> Silver (watermark, de-duplication) -> Gold failure windows;
  velocity alert by mail; dashboard page "Payment events"; Gold customer reference masked in test/prod.
- README section "Go-live: schedule and operations".
### Fixed
- Failed deploys mail the fixers and Management only, never the Business Manager.
- Prod alerts moved after the prod jobs (04:45 to 20:45 IST); test alerts daily at 07:05 IST.
- Audit-row timestamps use timezone-aware UTC.

## 2026-10-22 - controlled refresh and observability
### Added
- 5.11 controlled refresh prod -> test and test -> dev: people sampled by keyed hash, personal values faked, ids re-keyed.
- 5.12 alerts (refused files, Silver rebuild, quarantine spike, new source column, merge backlog, over-limit) and the
  Monday digest, each finding mailed once.
### Fixed
- Dev roles get MANAGE on their dev catalog, so any of them can run the whole dev job.

## 2026-10-21 - first prod release
### Added
- Promotion test -> prod with Business Manager approval; prod job accounts; emergency hotfix path with back-merge.

## 2026-10-14 to 2026-10-18 - promotion and safety
### Added
- Gold rewritten as one SQL file per table; CI deploys as service principal; business notices; role access check;
  new source columns flow through with a backfill; single-table runs.
### Security
- Commit history cleaned of two early commit-metadata email addresses; admin token moved behind an approval.

## 2026-09-27 to 2026-10-13 - foundation
### Added
- Environments, catalogs, access matrix, synthetic data simulator, Bronze, Silver (SCD2, quarantine, reconciliation,
  OCR), Gold, group consolidation, masks and row filter, BI views and dashboards, jobs as code.
