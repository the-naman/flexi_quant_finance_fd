# Operations runbook

How the lakehouse of Bio Health Group (BHG, parent) and Flexi Quant Finance (FQF, acquired) is run day to day, and
what to do when something goes wrong. Same file in both repos. Times are IST. No names, addresses or secrets here:
people are named by role, mail addresses live only in GitHub secrets and secret scopes. Disaster recovery (losing a
table, a checkpoint, a secret or the workspace) is in `docs/disaster_recovery.md`.

## 1. Roles
| Role | Group | Does |
|---|---|---|
| Developer, Team Lead | `lh_developer`, `lh_teamlead` | build in dev (own dev job), fix failures, open pull requests |
| Manager | `lh_manager` | runs and repairs test jobs (MANAGE in test), decides look-alike pairs |
| Management | `lh_management` | platform admin: prod repairs, grants, job owners, secret scopes; never writes data |
| Business Manager | `lh_bizmanager` | reads prod dashboards (masked, own hospitals only) |
| Job accounts | `sp_<code>_<env>` | run the test/prod jobs; the only writers in test and prod |
| CI accounts | `sp_lh_deploy`, `sp_lh_notices` | deploy jobs after a merge; read health views for notices and alerts |

## 2. The day (IST)
| Time | What | Check |
|---|---|---|
| 00:01 | simulator writes yesterday's source files, started on time by the VPS timer `lh-tick` (30a, section 7); GitHub's own 00:01/01:01 runs stay as a late fallback that writes nothing once the day is written | Actions -> simulator: run "simulator timer" green (simulate + chain) |
| 03:00 / 04:00 | prod daily job FQF, then BHG (group view reads FQF Gold) | smoke `t00` at the end of the run |
| 05:00 / 06:00 | test daily job FQF, then BHG | smoke `t00` |
| 03:41-19:41 / 2 h | business notices (figures delayed, up to date again, FQF merged) | sent once each |
| 04:53-20:53 / 2 h | prod data alerts; 07:07 test alerts, to the Developer only (30a) (both started on time by the VPS timer `lh-tick`, section 7); Monday 09:17 digest; 20:49 dev activity | sent once each; Actions -> alerts: runs "alerts timer prod" green |
| 06:34-20:34 / 2 h | producer sends payment events to Kafka (test, prod), started by the VPS timer `lh-tick` (section 7); the planted failure burst only in the 08:34 and 16:34 sends (30a) | Actions -> stream: runs "stream timer" green; each stream run has rows |
| 07:30-21:30 / 2 h | `lh_fqf_prod_stream`; test 08:50, 14:50, 20:50 | stream health alert |

Morning check (5 minutes, Developer): mailbox (failures, alerts, notices); Jobs -> the four test/prod daily runs green;
dashboard `data_health_<env>`: freshness 0-1 day behind, no open quarantine growth; Actions: no red scheduled run.

## 3. When something goes wrong
Start with the mail: every automatic mail names what failed. Fix in dev, move the fix by pull request; never edit
test or prod by hand. A prod problem that cannot wait uses the hotfix path (README "Emergency hotfix").

| Signal | First look | Usual fix | Who |
|---|---|---|---|
| Databricks mail "task failed" (test/prod) | Jobs -> the run -> failed task output | transient (timeout, cluster, network): Repair run. Code or data: fix in dev, promote (or hotfix) | fixers; repair: Manager (test), Management (prod) |
| Silver checkpoint failed | task `silver_rebuild` ran on its own (Silver rebuilt from Bronze) | if the rebuild passed: nothing; if it failed: read its output, fix in dev | fixers |
| Tables waiting (32a) | alert "Tables waiting": a Silver table could not use an outside service (today only the deposit-slip OCR, `ai_parse_document`) | nothing to repair in code: the table catches up by itself on the first run after the service returns; if it waits for days, check the model access of the workspace (Databricks account verification) | fixers |
| Notice "figures are delayed" | the last prod run (failed, stuck over 3 h, or none for 26 h) | repair or start the run; the "up to date again" notice follows by itself | Management |
| Alert "files refused by Bronze" | file name and reason in the mail; file in `bronze/rejected/` | ask the source for a corrected file and put it into `landing/`; the next run loads it | Developer |
| Alert "quarantine spike" | dashboard data_health, view `v_health_quarantine` (table, rule, count) | source data problem: tell the source owner; rule problem: fix the rule in dev | Developer, Team Lead |
| Alert "new source columns" | `v_health_rescued` (column names only) | to use it: add to `from_rescued` in `config/silver.yml` by pull request; else ignore | Team Lead |
| Alert "group merge waiting" (BHG) | FQF daily run of that env | run FQF, then BHG task `group` (Repair run) | Management (prod) |
| Alert "over-limit customers" (BHG) | dashboard group_overview, `v_group_exposure` | business information, no technical action | Manager |
| Red alert "failed-payment velocity" (FQF, always its own mail) | `v_fqf_payment_alerts` (customer reference is a token) | business follow-up of that customer | Manager |
| 33a: failed payments in the group view (BHG `group_overview`, tile "Failed loan payments by city, last 7 days") | `v_group_payment_risk`; `checks/t34_group_payments` | built in the nightly BHG run (prod 04:00, test 06:00 IST; up to that night, not live). Empty = no matched failures yet (dev, or no event since 33a); t34 "no FQF customer" = old `SC...` events, customers not loaded yet in that env, or removed after the event, all expected. t00 WARN "nobody matched" = check the rule in `config/stream.yml` is the same in both repos | Developer |
| Alert "payment stream health" (FQF) | Jobs -> `lh_fqf_<env>_stream`; Actions -> stream | no finished run: repair the job, check the Kafka login (scope `lh_<env>`); no events: are there "stream timer" runs every 2 h (no: section 7, VPS timer), then the producer run and the topic; many left out: look at broken/late rows in Bronze | Developer |
| GitHub mail "Deploy FAILED" | Actions -> deploy -> the log | new job: "only workspace admins can change the owner": Management sets the job account Is Owner and `sp_lh_deploy` Can Manage, then Re-run all jobs. Else fix and re-run | Management, fixers |
| Smoke WARN "this run loaded new source files" (0 files) | Actions -> simulator: did it run before the job? | GitHub started the simulator late; its chain job (`ci/chain.py`) starts the daily job again (FQF, then BHG) once the files are written. If the simulator did not run at all: run it by hand (env test/prod); the chain follows | Developer |
| GitHub mail "Monitoring stopped / still down" (watchdog, alerts or notices) | Actions -> alerts or notices -> the failed run | usually Databricks paused after days without a sign-in or the warehouse stopped: sign in, start the SQL warehouse, Re-run all jobs; "Monitoring back" follows by itself. Else read the failed step | Developer; Management if the workspace needs an admin |
| A GitHub check hangs or a scheduled run is missing | Actions -> the run | Re-run all jobs; run the workflow by hand (simulator, alerts, stream) | Developer |
| Dashboard empty or old | task `publish` of the last run; `checks/t27_bi_publish` | repair the run from `bi_views` | Developer |
| Someone cannot see or do something | `checks/t29_role_access` as that person | `setup_once/notebook/01_grant_access` preview, then apply (Management); verify with `02_verify_setup` | Management |

Repairs are safe to repeat: every load is idempotent (Bronze files move to `processed/` once loaded, Silver merges by
key, Gold is rebuilt in full, stream steps resume from their checkpoints, every alert or notice is sent once).

## 4. Changes
- Normal: `<code>_dev` -> pull request -> `<code>_test` -> pull request -> `<code>_prod`. Checks (lint, tests, shared-file
  guard, job config) run on every pull request; an environment reviewer approves; the deploy and `t28_jobs` follow by
  themselves. Change shared code in both repos before promoting (the drift guard fails otherwise).
- New Gold column or BI view: describe it in `config/dictionary.yml` in the same pull request.
- Hotfix: README "Emergency hotfix"; the back-merge pull request brings the fix to dev.
- Workflow files (`.github/workflows/`) are uploaded by the repo owner (role credentials have no workflow scope).
- While GitHub keeps the role accounts flagged (support tickets open), their pull requests are hidden and start no
  workflow: the-naman opens every pull request and names who prepared it (template). Role accounts still push to dev.
- A shared file that only the owner can upload (a workflow): upload it to both repos before opening the pull request;
  if the drift guard ran in between, use Re-run failed jobs once both repos have it.
- Supply chain: actions are pinned to commit hashes and pip packages to exact versions (`ci/checks.py` fails otherwise);
  Dependabot opens weekly pull requests for newer actions; review, merge into dev and promote as usual. CodeQL scans
  every pull request and push (GitHub Settings -> Code security); its findings are under Security -> Code scanning.
- Job config changed (`config/jobs.yml`, `config/stream.yml`)? Run `python ci/bundle.py --write` and commit
  `databricks.yml` in the same pull request; CI fails otherwise (ADR 0011).
- Token key (ADR 0010): never read, print, copy or replace `lh_vault.<code>_<env>.mask_key`; a new key changes every
  token in that environment. Nobody but the job account gets grants on `lh_vault` (`04_vault_setup` verifies it).

## 5. Routine maintenance
| When | Task | How |
|---|---|---|
| Daily | morning check (section 2) | Developer |
| Monday | read the weekly digest | all |
| Monthly, 1st week | `setup_once/notebook/02_verify_setup` in both repos | Management: 0 FAIL |
| Monthly | `checks/t29_role_access` per role | each person |
| Every 3 days (e.g. Mon, Thu, Sun) | 28b: sign in to Databricks with the workspace owner account (the one that signed up for Free Edition); open SQL Warehouses and check it is Running. Free Edition pauses after a few days without a sign-in (29 Oct - 2 Nov: 4 silent days); job runs do not count as activity | workspace owner (Management) |
| 20 Dec 2026 | rotation day: Git credential `lh_deploy_git_read` (expires 20 Dec), role GitHub tokens (90 days); check the expiry of the CI client secrets | replace in GitHub secrets / Git credentials; then one deploy per env |
| 16 Jan 2027 | admin token in environment `bhg_admin` expires | new Management token, then setup-secret-scopes run |
| On a leak or a leaver | rotate the affected secret at once | `docs/disaster_recovery.md` section 3 |

## 6. Useful checks
`t00_job_smoke` (end of every run), `t28_jobs` (jobs = config), `t29_role_access` (access per person),
`t15_masks_applied`, `t26_bi_views`, `t31_refresh`, `t32_stream` (FQF), `t33_dictionary`, `t34_group_payments` (BHG),
`setup_once/notebook/02_verify_setup`.
Alerts by hand: Actions -> alerts -> env, what, mode dry-run (prints, sends nothing).

Note: GitHub's free scheduler may start scheduled workflows late or skip runs at busy times (seen 24 Oct 2026: simulator 3 h late, notices about every 6 h instead of 2 h; 11-12 Nov: 3 of 16 producer runs and 4 of 18 prod alert checks). Alerts and notices are sent once whenever they run, and the simulator chain restores the order source files -> daily job. The producer cannot wait (a stream run with no events is lost), so it and the alerts are started on time by the VPS timer (section 7).

## 7. VPS timer `lh-tick` (29a, simulator added in 30a)
GitHub's scheduler skipped most producer and alert runs (and started the nightly simulator 4-7.5 h late), so the portfolio VPS starts them on time with GitHub's
"Run workflow" call (workflow_dispatch, input `timed=true`). A timed run behaves exactly like a scheduled run: stream
sends to test and prod for real; alerts sends for real and runs the watchdog. GitHub's own schedules stay as the
fallback: a late scheduled stream run skips its send when a timer run started in the last 125 minutes (gate job), and a
second alerts run sends nothing new (each finding once).

| Timer (IST) | Starts | Run name in Actions |
|---|---|---|
| 06:34, 08:34 ... 20:34 | FQF `stream.yml` (test and prod) | `stream timer` |
| 04:53, 06:53 ... 20:53 | `alerts.yml`, env prod, both repos | `alerts timer prod` |
| 07:07 | `alerts.yml`, env test, both repos | `alerts timer test` |
| 00:01 | `simulator.yml` (test and prod), both repos | `simulator timer` |
| right after each `alerts timer prod` (04:53 ... 20:53) | `notices.yml`, env prod, both repos (started by the alerts run itself, 31a) | `notices timer prod` |
| Monday 08:53 | weekly digest, inside that `alerts timer prod` run (31a) | `alerts timer prod` |

31a: the business notices (figures delayed, up to date again, group merge) and the Monday digest were still left to
GitHub's scheduler and came hours late (8 Dec 2026: merge notice at 13:07 instead of about 05:00; 7 Dec digest at
19:45 instead of 09:17). Nothing changed on the VPS: the timed alerts run starts `notices.yml` with the workflow's own
token (`actions: write` in alerts.yml) and sends the digest in its Monday 08:53 run. GitHub's schedules stay as the
fallback: the notices gate job skips a scheduled run when a `notices timer prod` run started in the last 125 minutes,
and every notice and digest is sent once (`ops.notice_log`). If starting `notices.yml` fails, the alerts run stays
green (warning in its log) and the schedule covers it.

- On the VPS: `/usr/local/bin/lh-tick`, units `lh-tick@.service` and `lh-tick-*.timer` in `/etc/systemd/system/`,
  token in `/etc/lh-tick/token.env` (root only, mode 600). The service runs as a throw-away system user with no home
  and no write access; the token is never in a command line or a log.
- Token: GitHub fine-grained token `lh-tick`, owner the-naman, only these two repositories, permission Actions: read
  and write (Metadata: read is added by GitHub). Nothing else. No expiration (owner's choice): delete and replace it
  at once if it might have leaked.
- Checks: `systemctl list-timers 'lh-tick*'` (next and last run); `journalctl -u 'lh-tick@*' -n 30 --no-pager`
  (one line per started workflow, or the error); `sudo lh-tick check` (token can see both repos, starts nothing).
- Timer missing a run (VPS down or restarted): the GitHub schedule still runs, late. Fix the VPS, nothing else.
- New token: create it as above, put it into `/etc/lh-tick/token.env` (`GH_TOKEN=...`), run `sudo lh-tick check`,
  then delete the old token on GitHub. No restart is needed: every run reads the file again.
