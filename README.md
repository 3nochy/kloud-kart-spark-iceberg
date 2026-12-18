# Kloud Kart promotion history

Kloud Kart's analyst, Adwoa, has a Pandas report of what every promotion did, but it runs out of memory on her laptop at 3% of the two-year history. This project replaces it with PySpark batch jobs that clean 108 million shopper events and 5.3 million order lines into Apache Iceberg tables, apply Finance's corrections with an audit trail, and compare every promotion with comparable ordinary days. It also answers whether Kloud Kart needs a cluster for this, at today's volume and at three times it, by measuring a single-machine alternative.

## What Nana asked for, and where it is answered

Nana Adjei runs Kloud Kart and has to set next quarter's promotion budget. She asked for:

| Request | Where it is answered |
|---|---|
| A curated, queryable history of every shopper event and order line | `lake.curated.events` and `lake.curated.order_lines`; every removed row is accounted for in [data_findings.md](data_findings.md) |
| For every promotion: views, cart adds, purchases, orders and revenue net of discount, against comparable ordinary days | `lake.curated.promotion_performance`, rules in [ADR-002](decisions/ADR-002-compare-promotions-with-the-same-hours-on-nearby-weeks.md) |
| Finance's corrections applied, with before and after figures for an auditor | Tags `before_corrections` and `after_corrections` on the order lines, [ADR-001](decisions/ADR-001-keep-newest-copy-and-merge-corrections.md) |
| A full rebuild under 20 minutes, and one month under 3 minutes without touching the others | Met: 15 min 12 s and 169 s at worst, [runtime_report.md](runtime_report.md) |
| Whether a cluster is needed today and at triple the volume, and the cheaper alternative | Not needed, [ADR-005](decisions/ADR-005-run-on-one-machine-not-a-cluster.md) |
| Later: Adwoa's questions by day and category over the last 90 days, and a reason on every corrected line | Applied to the existing tables, [ADR-006](decisions/ADR-006-add-the-reason-and-split-recent-events-by-category.md) |

## Prerequisites

- Docker Desktop, or Docker Engine with Compose v2.
- About 8 GB of free memory and 12 GB of free disk, as the lab's setup guide in `Resources/README.md` asks.
- The containers pin Spark to 4 CPUs and 6 GB, and the analyst's laptop to 2 CPUs and 2 GB. Every measurement here was taken within those limits.

## Set up

All commands run from the `Resources` folder.

```bash
cd Resources
cp .env.example .env
```

In `.env`, set `COHORT` to your cohort name, `JUPYTER_TOKEN` to a long random string of your own, and `WORK_DIR=../work`, so the containers see this repository's `work` folder. `.env` is ignored by git and must never be committed.

```bash
docker compose up -d
docker compose exec spark bash -c 'python /home/jovyan/tools/generate_history.py --cohort "$COHORT" --out /home/jovyan/data/dev --scale 0.02'
docker compose exec spark bash -c 'python /home/jovyan/tools/generate_history.py --cohort "$COHORT" --out /home/jovyan/data/history'
```

The full history takes 20 to 40 minutes to generate. Every number in this repository comes from the cohort `cohort_1`: the history at full scale, and the `dev` copy at scale 0.02.

The raw exports are never changed. Their checksums were taken before any work began (commit `1660a02`), by running `find . -type f | LC_ALL=C sort | xargs -d "\n" sha256sum > /home/jovyan/work/evidence/raw_history.sha256` inside `/home/jovyan/data/history`. To confirm they still match:

```bash
docker compose exec spark bash -c 'cd /home/jovyan/data/history && sha256sum --quiet -c /home/jovyan/work/evidence/raw_history.sha256 && echo unchanged'
```

## Security and data

- **Ports:** JupyterLab (8888), the Spark UI (4040, 4041) and the history server (18080) are bound to `127.0.0.1` in `Resources/docker-compose.yml`, so only this computer can reach them. JupyterLab will not start without `JUPYTER_TOKEN`, which lives only in the git-ignored `.env`.
- **Customer data:** the exports are generated from the cohort name, not taken from real shoppers. They identify a customer only by a number and a city, with no names, emails or phone numbers. A few customer numbers appear in the findings, such as 100001, the wholesale-like buyer. No raw export or table file is committed: `.gitignore` excludes every Parquet file.

## Run the pipeline

| Step | Command | Time |
|---|---|---|
| Rebuild every curated table from the exports | `docker compose exec spark spark-submit /home/jovyan/work/jobs/rebuild_history.py --data /home/jovyan/data/history` | About 15 min |
| Build the promotion table | `docker compose exec spark spark-submit /home/jovyan/work/jobs/build_promotions.py` | About 2 min |
| Reprocess one month only | `docker compose exec spark spark-submit /home/jovyan/work/jobs/reprocess_month.py --data /home/jovyan/data/history --month 2026-03` | About 2.5 min |
| Maintain the tables | `docker compose exec spark spark-submit /home/jovyan/work/jobs/maintain_tables.py` | About 1.5 min |
| Check whether runs finished, clean up or roll back | `docker compose exec spark spark-submit /home/jovyan/work/jobs/recover.py status` | Under 1 min |
| Apply the mid-lab changes to tables built before them | `docker compose exec spark spark-submit /home/jovyan/work/jobs/evolve_tables.py --data /home/jovyan/data/history` | About 4 min |

Run the promotion table after a rebuild or a month run. The jobs do not enforce this order, but `recover.py status` lists when each table was last published, so a promotion table older than the events shows there. `evolve_tables.py` is needed only once on old tables. A new rebuild applies the same changes itself. Add `--namespace trial` to any job to work on a separate copy, for example with the small `dev` export.

Every job exits with 0 when it published and 1 when a check stopped it. Nothing is published until every check has passed. [runbooks/recovery.md](runbooks/recovery.md) explains what to do when a job stops.

## Test

```bash
docker compose exec spark bash /home/jovyan/work/tests/run.sh -q
```

126 tests, 11 to 25 minutes depending on the machine's load (`work/evidence/test_summary.txt`). `run.sh` installs the one test dependency, pytest 9.2.0, pinned in `work/requirements-dev.txt`, so the first run needs a network connection. They build small exports of their own and cover cleaning, the data checks, rebuilds, month runs, corrections, promotions, recovery, the mid-lab changes and maintenance.

## How it works

1. **Check the exports.** Every source file is read with an explicit schema, and each file's columns are checked against what is expected before any rows are read (`work/jobs/kloudkart/contract.py`). A renamed or retyped column stops the run and is named in the error. Prices in the wrong unit are caught by the price check in step 3.
2. **Clean into a draft.** Copies are removed, app orders recorded an hour late are corrected, the event names of the old and new platforms are made the same, and Finance's corrections are merged (`cleaning.py`, `corrections.py`). Only built-in Spark functions are used on these rows. The new rows go to a draft branch that readers cannot see.
3. **Check the draft.** Row rules and price checks run on the cleaned data, and every raw row is reconciled with the published rows and the reasons for the difference (`reconcile.py`). Every check and its result is kept in `lake.curated.reconciliation`.
4. **Publish.** Readers move to the new version in one step. The run log, `lake.curated.run_log`, records when each run started and whether it published, so a run that stopped part-way is easy to find.

Errors from the checks are caught in one place, `run_command` in `work/jobs/kloudkart/runs.py`, which logs them and sets the exit code. Anything else stops the job with Python's own error and leaves the draft unpublished.

## Results in brief

- **The analyst's script fails at 3% of the history.** Its 2 GB container is killed for running out of memory at scale 0.03. The same report in Spark covers the full history in about 85 s.
- **Both time targets are met.** A full rebuild takes 15 min 12 s, against 20 minutes. The slowest of the measured month runs took 169 s, against 3 minutes. Moving the events between tasks once instead of twice cut the first rebuild from 23 min 21 s. Changing Spark's settings alone saved at most 7 seconds.
- **Every raw row is accounted for.** 107,923,388 raw events become 107,493,893 curated ones and 5,310,290 raw order lines become 5,089,479. The differences are copies: 107,923,388 − 429,495 resent events = 107,493,893, and 5,310,290 − 220,811 repeated order lines = 5,089,479. Each check is kept in `lake.curated.reconciliation`. Finance's 1,884 corrections all apply to one promotion, FS2603A in March 2026, whose revenue was 14.1% too high before them.
- **No cluster is needed, today or at triple the volume.** DuckDB, a free single-machine tool, cleaned the tripled history on 2 CPUs and 2 GB in 23 min 39 s (one run), and on 4 CPUs and 6 GB in 14 to 27 minutes (three runs). At triple the volume, today's Spark pipeline misses both targets: a rebuild took 34 min 8 s (one run) and the slowest of three month runs 254 s. Before volume triples, the machine needs to be faster, or the heavy cleaning should move to DuckDB.

## Design decisions

- [ADR-001](decisions/ADR-001-keep-newest-copy-and-merge-corrections.md): keep the newest copy of each order line, and merge Finance's corrections with tagged versions before and after.
- [ADR-002](decisions/ADR-002-compare-promotions-with-the-same-hours-on-nearby-weeks.md): compare each promotion with the same hours on the same weekday in the four weeks either side.
- [ADR-003](decisions/ADR-003-store-events-by-month-in-three-sorted-files.md): store events by month, in three files sorted by time, compressed with zstd.
- [ADR-004](decisions/ADR-004-give-each-task-ten-days-of-events.md): give each task ten days of events, so the events move between tasks only once.
- [ADR-005](decisions/ADR-005-run-on-one-machine-not-a-cluster.md): run on one machine, not a cluster, today and at three times the volume.
- [ADR-006](decisions/ADR-006-add-the-reason-and-split-recent-events-by-category.md): add Finance's reason and split events by category, on the existing tables.

## Improvement beyond the brief: the break-even margin

The promotion table shows how much extra each sale sold, but not whether it made money, because the exports hold no product costs. Each promotion now has a break-even margin: the lowest profit margin at which its extra sales paid for its extra discount. Nana can compare it with the margins she knows. [improvement.md](improvement.md) explains it and what it found.

## Project layout

```text
client_memo.md            one-page memo to Nana
data_findings.md          problems found in the exports, with counts
improvement.md            the break-even margin
runtime_report.md         measurements: Pandas failure, tuning, layouts, one machine or a cluster
decisions/                ADR-001 to ADR-006
runbooks/recovery.md      how to recover from a failed or wrong run
Resources/                the lab's environment, generator and the analyst's script, unchanged;
                          spark-defaults.conf puts the tables in /home/jovyan/lake/warehouse
work/
  jobs/                   the batch jobs
    kloudkart/            code the jobs share
  tests/                  pytest suite and its small exports
  profiling/              scripts behind data_findings.md
  benchmarks/             scripts behind runtime_report.md and ADR-003, ADR-005, ADR-006
  evidence/               saved outputs of every run quoted in the documents
  requirements-dev.txt    test dependency, pytest 9.2.0
```

`postmortems/` is not in the tree because no incident drill has taken place yet.

## Deliverables

- Data findings: [data_findings.md](data_findings.md)
- Pipeline: [rebuild_history.py](work/jobs/rebuild_history.py), [reprocess_month.py](work/jobs/reprocess_month.py), [build_promotions.py](work/jobs/build_promotions.py), [maintain_tables.py](work/jobs/maintain_tables.py)
- Decision records: [decisions/](decisions/)
- Measurement report: [runtime_report.md](runtime_report.md)
- Memo to Nana: [client_memo.md](client_memo.md)
- Improvement beyond the brief: [improvement.md](improvement.md)
- Recovery runbook: [runbooks/recovery.md](runbooks/recovery.md)
- Post-mortems: one per incident drill, in `postmortems/`. No drill has taken place yet; the drills are unannounced, and each post-mortem is added within a day of its drill.

## Order of work

Oldest first: `1660a02` checksums of the raw exports, `90ba60f` data findings, `3fdfeef` the Pandas baseline, `9e77187` the curated tables, `7e6f136` month runs, `9f2521c` the promotion table, `e92dc7a` recovery, `df9cf57` tuning, `084c831` one machine or a cluster, `6d2646b` the mid-lab changes, `df96792` maintenance, `4b769c2` the break-even margin, `2d7ad2f` the memo.
