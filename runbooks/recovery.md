# Recovery runbook

For whoever is on call when a Kloud Kart history job fails. You do not need to know the code.

**Readers are safe while you work.** Jobs build new data in a hidden draft and publish it only after every check passes. A failed job normally leaves yesterday's figures in place, so there is no need to rush.

Run every command from the `Resources/` folder. If it says the service is not running, start it with `docker compose up -d spark`.

## Start here

```bash
docker compose exec -T spark spark-submit /home/jovyan/work/jobs/recover.py status 2>/dev/null
```

This takes about 30 seconds and changes nothing.

| What status says | What it means | Go to |
|---|---|---|
| `nothing needs attention` | The last run finished, or stopped and was cleaned up | Nothing to do. If you expected new figures, check that the newest run says `published` |
| `did not finish, readers saw none of it` | The job is still running, or it died before publishing | [Recover a failed run](#recover-a-failed-run) |
| `did not finish and changed what readers see` | The job died while publishing, so some tables are new and others old | [Recover a half-published run](#recover-a-half-published-run), now |
| `purchase events but ... order lines` | Events and orders do not match each other | [Roll back](#roll-back-to-a-known-good-version) |
| `has leftovers` only | A stopped run left its draft behind | Read why it stopped, then [clean up](#recover-a-failed-run) from step 3 |

## Did a run finish?

Each run in the status list ends in one word:

- **published**: it finished, every check passed, and readers see its result.
- **stopped**: a check failed and nothing was published. The reason is in the run log.
- **started**: it is still running, or it was killed.
- **abandoned**: it was killed and has been cleaned up.

To read the reason a run stopped, or find older runs:

```bash
docker compose exec -T -w /tmp spark spark-sql -e "
  SELECT logged_at, run_id, status, detail FROM lake.curated.run_log
  ORDER BY logged_at DESC LIMIT 20" 2>/dev/null
```

## Recover a failed run

1. **Make sure the job is dead.** Closing a terminal does not always stop a job.

   ```bash
   docker compose exec -T spark pgrep -af 'jobs/.*\.py'
   ```

   No output means nothing is running. If a job is listed and still working, let it finish.

2. **Record what readers could see,** before changing anything. You will need it for the post-mortem. Use `order_lines` in place of `events` for the orders.

   ```bash
   docker compose exec -T -w /tmp spark spark-sql -e "
     SELECT made_current_at, snapshot_id FROM lake.curated.events.history
     ORDER BY made_current_at DESC LIMIT 5;
     SELECT name, type, snapshot_id FROM lake.curated.events.refs" 2>/dev/null
   ```

   The first list shows every version readers have been given, and when. If its newest time is before the failed run started, readers saw nothing of that run. In the second list, `main` is what readers see and `draft` is the unpublished work.

3. **Remove the leftovers.** This drops the draft, its unpublished versions and any half-written files. Published versions and the audit tags stay.

   ```bash
   docker compose exec -T spark spark-submit /home/jovyan/work/jobs/recover.py clean 2>/dev/null
   ```

4. **Free the temporary disk space** a killed job leaves. Skip this if anyone has a Spark notebook open, because it would break their session.

   ```bash
   docker compose exec -T spark bash -c 'rm -rf /tmp/blockmgr-* /tmp/spark-*'
   ```

5. **Run the same job again.** Running a job twice gives the same result as running it once. The full rebuild takes about 14 minutes.

   ```bash
   docker compose exec -T spark spark-submit /home/jovyan/work/jobs/rebuild_history.py --data /home/jovyan/data/history
   ```

6. **Confirm.** Every check must end in `ok`, the last line must say `published`, and status must say `nothing needs attention`. Then refresh the promotion table, which takes about two minutes:

   ```bash
   docker compose exec -T spark spark-submit /home/jovyan/work/jobs/build_promotions.py
   ```

## Recover a half-published run

Readers may be seeing new orders beside old events. Tell Adwoa not to use the figures until you are done.

- **If you trust the new data,** run the same job again (step 5 above), then clean up.
- **If you do not, or need the old figures back quickly,** [roll back](#roll-back-to-a-known-good-version) to the last published run, then clean up.

`clean` refuses to run until you have done one of these.

## Re-run one month safely

```bash
docker compose exec -T spark spark-submit /home/jovyan/work/jobs/reprocess_month.py --data /home/jovyan/data/history --month 2026-03
```

It takes about two and a half minutes. Only that month is replaced, and the job checks that every other month kept its row count before it publishes. Run one job at a time, because they share the same draft. Then run `build_promotions.py`, as in step 6.

## Re-run the change to the table layout

`evolve_tables.py` adds Finance's reasons to the order lines and moves the last 90 days of events to the layout split by category ([ADR-006](../decisions/ADR-006-add-the-reason-and-split-recent-events-by-category.md)). If it stops part-way, run it again. It takes about four minutes and does only what is still missing:

```bash
docker compose exec -T spark spark-submit /home/jovyan/work/jobs/evolve_tables.py --data /home/jovyan/data/history
```

The last line must say `published`. A rollback to a run from before this change leaves the reasons empty, so run it again afterwards. A full rebuild fills them in by itself.

## Roll back to a known-good version

Use this when a run was published but its figures are wrong. It moves orders, events, products, promotions and rejected rows back together, so they always match.

1. Pick a run marked `published` from the status list or the run log, from before the problem.
2. Go back to it. This takes under a minute and deletes nothing:

   ```bash
   docker compose exec -T spark spark-submit /home/jovyan/work/jobs/recover.py rollback --to-run rebuild-20261216T190503Z
   ```

3. Run `status`, then `build_promotions.py`, because the promotion table is not rolled back.

To undo a rollback, roll back to the newer run. After maintenance, only the last three published runs can be reached. If the command says a version no longer exists, it has been removed: run the full rebuild instead.

**The audit tags do not move.** `before_corrections` and `after_corrections` describe the last full rebuild. After going back past a rebuild, run the rebuild again before giving an auditor those figures.

## Maintain the tables

Run this weekly, or after several runs, when no other job is running. It takes a few minutes:

```bash
docker compose exec -T spark spark-submit /home/jovyan/work/jobs/maintain_tables.py
```

It merges small files, removes table versions that the last three published runs and the audit tags do not need, and deletes unused files more than a day old. Younger unused files are left, in case a job is still writing them. It refuses to start if a run is unfinished or a draft is open: deal with those first, as above. To keep more runs within reach of a rollback, add `--keep-runs 5`.

## A job stopped because the data changed

The message names the file and the problem, for example:

```text
orders/export_date=2026-11-02/part-00000.parquet: column unit_price is new
orders/export_date=2026-11-02/part-00000.parquet: column unit_price_ghs is missing
```

Nothing was published, and readers still have the last good figures.

1. **Do not edit, move or delete the export.** It is evidence.
2. **Ask whoever owns the export** what changed, from which date, and whether the meaning or unit changed too. `typical price is 100.00 times the catalogue price` means cedis were sent as pesewas.
3. **If it was a mistake,** ask them for a corrected export.
4. **If it is permanent,** a developer adds the new layout beside the old one, starting from its first date. `TEXT_CUSTOMER_EXPORTS_FROM` in `work/jobs/kloudkart/sources.py` shows how an earlier change was handled. The layouts are in `schemas.py`, and `contract.py` decides which one a file must match.
5. **Try it away from the real tables** by adding `--namespace trial` to the rebuild command. When every check says `ok`, run it without.
6. **Clean up** the stopped run with step 3 of [Recover a failed run](#recover-a-failed-run).

**What the checks cannot see:** a column that keeps its name, type and normal range but changes meaning, such as a discount sent as a percentage instead of an amount. If promotion revenue moves without a reason, suspect this and roll back.

## After every incident

Write a blameless post-mortem in `postmortems/` within a day, and correct this runbook where it was wrong or slow.

## Rehearsed

On 17 December 2026 these steps were rehearsed on the `trial` tables, with a 2% copy of the data. The output is in `work/evidence/recovery_rehearsal.txt`.

- **A rebuild killed while writing events:** readers kept the previous version. Cleaning up and running it again gave identical content, compared on every column of every row.
- **A rollback:** it took 17 seconds.
- **A renamed column, a changed type and a changed unit:** each one stopped the job before anything was published.
- **A half-published run:** tested only by simulating the failure in the automated tests, not with a real kill.

Cleaning up after a killed job has not been timed on the full tables.
