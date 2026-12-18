# Operations

How to monitor runs, rerun safely, diagnose failures, and what the failure drill showed.

## Monitoring

![Any bronze row traces back through its landing folder and the batch log to the pipeline run](images/04-lineage.png)

| Question | Where to look |
|---|---|
| Did the run succeed? How long did each step take? | Fabric **Monitor** hub → `pl_run_feeds` (scheduled) or `pl_ingest_feed` (one feed), or `uv run python -m deploy status [--scheduled]` |
| What did a step log? | The notebook run snapshot (the icon next to the activity) |
| Did dbt pass? Which test failed? | The dbt Cloud run linked in the *Transform dbt* output; its trigger names the feed, batch and pipeline run |
| Which batches exist, in what state, from which run? | `SELECT * FROM ctl.batch_log` on the `lh_bronze` SQL endpoint |
| Where did this bronze row come from? | Its `_source_file` (landed file) and `_pipeline_run_id` (Fabric run) |
| What exactly arrived? | `Files/landing/<system>/<feed>/ingest_date=…/batch_id=…/_manifest.json` (bytes, MD5, source fingerprint, run id) |

![The batch control table](images/screens/05-control-table.png)

```bash
uv run python -m deploy status --last 5         # single-feed runs: each activity and its evidence
uv run python -m deploy status --scheduled      # scheduled runs: each feed, then its activities
uv run python -m deploy status --json           # the same runs, activities and evidence as JSON
```

### Schedule

`pl_run_feeds` runs daily. The times, time zone and feeds are in the environment file, and
`deploy` (or `deploy --config-only`) creates or updates the Fabric schedule to match:

```yaml
schedule:
  enabled: true
  daily_at: ["06:00"]
  time_zone: AUS Eastern Standard Time
  feeds: [jaffle_customers, jaffle_orders, northwind_customers, northwind_orders]
```

A scheduled run of unchanged sources is cheap: each feed is fingerprinted, found already loaded,
and skipped, and dbt only runs after a new batch. Set `enabled: false` and redeploy to pause it.

### Failure alert

When any feed in a `pl_run_feeds` run fails, the pipeline emails the run id and where to look:

```
Each feed ──On fail──▶ Alert on failure (Office 365 Outlook) ──On completion──▶ Fail run
```

**Fail run** matters. Fabric marks a run as Succeeded when a failure path handles the error, so
without it the run would look green in the Monitor hub once the email had gone out. Fail run keeps
the run Failed, even if the email couldn't be sent.

Setup, once per environment:

1. In the Fabric UI, create an **Office 365 Outlook** connection: add an Office 365 Outlook activity
   to any pipeline, choose **Connection → Browse all**, sign in with the account that sends the
   email, then delete the activity without saving. Copy the connection id from **Settings → Manage
   connections and gateways**.
2. Set `ALERT_EMAIL` (one or more addresses, separated by `;`) and `ALERT_OUTLOOK_CONNECTION_ID`
   in `.env`. The environment file reads them in its `alert:` section, so neither is committed.
3. Run `deploy`. `deploy plan` shows `alert  email 1 recipient(s) when pl_run_feeds fails`.

Leave both values unset and the alert activities aren't deployed. A failed run still fails; it just
doesn't email.

Verified by running `pl_run_feeds` with a feed that doesn't exist: the feed failed after its two
retries, the email arrived, and the run ended Failed.

### Batch states (`ctl.batch_log.status`)

```mermaid
stateDiagram-v2
    [*] --> started: Land batch registers it
    started --> landed: file and manifest written
    landed --> loading: Load bronze starts
    loading --> succeeded: written and verified
    started --> failed
    loading --> failed
    failed --> started: rerun (resumes from what's committed)
    succeeded --> [*]: later runs skip this content
```

`succeeded` means the batch reached bronze. The stages after bronze have their own states in
`ctl.stage_log` (one row per batch and stage: `apply`, `transform`), with inserted, updated,
unchanged, stale and rejected counts for apply, and every check of a source is recorded in
`ctl.source_check`. See [patterns.md](patterns.md#recovery-and-control).

```sql
-- in the lakehouse SQL endpoint or a notebook
select feed, stage, status, attempts, inserted, updated, unchanged, stale, rejected, error
from ctl.stage_log order by started_at desc;

select feed, checked_at, outcome, pending_stages from ctl.source_check order by checked_at desc;

-- watermark and range feeds: the window each batch read, and each watermark feed's checkpoint
select feed, mode, column, lower, upper, batch_id from ctl.extract_window order by recorded_at desc;
select feed, column, value, batch_id, updated_at from ctl.checkpoint;

-- reconciliation (feeds with a reconcile section): each check, then what would need repair
select feed, kind, checked_at, source_count, target_count, mismatches from ctl.reconciliation
order by checked_at desc;
select feed, kind, key, range_from, range_to, source_count, target_count from ctl.repair_candidate
where pipeline_run_id = '<run id>';
```

## Reruns

| Situation | What to do |
|---|---|
| Same source content as a succeeded batch | Nothing. A rerun skips it and writes nothing. |
| Failed while landing or loading bronze | Fix the cause, then rerun the pipeline. The batch resumes from what was committed: landing is reused if its manifest exists, and only this batch's rows are rewritten. |
| **Transform dbt failed** | Published models are unchanged (write-audit-publish); the failed build is in `analytics__audit` to inspect. Fix the model or the data, then rerun the feed (`deploy run --feed <feed>`, or wait for the schedule): *Land batch* sees the failed `transform` stage, returns `resume_downstream`, and only dbt runs again, with nothing extracted or reloaded. A corrected re-delivery also triggers dbt. |
| **Apply records failed** | The current-state table is unchanged (the MERGE is all or nothing). Read the error: a **rejected delivery** (null keys, duplicate keys, a tie on the newest sequence) needs a corrected re-delivery or a change to `match`; a **comparison spec change** needs `compare.on_spec_change: update_all` for one run; **OutOfOrderApply** means an older batch was offered after a newer one. Otherwise rerun the feed: apply resumes for the same batch. |
| Rows quarantined (`quarantined` in the Apply records evidence) | The run succeeded without them. Inspect `<target>_quarantine` for the batch; once the source sends corrected rows, the next delivery applies them. |
| Apply committed but the run failed before recording it | Rerun. The same batch is applied again, every row classifies as unchanged, and the stage is recorded as succeeded. |
| New source content | A new batch, appended. Apply (if configured) and dbt run after it. |
| A watermark feed reports `nothing after the checkpoint` | Nothing new at the source (only the high-water mark was read). Rows committed later with an older value are picked up the next time the high-water mark moves, if they fall inside `extract.overlap`. |
| A watermark batch committed, but the run failed before the checkpoint moved | Rerun. The same window is read, the batch is found applied, and the checkpoint catches up. |
| Re-extract a period (backfill, repair) | Add a feed with `extract.mode: range` and explicit bounds (e.g. [`northwind_orders_repair`](../feeds/northwind_orders_repair.yml)), with `apply.mode: range_replace` to make the target match the source for that range. It never moves a watermark checkpoint. |
| Reconciliation reports differences | Read `ctl.repair_candidate` for the run. A `range_count` period or `missing_in_target` keys: reload the period with a `range_replace` feed. `missing_in_source` keys are delete candidates: confirm with the source owner first. Set `reconcile.fail_on_mismatch: true` to make differences fail the run (and the failure alert fire). |
| Start a watermark feed again from the beginning | Delete its row from `ctl.checkpoint` (a deliberate, manual step). The next run reads everything up to the high-water mark; the row-hash comparison makes the re-read harmless. |

Not handled: two runs of the *same* feed at once. The pipeline's concurrency of 1 prevents it.

**Retries.** *Land batch* and *Load bronze* retry twice, 60 seconds apart. That's the right defence
against transient platform errors such as capacity throttling, and the steps are idempotent. A
deterministic error, such as a schema type change, fails on every retry, so read the first error.
*Apply records* also retries twice: replaying a batch changes nothing that's already applied.
*Transform dbt* doesn't retry; a failed dbt run is resumed by the next pipeline run instead.

## Failure drill

![A bad delivery is stopped by the dbt test; a corrected delivery passes and reconciles](images/08-failure-and-recovery.png)

A deliberate bad delivery, run through the real pipeline end to end. The feed
[`feeds/jaffle_orders_drill.yml`](../feeds/jaffle_orders_drill.yml) re-delivers orders into
`jaffle.orders` from [repo fixtures](../tests/fixtures/drill): **v1** contains order **42 twice**,
and **v2** is the corrected re-delivery.

**What happened, in order:**

| Run | Delivery | Outcome | Caught by |
|---|---|---|---|
| 1 | v1 written with nanosecond timestamps | *Load bronze* failed: `PARQUET_TYPE_ILLEGAL: INT64 (TIMESTAMP(NANOS))` | Spark's reader. The batch is `failed` with the error; bronze is untouched. |
| 2 | v1 with timezone-less timestamps | *Load bronze* failed: `SchemaDriftError: ORDER_DATE: timestamp -> timestamp_ntz` | The bronze schema policy (additive only), which refused a silent type change |
| 3 | v1, types matching the source (INT96) | Bronze loaded 100 rows (99 distinct). *Transform dbt* failed: **`unique_stg_jaffle__orders_order_id` FAIL 1** | dbt's `unique` test, with order 42 as the offending key |
| 4 | v2, corrected | Bronze loaded 99 rows. dbt passed. The pipeline completed in 4 minutes. | — |

**Recovery reconciliation** (bronze against production staging, after run 4):

| Check | Result |
|---|---|
| Bronze | 298 rows across 3 orders batches (append-only history), 99 distinct order ids |
| Staging `analytics.stg_jaffle__orders` | 99 rows, 99 distinct, 0 null ids, all from the corrected batch |
| Source keys missing from staging | 0 |
| Unexpected staging keys | 0 |
| Order 42 | Once, from the corrected delivery |

Runs 1 and 2 weren't planned: the fixture writer used different timestamp encodings from the real
source. They're kept because they show two more protections working. A guard test now requires
fixtures to match the source's physical types.

![The failed run: ingestion succeeded, Transform dbt failed](images/screens/03-fabric-failure.png)

![dbt Cloud: the unique test fails on order 42](images/screens/07b-dbt-test-failure.png)

**Finding: a failing test didn't stop consumers seeing bad data.** After run 3, the production
`analytics.stg_jaffle__orders` showed order 42 twice (100 rows, 99 distinct) until run 4 corrected
it. The pipeline and dbt both reported the failure, but the bad data was already visible.

### Drill 2: write-audit-publish

The fix: the Production job now builds and tests in `analytics__audit` and publishes to
`analytics` only if every test passed ([how it works](dbt.md#write-audit-publish)). The drill was
repeated with new fixtures.

| Run | Delivery | Outcome | Published `analytics.stg_jaffle__orders` |
|---|---|---|---|
| 5 | v3: order 17 twice | Audit failed, publish skipped | **Still showed the duplicate:** 100 rows, 99 distinct |
| 6 | v4: corrected | Passed and published | 99 rows, 99 distinct, now a **table** |
| 7 | v5: order 23 twice | Audit failed, publish skipped | **Unchanged:** 99 rows, 99 distinct, from run 6's batch. The audit schema held the bad build (order 23 twice). |
| 8 | v6: corrected | Passed and published | 99 rows, 99 distinct, from the corrected batch; audit and published match |

Run 5 found the real cause of the first finding. Staging was a **view**, and a view reads bronze
at query time, so the duplicates were visible as soon as *Load bronze* committed, whatever dbt did.
Write-audit-publish can't protect a view. Staging is now published as a **table**, a snapshot that
only an audited build replaces. Run 7 proved it: the bad delivery reached bronze and the audit
schema, but consumers kept the last good data.

**Reproduce it:**

Each pair of fixtures (v1/v2, v3/v4, v5/v6) is a bad delivery and its correction. Every delivery
must have new content: a repeat of an already-loaded file is skipped by design.

```bash
# v1 (the bad delivery) is the feed's default
uv run python -m deploy run --feed jaffle_orders_drill            # expect Transform dbt to fail
# corrected re-delivery
echo "DRILL_ORDERS_URI=<raw URL of tests/fixtures/drill/jaffle_orders_v2_corrected.parquet>" >> .env
uv run python -m deploy deploy --config-only
uv run python -m deploy run --feed jaffle_orders_drill            # expect success
```

### Record-handling drills

Two on-demand lab feeds prove deletes and SCD2 history in Fabric, from small files in
[`tests/fixtures/records/`](../tests/fixtures/records/) (the same outcomes are pinned locally by
`tests/spark/test_record_drills.py`).

| Feed | First run (`v1`) | Second run (`v2`) |
|---|---|---|
| `records_drill_snapshot` (complete snapshot, `deletes: missing_keys`) | 6 customers inserted | customer 7 inserted, 2 updated, 4 unchanged, **6 marked deleted** (missing from the snapshot) |
| `records_drill_history` (`scd2`, tombstones) | 4 versions | the late version of customer 1 is **placed between** its two known versions, customer 2's **tombstone** closes its history, customer 3's replayed row writes nothing |

```bash
uv run python -m deploy run --feed records_drill_snapshot
export RECORDS_SNAPSHOT_URI=https://raw.githubusercontent.com/<owner>/<repo>/main/tests/fixtures/records/customers_v2.parquet
uv run python -m deploy deploy --config-only
uv run python -m deploy verify --feed records_drill_snapshot
```

(and the same with `RECORDS_HISTORY_URI` and `history_v2.parquet`). A CI deploy puts the feeds back
on `v1`; rerunning `v1` after `v2` is a new batch for the snapshot feed (which then deletes 7), so
reset by dropping the drill tables if you want to repeat it from the start.

## Capacity throttling (HTTP 430)

`TooManyRequestsForCapacity` means the capacity had no Spark room when a notebook asked for a
session. It happened when each notebook activity started its own session. The defences:

1. **Shared session.** The notebook activities carry the same `sessionTag`, and deploy turns on
   *high concurrency for pipeline notebooks*, so later steps reuse the first step's session.
2. **Small executor caps** in the Spark environment (`spark.size` in `environments/*.yml`).
3. **Activity retries** on the ingestion steps.

If it persists, check **Monitor** for other running Spark jobs, or use a larger capacity.

## Diagnosing a failed run

1. `uv run python -m deploy status` (or `run`) prints the failing activity's error. In the portal,
   open the run in **Monitor** and select the failed activity.
2. For ingestion steps, open the notebook run snapshot for the traceback and the library's step log.
   For *Transform dbt*, follow the dbt run link in the error.
3. Check `ctl.batch_log` for the batch: `status`, `attempts` and `error` show where ingestion stopped.
4. Fix the cause and rerun the right thing (see [Reruns](#reruns)).
