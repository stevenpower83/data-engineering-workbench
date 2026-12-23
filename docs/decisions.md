# Design decisions

Short records of the main choices: the context, what was decided, and what follows from it. The
guides linked from each record have the detail.

## 1 · Bronze lives in a lakehouse

**Context.** The first iteration ([Experiment 0](../examples/fabric-dbt-ingestion)) loaded files
straight into a Fabric Warehouse table from a local script. It proved batch identity and replay,
but it wasn't a standard medallion layout and it ran outside Fabric's orchestration and monitoring.

**Decision.** Raw files land in the `lh_bronze` lakehouse's **Files** area, and bronze is Delta
tables in the same lakehouse, written by the ingestion library from Fabric notebooks. dbt builds
silver and gold in the warehouse `wh_analytics`, reading bronze through the lakehouse SQL endpoint.

**Consequences.**
- Landing and bronze sit side by side, so a landed batch and its bronze rows share one store and
  one set of permissions.
- Loading is Spark and Delta: an atomic overwrite of one batch's rows, `MERGE` for current state
  and history.
- The SQL endpoint lags behind Delta commits, so *Transform dbt* refreshes it before starting dbt.
- External writers can push into a separate ADLS container linked in with a OneLake shortcut,
  without changing paths or code.

See [Architecture → Layers](architecture.md#layers).

## 2 · Batch identity comes from a content fingerprint

**Context.** A rerun must never duplicate rows, and an interrupted run must be able to continue.
A run id or a timestamp changes on every run, so it can't tell "the same delivery again" from "a
new delivery".

**Decision.** `batch_id = sha256(feed | source_uri | fingerprint)[:16]`. Each extractor supplies the
fingerprint, without downloading the data where the source allows it: for HTTP files, Content-MD5,
else ETag and size; for OData, a hash of the records themselves.

**Consequences.**
- The same content is skipped (recorded as `no_change`), new content becomes a new batch, and an
  unfinished batch resumes under the same id and landing folder.
- Unchanged scheduled runs are cheap: nothing is landed and dbt doesn't run.
- Every new source type has to define a fingerprint that changes exactly when its content does.
- Identity doesn't stop two runs of the same feed at once; pipeline concurrency 1 does
  (see [decision 4](#4--feeds-run-in-sequence)).

See [Architecture → Batch identity and replay](architecture.md#batch-identity-and-replay).

## 3 · Staging models are tables, because of write-audit-publish

**Context.** A failing dbt test should stop bad data reaching consumers, not report it afterwards.
The Production job builds and tests everything in `analytics__audit`, and publishes to `analytics`
only if every test passed. dbt's convention is to make staging a view, but a view reads bronze at
query time: a bad delivery would show through as soon as it landed, whatever dbt decided.

**Decision.** Staging and marts are materialised as tables (`dbt_project.yml`).

**Consequences.**
- Published data only changes when an audited build publishes it. The
  [failure drill](operations.md#failure-drill) proved a failed test leaves `analytics` unchanged.
- Each publish rebuilds the tables, which costs more than refreshing views.
- The publish step rebuilds rather than swapping the audited objects in. That's only safe while
  nothing writes to bronze between the two steps (see [decision 4](#4--feeds-run-in-sequence)).

See [dbt → Write-audit-publish](dbt.md#write-audit-publish).

## 4 · Feeds run in sequence

**Context.** The schedule triggers one pipeline for every feed. Running feeds in parallel would be
faster, but each feed's dbt run rebuilds models that read every bronze table, and a small Fabric
capacity runs out of Spark room when several sessions start at once.

**Decision.** `pl_run_feeds` runs the scheduled feeds through `pl_ingest_feed` one at a time
(a sequential ForEach), and both pipelines have concurrency 1.

**Consequences.**
- Two runs of the same feed can never overlap, so the library doesn't need its own locking.
- Nothing writes to bronze while dbt audits and publishes, which write-audit-publish relies on.
- The notebooks share one Spark session, which avoids capacity throttling (HTTP 430).
- A daily run takes as long as all its feeds added together. A failed feed doesn't stop the others.

See [Architecture → Orchestration](architecture.md#orchestration).

## 5 · The alert ends with a Fail activity

**Context.** When a feed in `pl_run_feeds` fails, an Office 365 Outlook activity emails the run id.
Fabric marks a run as Succeeded when a failure path handles the error, so once the email had gone
out the run would look green in the Monitor hub.

**Decision.** The alert is followed, on completion, by a **Fail run** activity.

**Consequences.**
- The run stays Failed in the Monitor hub and in `deploy status`, even if the email couldn't be
  sent.
- Without alert settings the alert activities aren't deployed, and a failed run still fails.
- The Outlook connection runs as whoever last published `pl_run_feeds`, so a service principal
  deploy in CI leaves that pipeline alone (see [CI/CD](ci-cd.md)).

See [Operations → Failure alert](operations.md#failure-alert).
