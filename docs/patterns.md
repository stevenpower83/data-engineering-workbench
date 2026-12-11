# Record handling patterns

A feed makes four separate decisions about its records. They are separate settings because they
answer different questions, and mixing them up is where ingestion designs go wrong.

![Four separate decisions, extract, match, compare and apply, governed by the source contract; rows that break the key rules can be quarantined, and reconciliation checks the target against the source](images/09-record-handling.svg)

| Decision | Question | Feed section | Example |
|---|---|---|---|
| **Extract** | What should be retrieved? | `source`, `extract` | the whole entity set; rows modified since the last run |
| **Match** | Which records are the same entity? | `match` | `CustomerID`; `[student_id, enrolment_id]` |
| **Compare** | Which matched records changed? | `compare` | a SHA-256 row hash over chosen columns |
| **Apply** | How should the target reflect them? | `apply` | insert new keys, update changed ones |

A watermark says what to extract, a business key says which record it is, a row hash says whether
it changed, and an upsert says how to write it. **Deletes are never implied by the other three.**
A key missing from a delivery is only a delete when the source contract says the delivery is the
complete population, and even then the platform has to prove it read all of it.

A feed without these sections behaves exactly as before: bronze keeps every delivery
(`append_batch`) and nothing else happens.

## Status

| Capability | State |
|---|---|
| Source contract (`delivery`, `sequence`, `deletes`, `flag_column`) and extractor capabilities | ✅ Implemented and validated |
| Snapshot extraction (`extract.mode: snapshot`) | ✅ Implemented (every existing source) |
| Single, composite and system-qualified keys; null-key and duplicate policies | ✅ Implemented |
| Row-hash (rowhash-v1), selected-column and always-update comparison | ✅ Implemented |
| Current-state upsert (SCD1) into a Delta table, replay-safe, with counts | ✅ Implemented; verified on local Delta and in the Fabric lab |
| Separate stage tracking (`ctl.stage_log`), resume of a failed apply or dbt run, source-check log | ✅ Implemented; verified in the Fabric lab |
| Watermark and bounded-range extraction (OData v4 and v2), checkpoints | ✅ Implemented; verified on local Delta and in the Fabric lab |
| Range replacement (`apply.mode: range_replace`) | ✅ Implemented; verified on local Delta and in the Fabric lab |
| Snapshot missing-key deletes, explicit tombstones (`apply.deletes`), with a delete limit | ✅ Implemented; verified on local Delta and in the Fabric lab |
| All-keys and range-count reconciliation, with repair candidates | ✅ Implemented; verified on local Delta and in the Fabric lab |
| SCD2 history (`apply.mode: scd2`): versions dated by the source, late arrivals, tombstones, replay | ✅ Implemented; verified on local Delta and in the Fabric lab |
| Quarantine of rows that break the matching contract (`match.on_reject`) | ✅ Implemented; verified on local Delta |
| CDC / delta-token extraction (`extract.mode: cdc`) | ⏳ Extension contract only |

Planned values are named in the code (`workbench.patterns.PLANNED`), so a feed that uses one fails
validation with "planned, not implemented yet" instead of being half-accepted.

## The four decisions

### Source contract: what the source promises

Destructive or ordering-sensitive behaviour depends on promises only the source owner can make, so
they are declared, never assumed.

```yaml
source:
  type: odata
  uri: https://example.test/odata/Enrolments
  format: json
  contract:
    delivery: partial          # complete | partial | unknown (default)
    sequence: [modified_at]    # columns that order versions of one record (newest = greatest)
    deletes: soft_flag         # none (default) | soft_flag | tombstone
    flag_column: is_deleted    # required for soft_flag and tombstone
```

- **delivery**: `complete` means every delivery holds the source's whole current population.
  `unknown` (the default) is treated as partial: nothing destructive is ever based on it.
- **sequence**: the source's own version order, such as a last-modified time or a row version.
  Without one, the only order available is the order deliveries landed in.
- **deletes**: how deletes reach us. A soft-delete flag is just an attribute (the current-state row
  keeps it, and dbt decides what to show). A tombstone is an explicit delete event.

Each extractor declares what it can do. `http_file` reads one object in one request, so a delivery
is a **consistent snapshot** of that object. `odata` reads pages in separate requests, so records
inserted or deleted while paging can shift between pages: a delivery is not a guaranteed
consistent snapshot. That distinction decides whether missing-key deletes are ever safe (below).

### Extract: what to retrieve

```yaml
extract:
  mode: watermark          # snapshot (default) | watermark | range | cdc (planned)
  column: ModifiedAt       # one ordered source column
  type: timestamp          # timestamp (UTC) | integer
  overlap: 10m             # watermark: re-read this far behind the checkpoint (a count for integers)
  start: "2026-01-01T00:00:00Z"   # watermark: where the first run starts (default: the beginning)
  # range instead:  from: "1998-04-01T00:00:00Z"   to: "1998-05-01T00:00:00Z"   ([from, to))
```

- **snapshot** retrieves everything at the source location.
- **watermark** reads rows at or after the feed's checkpoint (less `overlap`), up to a
  **high-water mark captured before reading**, so rows committed during the read wait for the next
  run instead of being half-read. When the high-water mark hasn't moved past the checkpoint, the
  run records `no_change` after one small request. The bounds of each batch are stored
  (`ctl.extract_window`), and the checkpoint (`ctl.checkpoint`) moves only **after the target
  commit** (the apply stage, or bronze for a feed without `apply`), and only forward. A failure in
  between re-reads the same window, finds the batch already applied, and catches the checkpoint up.
  The lower bound is inclusive, so rows sharing the checkpoint's value are re-read rather than lost;
  `overlap` extends that to late commits with slightly older values. Re-read rows classify as
  unchanged, so they're never duplicated.
- **range** reads an explicit, reviewed `[from, to)`: a backfill or a repair. The range is part of
  the batch identity, it has its own state, and it never moves a watermark checkpoint.

OData sources support all three (the window becomes a `$filter`, in v4 or v2/SAP literal syntax,
combined with any filter already in the feed URI, and the `$count` check uses the same filter).
`http_file` is a whole object, so snapshot only. Ordinary watermark extraction is not log-based CDC:
it can't see hard deletes or rows changed without moving the watermark. Pair it with tombstones,
reconciliation or a periodic snapshot for deletes.

### Match: which records are the same entity

```yaml
match:
  keys: [student_id, enrolment_id]   # single or composite business key
  qualify_with_system: false         # true adds _source_system to the key, for multi-system targets
  duplicates: reject                 # reject (default) | latest
  on_reject: fail                    # fail (default) | quarantine
```

| Situation | Policy |
|---|---|
| A null in any key column | The whole delivery is rejected; nothing is written. Not configurable. |
| A key appears more than once in one delivery | `reject` (default): the delivery is rejected, with a sample of keys. |
| Several versions of a key, and a reliable order | `latest`: keep the version with the greatest `source.contract.sequence`. Needs a sequence; validation fails without one. |
| Versions tie on the newest sequence value | Identical rows collapse to one. **Different rows are rejected**; the newest can't be chosen, so nothing is guessed. |
| A null sequence value | Rejected: the order has to be complete. |

Rejected deliveries stay in bronze as evidence, and `ctl.stage_log.rejected` records how many rows
broke the contract.

**Quarantine.** By default a delivery with any such row fails as a whole and nothing is applied.
With `match.on_reject: quarantine`, the offending rows are set aside in `<apply.table>_quarantine`
(with `_reason`: `null key`, `null sequence`, `duplicate key` or `tie on the newest sequence`, plus
`_batch_id` and `_quarantined_at`) and the rest of the delivery is applied. Every row of an affected
key goes, never just some of them, so nothing is guessed. The run succeeds, `quarantined` appears in
the evidence and in `ctl.stage_log.rejected`, and replaying the batch replaces its quarantined rows
rather than adding to them. It's an `upsert` option, and refused with `deletes: missing_keys`: a
quarantined row's key would look missing from the snapshot and be deleted. Mapped identifiers (a crosswalk from one system's key to another's) fit later
as a match option; fuzzy matching and entity resolution are deliberately out of scope.

### Compare: which matched records changed

```yaml
compare:
  mode: row_hash               # row_hash (default) | columns | always
  columns: [school_id, status, start_date, end_date]   # or exclude: [...]; default: every non-key column
  on_spec_change: fail         # fail (default) | update_all
```

- **row_hash**: SHA-256 over a canonical encoding of the chosen columns (`rowhash-v1`, below).
- **columns**: null-safe equality (`<=>`) on each chosen column; no hash stored.
- **always**: every matched record is rewritten. Needs `compare.reason`, because it's rarely right
  (one case: a source that only ever sends changed rows).

Keys are never part of the comparison: identity isn't a change. Pipeline metadata (any column
starting with `_`, such as `_ingested_at`) is excluded and can't be listed. When the source has a
`sequence`, a newer version always replaces an older one even if the compared columns are equal,
and an older version never replaces a newer one, whatever the comparison says.

#### rowhash-v1

The definition lives in [`workbench/rowhash.py`](../src/workbench/rowhash.py), with a Python
reference implementation; the Spark version builds the same encoding as a column expression, and
tests check both give identical hashes on shared vectors.

| Rule | Why |
|---|---|
| Columns sorted by lower-cased name | schema order can't change a hash |
| Each name and value framed as `<byte length>:<text>` | no delimiter can be confused with data: `('a|b','c')` and `('a','b|c')` differ |
| A one-letter type tag per value; NULL is `N` with no text | NULL, the empty string and the text "N" all differ |
| Decimals in plain notation without trailing zeros | `1.10` and `1.1` are equal; `10` and `1` aren't |
| Timestamps as microseconds since the epoch | the same instant hashes the same in any time zone |
| float, binary, timestamp without time zone, nested types rejected | their text form differs between engines, so the hash couldn't be reproduced |
| The spec id (version, algorithm, typed column list) stored with every hash | a change of columns or encoding is detected, not silently treated as "everything changed" |

If the stored spec differs from the feed's, the apply step fails. Setting
`compare.on_spec_change: update_all` for one run rewrites each matched row once under the new
definition. SHA-256 makes an accidental collision vanishingly unlikely, not impossible; the hash
only ever compares two versions of the same key, so a collision could at worst miss one change.

### Apply: how the target reflects the records

```yaml
apply:
  mode: upsert                         # upsert | scd2 | range_replace
  table: sis_current.enrolments        # must differ from bronze.table
  deletes: none                        # none (default) | missing_keys | tombstone
  max_delete_fraction: 0.2             # missing_keys, range_replace: refuse to delete more than this share
```

`upsert` keeps **one row per key**: new keys are inserted, changed matches updated, unchanged
matches left alone, stale versions skipped. It's one Delta `MERGE`, so the batch commits
atomically. The rows are classified before the MERGE, and the MERGE's own metrics are checked
against that classification, which also catches a second writer. The target carries
`_batch_id` (the batch that last changed the row), `_row_hash`, `_compare_spec`, `_applied_at` and
`_pipeline_run_id`. New source columns are added; a changed type fails, as in bronze; a column the
source stopped sending becomes NULL when its row next changes.

#### Deletes

A delete **marks** the key's row (`_is_deleted = true`, and `_batch_id` names the batch that
deleted it) instead of removing it. The deletion stays auditable, and with a sequence, a
late-arriving older version is stale against the delete instead of bringing the key back.
Consumers filter on it (`where not _is_deleted`). A deleted key that arrives again is restored,
even with the same content. The column exists only on targets of feeds with `apply.deletes`.

| `apply.deletes` | Deletes a key when | Requires | Guards |
|---|---|---|---|
| `none` (default) | never; a missing key is left alone | | |
| `tombstone` | a delivery row's `source.contract.flag_column` is true (`true`, `1`, `X`, `Y` or `yes`, any case) | `source.contract.deletes: tombstone` | with a sequence, an older tombstone than the target's version is `stale`; a tombstone for an unknown key writes nothing |
| `missing_keys` | the key is in the target but not in the delivery | `delivery: complete`, `extract.mode: snapshot`, and a source whose delivery is a consistent snapshot (`http_file`, not `odata`) | an empty delivery is refused; a delivery that would delete more than `max_delete_fraction` of the live keys (default 0.2) is refused, and nothing is written. With `qualify_with_system`, only this system's keys are in scope |

Both kinds are part of the batch's single MERGE (`WHEN NOT MATCHED BY SOURCE` for missing keys),
so they commit atomically with the inserts and updates, and `deleted` is counted in the evidence
and in `ctl.stage_log`. Replaying the batch deletes nothing more. When a refused delivery is
genuine (the source really dropped that many records), raise `max_delete_fraction` for one run.

### Range replacement

`apply.mode: range_replace` (with `extract.mode: range`) makes the target's rows **inside the range**
match the delivery: new keys inserted, changed ones updated, live keys the source no longer has in
that range marked deleted (`_is_deleted`, as with other deletes). Rows outside the range are never
touched, and rerunning the range changes nothing.

| Guard | Why |
|---|---|
| A delivery row outside `[from, to)` rejects the delivery | the delivery must be exactly the declared range |
| A delivered key the target holds *outside* the range rejects the delivery | the key moved across the boundary; replacing one side would leave the other wrong. Reload a range covering both |
| An empty delivery is refused; deleting more than `max_delete_fraction` of the range's live keys is refused | a failed or partial read mustn't empty a period |

Use a range column that doesn't change for a key (an order date, an event time). The reverse move,
a key leaving the range, can't be seen from inside it and looks like a delete, which
`max_delete_fraction` bounds. Range values are compared as timestamps or integers, whether they
landed typed or as JSON strings (ISO or OData v2 `/Date(ms)/`).

### SCD2 history

`apply.mode: scd2` keeps **one row per version** of each key, so you can ask what a record looked
like at any time. The contract:

| Aspect | Rule |
|---|---|
| Business key | `match.keys` (system-qualified if set) |
| History-triggering attributes | the compared columns: `compare.columns`, or every non-key column except the sequence (and the tombstone flag). A row equal to the version before it isn't a new version |
| Effective dating | `_valid_from` is the row's `source.contract.sequence` value (exactly one column), **never the load time**. `_valid_to` is the next version's `_valid_from` (exclusive), NULL on the latest. `_is_current` marks the latest version unless the key is deleted |
| Ordering | by sequence. Rows sharing a key and sequence must be identical, within a delivery and across deliveries; otherwise the delivery is rejected (a correction needs a new sequence value) |
| Late arrivals | inserted into their place, splitting the version that covered that time; a version made redundant by a late arrival is removed (`removed` in the evidence) |
| Deletes | `deletes: tombstone` closes the version before it and keeps a `_is_deleted` row dated by the tombstone, so the history shows when the key went. A later version reopens the key. `missing_keys` isn't allowed: a missing key has no source time to close its history at |
| Replay | applying a batch again produces the same history, so nothing is written |
| Lineage | each version's `_batch_id` is the batch that first delivered it |

**How it stays correct.** For each key a batch touches, the history is rebuilt from every delivery
already applied to the target (the bronze rows of batches whose `apply` succeeded) plus the new
batch, and only the difference from the stored history is written, in one MERGE (insert, re-date
or remove versions). Rebuilding from bronze rather than from the stored history matters: the stored
history has already collapsed unchanged versions, so it can't place a late change that falls
between two equal versions. The cost is reading those keys' earlier deliveries from bronze on each
apply. A changed comparison fails, as with `upsert`; `on_spec_change: update_all` rebuilds every
key from bronze once.

## Valid and invalid combinations

Checked when a feed is parsed, before anything runs (`workbench.patterns.validate_patterns`).

| Combination | Result | Why |
|---|---|---|
| no `apply` section | ✅ append-only, as before | the original behaviour |
| `apply.mode: upsert` with `match.keys` | ✅ | |
| `apply` without `match.keys` | ❌ | records can't be identified |
| `match` or `compare` without `apply` | ❌ | they'd do nothing; probably a mistake |
| `match.duplicates: latest` without `source.contract.sequence` | ❌ | no deterministic newest version |
| a match key in `compare.columns` or `source.contract.sequence` | ❌ | identity isn't a change or a version |
| `compare.columns` and `compare.exclude` together | ❌ | ambiguous |
| `compare.mode: always` without `compare.reason` | ❌ | rewrites every match; needs a justification |
| `deletes: soft_flag` or `tombstone` without `flag_column` | ❌ | |
| `apply.deletes: missing_keys` without `delivery: complete` | ❌ | a key missing from a partial delivery isn't a delete |
| `apply.deletes: missing_keys` on a source that isn't a consistent snapshot (`odata`) | ❌ | records can shift between pages, so a key can look missing |
| `apply.deletes: tombstone` without `source.contract.deletes: tombstone`, or the reverse | ❌ | tombstones would be ignored, or applied as ordinary rows |
| `apply.max_delete_fraction` without `missing_keys`, or outside (0, 1] | ❌ | |
| `match.on_reject: quarantine` with `deletes: missing_keys`, or with a mode other than `upsert` | ❌ | a quarantined key would look deleted; SCD2 and range replacement rebuild from complete deliveries |
| `apply.mode: scd2` without exactly one `source.contract.sequence` column | ❌ | the sequence is each version's effective time |
| `extract.mode: watermark` or `range` without `extract.column`, or a range without both bounds | ❌ | the window must be explicit |
| a timestamp bound without a time zone | ❌ | a bound means one instant |
| `apply.mode: range_replace` without `extract.mode: range`, or with `apply.deletes` | ❌ | it replaces the extracted range, and deletes inside it already |
| `apply.mode: scd2` with `compare.mode` other than `row_hash`, `deletes: missing_keys` or `duplicates: latest` | ❌ | the hash identifies a version; a missing key has no effective time; every version is kept |
| `apply.table` equal to `bronze.table` | ❌ | bronze keeps deliveries unchanged |
| an `extract.mode` the source type doesn't support | ❌ | e.g. `watermark` on `http_file` |
| any planned value | ❌ "planned, not implemented yet" | never half-accepted |


## Where application happens

```mermaid
flowchart LR
    S[(Source)] -->|extract| L[Landing<br/>immutable files]
    L -->|append_batch| B[(Bronze<br/>every delivery)]
    B -->|match · compare · apply| C[(Current state<br/>one row per key)]
    B -->|append-only feeds| D[dbt staging]
    C --> D
    D --> G[dbt marts]
```

- **Bronze stays immutable.** It keeps every delivery as delivered, so any target can be rebuilt
  and any decision audited. Bronze is never mutated to serve a current-state need.
- **The current-state projection** (silver) is maintained by the ingestion library, because the
  rules that decide it (the source contract, delivery order, replay, rejection) are ingestion
  control, and they're the same for every target platform. It lives in the lakehouse beside bronze
  (`northwind_current.customers`).
- **dbt** types, renames, joins and tests. A feed's "latest version" rule lives in one place: for
  a feed with `apply`, dbt reads the current-state table (`stg_northwind__customers`); for an
  append-only feed, dbt staging picks the latest delivery itself (`stg_jaffle__customers`). Never both.
- **Retained bronze deliveries are not SCD2 history.** Bronze records when data *arrived*; SCD2
  records when a business fact was *effective*. They answer different questions.

The core (config, validation, the hash spec, the stage contracts) is plain Python. The Spark/Delta
code is an adapter (`workbench.apply`); another platform would add its own applier against the
same contracts, after checking that platform's MERGE and transaction behaviour.

## Choosing a pattern

| Source behaviour | Extract | Match | Compare | Apply | Deletes |
|---|---|---|---|---|---|
| **Events or file drops** (every record is new) | snapshot of each file | none | none | none (`append_batch` only) | n/a |
| **Mutable relational records** | snapshot, or watermark on a modified-at column for large sources | business key | row hash | `upsert` | none |
| **Soft deletes** (a flag column) | as above | business key | row hash (the flag is an attribute) | `upsert` | `deletes: soft_flag`, filtered in dbt |
| **Delete events** (the source sends a tombstone row) | as above | business key | row hash | `upsert` | `tombstone` |
| **Hard deletes, no CDC** | complete, consistent snapshot; or watermark plus `reconcile.keys` | business key | row hash | `upsert` | `missing_keys`, only on a validated complete population; otherwise reconciliation names delete candidates |
| **Historical range repairs** | bounded `range` | business key | row hash | `range_replace` | inside the declared range only |
| **Slowly changing dimensions** | any of the above, with a source sequence | business key | row hash over the tracked attributes | `scd2` | `tombstone` closes the current row |

## Recovery and control

Each stage has its own state, so a failure is resumed from the right place.

| Table | One row per | Tracks |
|---|---|---|
| `ctl.batch_log` | batch | extraction and the bronze load: `started → landed → loading → succeeded / failed` |
| `ctl.stage_log` | batch and stage | `apply` and `transform` (dbt): status, attempts, inserted / updated / unchanged / stale / deleted / rejected counts, error |
| `ctl.source_check` | check of a source | `new_batch`, `no_change`, `resume_downstream` or `failed`, so "nothing changed" is a recorded success, distinguishable from a run that didn't happen |

- **A batch already in bronze isn't skipped while a later stage is unfinished.** *Land batch*
  returns `resume_downstream` with the pending stages, and the pipeline reruns only those. This
  replaces the old behaviour, where a dbt failure needed a manual rerun in dbt Cloud because the
  next pipeline run skipped the batch.
- **Replay after commit, before the checkpoint.** If the MERGE commits but recording success
  fails, the stage stays `started`; the next run applies the same batch again, which changes
  nothing (every row classifies as unchanged), then records success. Tested in
  `tests/spark/test_runner_stages.py`.
- **Ordering.** With `source.contract.sequence`, each record's version decides, so late-arriving
  older versions are counted as `stale` and skipped. Without a sequence, delivery order is the only
  order: applying a batch that landed before one already applied fails (`OutOfOrderApply`) rather
  than rolling the target back.
- **Concurrency.** One writer per target. The pipeline runs one feed at a time (concurrency 1),
  feeds write their own targets, and the MERGE metrics check fails if another writer changed rows.
- **Not promised:** end-to-end exactly-once delivery, or atomicity across tables. Each MERGE is
  atomic; the control-table writes are separate commits, which is why every stage is replay-safe.

Watermark checkpoints follow the same rule: stable bounds are captured before reading and stored
with the batch, the checkpoint moves only after the target commit, an overlap re-reads equal and
late values (made harmless by the row-hash comparison), and backfill ranges keep their own state,
so they never move the forward checkpoint. Tested in `tests/spark/test_watermark.py`.

## Reconciliation: options and limits

| Option | What it proves | What it can't prove |
|---|---|---|
| Row counts (landed vs bronze, already enforced) | nothing was lost between landing and bronze | that contents are equal |
| Key validation (null, duplicate, already enforced) | every record is identifiable | |
| Source-to-target key sets (`reconcile.keys`) | which keys are missing on either side | attribute differences |
| Business totals or selected attributes (in dbt today: `assert_*_reconciles_*`) | aggregates agree | which row is wrong; offsetting errors |
| All-current-keys reconciliation (`reconcile.keys`) | which target keys the source no longer has | anything, if the key read and the data read weren't one snapshot |
| Range counts (`reconcile.ranges`) | which periods need a repair | offsetting inserts and deletes; attribute-only changes |

Equal counts don't prove equal contents. A missing record in a partial extract isn't a delete.
Two separate source reads may not be the same snapshot. So destructive actions need a validated,
complete and correctly scoped population, and an **empty or unexpectedly small snapshot fails**
rather than deleting the target (a source that really emptied is cleared deliberately, by hand).

### Reconciliation checks

```yaml
reconcile:
  keys: true                       # the source's whole key set against the target's live keys
  ranges:                          # row counts per period, source against target
    column: OrderDate
    every: month                   # day | month | year (timestamps); a step for integers
    from: "1996-07-01T00:00:00Z"
    to: "1998-06-01T00:00:00Z"
  fail_on_mismatch: false          # default: record findings, don't fail the run
```

The pipeline runs it after the batch stages on **every** run of a feed with this section, new
batch or not (*Reconcile configured* → *Reconcile*), because the point is to catch what
incremental reads miss. It's non-destructive: each check writes one row to `ctl.reconciliation`
(counts, mismatches, a sample, and the **limits** above as text), and each difference to
`ctl.repair_candidate`:

| Candidate | Meaning | Typical repair |
|---|---|---|
| `missing_in_target` | the source has a key the target doesn't (or has as deleted) | a range reload, or a snapshot run |
| `missing_in_source` | the target has a live key the source no longer has | a delete candidate: confirm, then a `missing_keys` snapshot or a `range_replace` of its period |
| `range_count` | source and target counts differ for a period | `range_replace` of that period |

Live keys exclude rows marked `_is_deleted`, use the current version for SCD2, and only this
system's keys with `qualify_with_system`. Keys are compared as text, since a JSON source may send
`10248` where bronze holds `"10248"`. Key reconciliation reads only the key columns (`$select`);
range counts use one `$count` per period (at most 500 periods). The checks need a source that
supports them (`reconcile_modes`: OData supports both; an `http_file` object is a whole snapshot,
where `missing_keys` already covers deletes).

## Planned increments

| Milestone | Delivers | Accepted when |
|---|---|---|
| 2. Watermark extraction ✅ | `extract.mode: watermark` for OData (`$filter`; PostgreSQL when that source lands): captured upper bound, persisted batch bounds, checkpoint after commit, overlap window | equal-timestamp and late rows are picked up once; a failure between commit and checkpoint replays harmlessly; a backfill leaves the forward checkpoint alone |
| 3. Range reload ✅ | `extract.mode: range` with explicit bounds; `apply.mode: range_replace` | only rows inside the range change; a key moving across the boundary fails clearly; reruns are idempotent |
| 4. Deletes ✅ | `apply.deletes: missing_keys` (complete, consistent snapshots only) and `tombstone` | empty and incomplete deliveries are refused; deletes are scoped and counted |
| 5. Reconciliation ✅ | all-keys and range-count reconciliation as checks that produce repair candidates | limits above are reported with the result |
| 6. SCD2 ✅ | `apply.mode: scd2` | the history contract ([above](#scd2-history)) holds under replay and late arrivals |

**CDC extension contract.** A CDC or delta-token source supplies an extractor with
`extract_modes = ("cdc",)` that lands an ordered change set (operation, key, sequence, after-image)
plus the next token, persisted only after the apply commits. Its deletes are explicit events, so
it pairs with `apply.deletes: tombstone`.

## Relation to established patterns

These are standard ingestion patterns (full snapshot merge, forward watermark, watermark with
all-keys or range-count reconciliation, explicit ranged reload, key matching with row-hash
comparison, deduplication by sequence, SCD1 and SCD2), reimplemented independently here. Two
choices differ from common implementations on purpose: duplicate keys and sequence ties are
rejected instead of resolved arbitrarily, and the row hash is length-framed and typed instead of
joining values with a separator, which can make different rows hash the same.
