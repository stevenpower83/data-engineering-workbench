# Extending the library

New behaviour belongs in code; new feeds belong in YAML. The library has two extension points,
each a registry with a contract test, so an incomplete addition fails CI rather than a pipeline.

## Add a source type

An extractor moves data from a source to the landing zone. It never knows about bronze.

1. Create `src/workbench/extract/<name>.py` with a class that has a docstring and:
   - `fingerprint() -> str`: identifies the content *without* reading it all when the source
     allows (headers, a change marker, a watermark). The same content must give the same value.
   - `land(folder: Path) -> LandedFile`: writes the data into `folder` and verifies it.
   - `extract_modes` and `consistent_snapshot`: what it can retrieve, and whether one delivery is
     a single consistent read (missing-key deletes depend on it). For `watermark` and `range`, also
     `high_water_mark(column, kind)` and `windowed(window)`, returning an extractor that reads only
     that window (`BoundedExtractor` in `extract/__init__.py`; `odata.py` is the example).
2. Register it in `EXTRACTORS` in `src/workbench/extract/__init__.py`. The feed config accepts
   the new `source.type` automatically.
3. Add unit tests in `tests/unit/test_<name>.py`. Prefer a real local server or container over
   mocks; see `test_http_file.py`, and `test_odata.py` with its mock service in `tests/mocks/`.
4. Run `uv run pytest`. `test_contracts.py` checks every registered extractor.

Keep authentication, paging and source quirks inside the extractor.

**Example: OData.** [`odata.py`](../src/workbench/extract/odata.py) was added this way, with no
change outside `extract/`. It follows next links page by page (v4's `@odata.nextLink`, v2's
`d.__next`), drops service annotations, and lands JSON Lines. An entity set has no content hash, so
`fingerprint()` hashes the records themselves, and `land()` checks the count against `$count`.
Bronze reads JSON with every value as a string, so a delivery can't silently change a column's
type; dbt staging types it. Keep it pure Python (no
Spark), so it's testable locally: `test_layering.py` enforces this.

## Add a bronze load strategy

A strategy writes one batch's DataFrame, already carrying audit columns, to a bronze Delta table.

1. Create `src/workbench/strategies/<name>.py`, subclassing `BronzeStrategy`, with a `name`,
   a docstring saying *when to use it*, and `write(self, spark, df, table, batch_id) -> WriteOutcome`.
2. **It must be idempotent per batch**: writing the same batch twice leaves the table as if it
   was written once. That's what makes reruns safe.
3. Register it in `STRATEGIES` in `src/workbench/strategies/__init__.py` and add its name to
   `STRATEGIES` in `src/workbench/config.py`. The contract test fails if the two differ.
4. Use `workbench.schema.compare` to apply the bronze schema policy (additive only).

## Add an apply mode

1. Add a class to `src/workbench/apply/` that subclasses `Applier`, sets `name`, and implements
   `apply(spark, delivery, feed, batch_id, pipeline_run_id, accepted=None) -> ApplyOutcome`.
   Applying the same batch twice must change nothing, and the counts must come from the data, not
   be estimated. Set `needs_history = True` if the mode rebuilds from every delivery already
   applied to the target; the runner then passes those bronze rows as `accepted` (as `scd2` does).
2. Register it in `APPLIERS`, move its name from `PLANNED["apply.mode"]` to `APPLY_MODES` in
   `workbench/patterns.py`, and add its combination rules to `validate_patterns`.
3. Add Spark tests in `tests/spark/` (they run locally with `uv sync --extra spark` and Java 17,
   and in CI): replay, rejection, ordering and recovery cases, as in `test_upsert.py`.
4. Document it in [patterns.md](patterns.md): status, combinations and the decision table.

Comparison rules belong in `workbench/rowhash.py` (plain Python) with the Spark expression beside
it in `workbench/apply/spark_hash.py`; a change to the encoding needs a new spec version.

## Change a notebook or the pipeline

The definitions in `fabric/` are generated. Edit `fabric/generate.py`, then:

```bash
uv run python fabric/generate.py
uv run python -m deploy validate      # fails if the committed files are out of date
```

The diagrams that track the pipeline and the record-handling options (`docs/images/*.svg`) are drawn
by `docs/images/diagrams.py`: change it and rerun `uv run python docs/images/diagrams.py`. A test fails if
the committed SVGs are stale.

Notebooks stay thin: parameters plus one library call. Logic goes in the library, where it's
tested and versioned. [standards.md](standards.md) lists the rules and the check behind each.

## Release a new library version

1. Bump `version` in `pyproject.toml` and `__version__` in `src/workbench/__init__.py`.
2. Merge to `main`. The deploy workflow (or `python -m deploy deploy`) builds the wheel and
   republishes the Spark environment. Notebook logs show `workbench <version>` on every run.
