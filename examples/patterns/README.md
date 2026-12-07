# Record handling example

A synthetic enrolments feed ([`enrolments.yml`](enrolments.yml)) walked through five deliveries by
[`demo.py`](demo.py), using the same upsert the Fabric pipeline runs. It shows a composite key,
latest-per-key selection by a sequence column, a replay, a late older version and an ambiguous
delivery being rejected. The patterns are explained in [docs/patterns.md](../../docs/patterns.md).

```bash
uv sync --extra spark      # Spark 3.5 and Delta 3.2, as in Fabric Runtime 1.3
# Java 17 on PATH or in JAVA_HOME (on Windows, run it in WSL)
uv run python examples/patterns/demo.py
```

```
1. first delivery
   inserted 3, updated 0, unchanged 0, stale 0, superseded 0
2. a change, a new enrolment, and two versions of one record
   inserted 1, updated 1, unchanged 0, stale 0, superseded 1
3. the same delivery again (a replay)
   inserted 0, updated 0, unchanged 2, stale 0, superseded 1
4. a late, older version of 1001/E1
   inserted 0, updated 0, unchanged 0, stale 1, superseded 0
5. an ambiguous delivery: two different versions with the same timestamp
   rejected, nothing written: 1 key(s) have different rows sharing the newest sequence value, e.g. (1002, 'E1'); the newest version can't be chosen
```

The same behaviours are covered by the Spark tests in `tests/spark/`, which run in CI.
